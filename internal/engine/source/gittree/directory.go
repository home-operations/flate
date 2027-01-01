package gittree

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/storage"

	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Directory owns one nonconcurrent admission and comparison lifetime.
// The checkout MUST remain stable until Close returns.
// Borrowed worktrees and chroot views MUST close with it. Artifacts remain detached.
type Directory struct {
	root       *os.Root
	location   *gitrepo.Location
	observed   *membershipFilesystem
	membership membership
	artifact   *store.SourceArtifact
}

// OpenDirectory completes admission before returning the scoped resource.
// Synthetic source labels MUST use their already admitted filesystem instead.
func OpenDirectory(ctx context.Context, location *gitrepo.Location) (*Directory, error) {
	return openDirectoryAt(ctx, location, nil)
}

func openDirectoryAt(
	ctx context.Context,
	location *gitrepo.Location,
	excluded excludedDirectories,
) (*Directory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if location.RepositoryRoot != "" && location.LookupErr != nil {
		return nil, fmt.Errorf("admit directory %q: %w", location.ContentRoot, location.LookupErr)
	}
	if _, err := os.Stat(location.ContentRoot); err != nil {
		return nil, fmt.Errorf("admit directory %q: %w", location.ContentRoot, err)
	}
	var root *os.Root
	var backing billy.Filesystem
	if location.Repository != nil {
		var err error
		root, err = os.OpenRoot(location.RepositoryRoot)
		if err != nil {
			return nil, fmt.Errorf("open repository root %q: %w", location.RepositoryRoot, err)
		}
		backing = &membershipRoot{Filesystem: osfs.New(location.RepositoryRoot, osfs.WithBoundOS()), root: root}
	}
	d, err := openDirectory(ctx, location, backing, excluded)
	if err != nil {
		if root != nil {
			_ = root.Close()
		}
		return nil, err
	}
	d.root = root
	return d, nil
}

func openDirectory(
	ctx context.Context,
	location *gitrepo.Location,
	backing billy.Filesystem,
	excluded excludedDirectories,
) (*Directory, error) {
	if backing != nil && len(excluded) != 0 {
		input := &FS{membership: membership{excluded: excluded[:1]}}
		backing = input.memberFilesystem(backing, location.ContentRoot)
	}
	d := &Directory{
		location: location,
		observed: &membershipFilesystem{
			Filesystem:  backing,
			ctx:         ctx,
			directories: make(map[string]membershipDirectory),
		},
	}
	captured, err := d.captureMembership()
	if err != nil {
		return nil, err
	}
	captured.excluded = excluded
	d.membership = captured
	root := location.ContentRoot
	input := newLocal(root, false, &localPolicy{})
	input.location, input.membership = location, d.membership
	d.artifact = &store.SourceArtifact{
		Kind:               manifest.KindGitRepository,
		URL:                "file://" + root,
		LocalPath:          root,
		LocalRoot:          root,
		Provider:           store.ProviderInput,
		FS:                 input,
		ContentFingerprint: ContentFingerprint,
	}
	return d, nil
}

// Artifact retains only the detached descriptor and immutable membership.
func (d *Directory) Artifact() *store.SourceArtifact {
	return d.artifact
}

// Worktree requires a Git directory and the same admission's selected descriptor.
// The caller MUST apply cache exclusion to current before comparison.
func (d *Directory) Worktree(current *FS) (*git.Worktree, error) {
	if err := d.observed.err(); err != nil {
		return nil, err
	}
	prefix, err := filepath.Rel(d.location.RepositoryRoot, d.location.ContentRoot)
	if err != nil {
		return nil, fmt.Errorf("relate content root %q: %w", d.location.ContentRoot, err)
	}
	input := &directoryFilesystem{
		Filesystem: d.observed, observed: d.observed, current: current,
		content: filepath.ToSlash(prefix), selected: make(map[string]directorySelection),
	}
	return openWorktree(d.location.Repository.Storer, input, "admitted")
}

func openWorktree(storer storage.Storer, input billy.Filesystem, purpose string) (*git.Worktree, error) {
	repo, err := git.Open(storer, input)
	if err != nil {
		return nil, fmt.Errorf("open %s repository: %w", purpose, err)
	}
	worktree, err := repo.Worktree()
	if err != nil {
		return nil, fmt.Errorf("open %s worktree: %w", purpose, err)
	}
	return worktree, nil
}

// Close invalidates all borrowed views, including cached metadata.
//
//nolint:wrapcheck // Close forwards the owned os.Root close error after invalidating every borrowed view.
func (d *Directory) Close() error {
	d.observed.closed = true
	d.observed.directories = nil
	d.observed.ctx = nil
	if d.root != nil {
		return d.root.Close()
	}
	return nil
}

type directoryFilesystem struct {
	billy.Filesystem

	observed *membershipFilesystem
	current  *FS
	selected map[string]directorySelection
	prefix   string
	content  string
}

type directorySelection struct {
	entries   []fs.DirEntry
	info      fs.FileInfo
	directory bool
}

func (f *directoryFilesystem) Lstat(name string) (fs.FileInfo, error) {
	if err := f.observed.err(); err != nil {
		return nil, err
	}
	name = directoryName(name)
	if !fs.ValidPath(filepath.ToSlash(name)) {
		return nil, &fs.PathError{Op: lstatOperation, Path: name, Err: fs.ErrInvalid}
	}
	name = f.Join(f.prefix, directoryName(name))
	if selected, ok := f.selected[name]; ok {
		return selected.info, nil
	}
	parts := name
	directory := ""
	// Only real directories establish ancestor protection; rule reads can follow aliases.
	if parent := filepath.Dir(name); f.selected[parent].directory {
		directory, parts = parent, filepath.Base(name)
	}
	for part := range strings.SplitSeq(parts, string(filepath.Separator)) {
		directory = f.Join(directory, part)
		if part == gitDirectory {
			return nil, &fs.PathError{Op: lstatOperation, Path: name, Err: fs.ErrNotExist}
		}
		info, err := f.observed.Lstat(directory)
		if err != nil {
			return nil, err
		}
		if !f.admits("", directory, info.Mode) {
			return nil, &fs.PathError{Op: lstatOperation, Path: name, Err: fs.ErrNotExist}
		}
		if directory == name {
			return info, nil
		}
		if !info.IsDir() {
			return nil, &fs.PathError{Op: lstatOperation, Path: name, Err: fs.ErrPermission}
		}
	}
	panic("unreachable directory path")
}

func (f *directoryFilesystem) ReadDir(name string) ([]fs.DirEntry, error) {
	info, err := f.Lstat(name)
	if err != nil {
		return nil, err
	}
	name = f.Join(f.prefix, directoryName(name))
	if selected, ok := f.selected[name]; ok {
		return selected.entries, nil
	}
	entries, err := f.observed.ReadDir(name)
	if err != nil {
		return nil, err
	}
	selected := entries
	index := slices.IndexFunc(
		entries,
		func(entry fs.DirEntry) bool { return !f.admits(name, entry.Name(), entry.Type) },
	)
	if index >= 0 {
		selected = make([]fs.DirEntry, 0, len(entries)-1)
		selected = append(selected, entries[:index]...)
		for _, entry := range entries[index+1:] {
			if f.admits(name, entry.Name(), entry.Type) {
				selected = append(selected, entry)
			}
		}
	}
	f.selected[name] = directorySelection{entries: selected, info: info, directory: info.IsDir()}
	return selected, nil
}

func (f *directoryFilesystem) Open(name string) (billy.File, error) {
	return f.OpenFile(name, os.O_RDONLY, 0)
}

func (f *directoryFilesystem) OpenFile(name string, flag int, mode fs.FileMode) (billy.File, error) {
	if _, err := f.Lstat(name); err != nil {
		return nil, err
	}
	return f.observed.OpenFile(f.Join(f.prefix, directoryName(name)), flag, mode)
}

func (f *directoryFilesystem) Readlink(name string) (string, error) {
	if _, err := f.Lstat(name); err != nil {
		return "", err
	}
	return f.observed.Readlink(f.Join(f.prefix, directoryName(name)))
}

//nolint:wrapcheck // Chroot forwards filesystem errors and keeps the bounded adapter within Directory.Close lifetime.
func (f *directoryFilesystem) Chroot(name string) (billy.Filesystem, error) {
	if _, err := f.Lstat(name); err != nil {
		return nil, err
	}
	scoped, err := f.Filesystem.Chroot(name)
	if err != nil {
		return nil, err
	}
	return &directoryFilesystem{
		Filesystem: scoped, observed: f.observed, current: f.current,
		prefix: f.Join(f.prefix, directoryName(name)), content: f.content, selected: f.selected,
	}, nil
}

func (f *directoryFilesystem) admits(parent, name string, mode func() fs.FileMode) bool {
	if filepath.Base(name) == gitDirectory {
		return false
	}
	if len(f.current.membership.excluded) == 0 && len(f.current.membership.ignored) == 0 {
		return true
	}
	if kind := mode(); !kind.IsRegular() && !kind.IsDir() {
		return true
	}
	name = f.Join(parent, name)
	rel, inside := strings.CutPrefix(filepath.ToSlash(name), f.content+"/")
	if f.content == "." {
		rel, inside = filepath.ToSlash(name), true
	} else if filepath.ToSlash(name) == f.content {
		rel, inside = ".", true
	}
	return !inside || !f.current.excludes(rel)
}

func (f *directoryFilesystem) Stat(name string) (fs.FileInfo, error) {
	info, err := f.Lstat(name)
	if err != nil || info.Mode()&fs.ModeSymlink == 0 {
		return info, err
	}
	return f.observed.Stat(f.Join(f.prefix, directoryName(name)))
}

func directoryName(name string) string {
	if name == "" || name == "/" {
		return "."
	}
	return name
}
