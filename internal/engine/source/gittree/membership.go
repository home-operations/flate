package gittree

import (
	"cmp"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/helper/chroot"
	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/store"
)

type membership struct {
	excluded excludedDirectories
	ignored  map[string]struct{}
	captured bool
}

// An excludedDirectories value is immutable and puts the primary directory first.
type excludedDirectories []string

func (d excludedDirectories) primary() string {
	if len(d) == 0 {
		return ""
	}
	return d[0]
}

func (d excludedDirectories) tail() []string {
	if len(d) <= 1 {
		return nil
	}
	return d[1:]
}

// normalizeTail MUST only receive a new slice. A directory in the tail stays excluded when refresh replaces the primary.
func (d excludedDirectories) normalizeTail() excludedDirectories {
	tail := d.tail()
	if len(tail) <= 1 {
		return d
	}
	slices.Sort(tail)
	return d[:1+len(slices.Compact(tail))]
}

func (d excludedDirectories) withPrimary(directory string) excludedDirectories {
	if directory == d.primary() {
		return d
	}
	return slices.Concat(excludedDirectories{directory}, d.tail())
}

func (m *membership) matches(other *membership) bool {
	return slices.Equal(m.excluded, other.excluded) && maps.Equal(m.ignored, other.ignored)
}

func sourceOrigin(previous *FS, mode ViewMode, commit plumbing.Hash) *FS {
	if previous == nil || mode != Source || commit != plumbing.ZeroHash {
		return nil
	}
	switch prior := previous.view.(type) {
	case *localView, *directView:
		return cmp.Or(previous.sameFiles, previous)
	case *gitView:
		if prior.mode == Direct {
			return previous
		}
	}
	return nil
}

// AdmittedCheckout excludes arbitrary filesystems wrapped by New without directory admission.
func AdmittedCheckout(input fs.FS) bool {
	g, ok := input.(*FS)
	return ok && g.membership.captured
}

// PreservesFiles reports whether admission retained the same files at the same path.
func PreservesFiles(before, after *store.SourceArtifact) bool {
	if before == after {
		return true
	}
	if before == nil || after == nil || before.LocalPath != after.LocalPath {
		return false
	}
	return PreservesMembers(before.FS, after.FS)
}

// PreservesMembers ignores the mount path because a source alias can expose the same files at a different path.
func PreservesMembers(before, after fs.FS) bool {
	previous, beforeNative := before.(*FS)
	selected, afterNative := after.(*FS)
	if !beforeNative || !afterNative {
		return false
	}
	if selected == previous || selected.sameFiles == previous {
		return true
	}
	first, second := currentTree(previous), currentTree(selected)
	if first == nil || second == nil || first.mode != Source || second.mode != Source ||
		first.commit != plumbing.ZeroHash || second.commit != plumbing.ZeroHash {
		return false
	}
	firstInput, firstNative := first.current.(*FS)
	secondInput, secondNative := second.current.(*FS)
	// Comparing nodes without opening blobs requires the same admitted checkout.
	if !firstNative || !secondNative ||
		cmp.Or(firstInput.sameFiles, firstInput) != cmp.Or(secondInput.sameFiles, secondInput) ||
		!previous.membership.matches(&selected.membership) {
		return false
	}
	return maps.EqualFunc(first.nodes, second.nodes, func(a, b *gitNode) bool {
		return a.hash == b.hash && a.mode == b.mode
	}) && maps.Equal(first.denied, second.denied)
}

func openRegular(input fs.FS, name string) (fs.File, error) {
	if regular, ok := input.(interface {
		OpenRegular(string) (fs.File, error)
	}); ok {
		return regular.OpenRegular(name)
	}
	//nolint:wrapcheck // Preserve the admitted filesystem's path errors.
	return input.Open(name)
}

func (g *gitView) OpenRegular(name string) (fs.File, error) {
	if node := g.nodes[name]; node != nil && node.mode.IsRegular() && g.current != nil && !g.changes[name] {
		return openRegular(g.current, name)
	}
	return g.Open(name)
}

// ExcludeDirectory retains immutable source membership without the resolved active cache directory.
// Callers MUST supply the cache owner's directory before source observations begin.
func ExcludeDirectory(input *store.SourceArtifact, directory string) *store.SourceArtifact {
	if directory == "" {
		return input
	}
	root := cmp.Or(input.LocalRoot, input.LocalPath)
	g, native := input.FS.(*FS)
	if native {
		root = cmp.Or(g.fingerprintOrigin().root, root)
	}
	rel, err := filepath.Rel(root, directory)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return input
	}
	rel = filepath.ToSlash(rel)
	if native && slices.Contains(g.membership.excluded, rel) {
		return input
	}
	selected := &FS{snapshot: &localPolicy{}}
	if native {
		selected.view, selected.location = g.view, g.location
		selected.policy, selected.policyKey, selected.Warnings = g.policy, g.policyKey, g.Warnings
		selected.membership = g.membership
	} else {
		selected.view = &directView{input.FS}
		selected.location = &gitrepo.Location{ContentRoot: root}
	}
	selected.membership.excluded = slices.Concat(selected.membership.excluded, []string{rel}).normalizeTail()
	return input.WithSourceView(selected)
}

// SameView requires captured Git identity when comparing separate reader handles.
func (g *FS) SameView(other *FS) bool {
	if g == nil || other == nil || g.policyKey != other.policyKey || !g.membership.matches(&other.membership) {
		return false
	}
	switch view := g.view.(type) {
	case *gitView:
		right, ok := other.view.(*gitView)
		return ok && view.identity != "" && view.identity == right.identity
	case *scopedView:
		right, ok := other.view.(*scopedView)
		return ok && view.path == right.path && view.parent.SameView(right.parent)
	default:
		return false
	}
}

func (g *FS) excludes(name string) bool {
	if _, ignored := g.membership.ignored[name]; ignored {
		return true
	}
	if len(g.membership.excluded) == 0 {
		if scoped, ok := g.view.(*scopedView); ok {
			return scoped.parent.excludes(path.Join(scoped.path, name))
		}
		return false
	}
	return slices.ContainsFunc(g.membership.excluded, func(dir string) bool { return inDirectory(name, dir) })
}

func inDirectory(name, directory string) bool {
	rest, matched := strings.CutPrefix(name, directory)
	return directory == "." || matched && (rest == "" || rest[0] == '/')
}

// Open MUST keep excluded paths absent from file and directory handles.
//
//nolint:wrapcheck // Open forwards admitted files and PathError fields and retains joined read and close errors.
func (g *FS) Open(name string) (fs.File, error) {
	if g.excludes(name) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	file, err := g.view.Open(name)
	if err != nil || len(g.membership.excluded) == 0 && len(g.membership.ignored) == 0 {
		return file, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.IsDir() {
		return file, nil
	}
	entries, readErr := g.ReadDir(name)
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	return &gitFile{input: g, info: info, entries: entries}, nil
}

// OpenRegular MUST enforce membership even when the caller already observed metadata.
func (g *FS) OpenRegular(name string) (fs.File, error) {
	if g.excludes(name) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	return g.view.OpenRegular(name)
}

// ReadFile MUST keep optimized reads within the captured membership.
//
//nolint:wrapcheck // ReadFile forwards admitted bytes and the underlying PathError fields.
func (g *FS) ReadFile(name string) ([]byte, error) {
	if g.excludes(name) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	return g.view.ReadFile(name)
}

// Stat MUST report excluded paths as absent even when backing metadata exists.
func (g *FS) Stat(name string) (fs.FileInfo, error) {
	info, _, err := g.inspect(name)
	return info, err
}

func (g *FS) inspect(name string) (fs.FileInfo, string, error) {
	if g.excludes(name) {
		return nil, "", &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrNotExist}
	}
	return g.view.inspect(name)
}

// InspectedFile retains the path admitted by the source filesystem.
type InspectedFile struct {
	input fs.FS
	name  string
	path  string
}

// InspectFile ties metadata and the open operation to the same filesystem view.
func InspectFile(input fs.FS, name string) (fs.FileInfo, InspectedFile, error) {
	file := InspectedFile{input: input, name: name}
	if source, ok := input.(*FS); ok {
		info, absolute, err := source.inspect(name)
		if err == nil && info.Mode().IsRegular() {
			file.path = absolute
		}
		return info, file, err
	}
	info, err := fs.Stat(input, name)
	return info, file, err //nolint:wrapcheck // Preserve the filesystem's path errors.
}

// Open requires a regular file and an unchanged source view since inspection.
func (f InspectedFile) Open() (fs.File, error) {
	if f.path != "" {
		return openLocalFile(f.path)
	}
	return openRegular(f.input, f.name)
}

// CheckReadable must retain the read errors of the inspected filesystem.
func (f InspectedFile) CheckReadable() error {
	if f.path == "" {
		_, err := fs.ReadFile(f.input, f.name)
		return err //nolint:wrapcheck // The caller attributes the input read error.
	}
	file, err := f.Open()
	if err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, file)
	return errors.Join(err, file.Close())
}

// Lstat MUST enforce membership without following aliases.
//
//nolint:wrapcheck // Lstat forwards admitted metadata and the underlying PathError fields.
func (g *FS) Lstat(name string) (fs.FileInfo, error) {
	if g.excludes(name) {
		return nil, &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrNotExist}
	}
	return g.view.Lstat(name)
}

// ReadLink MUST report excluded paths as absent before resolving an alias.
//
//nolint:wrapcheck // ReadLink forwards admitted targets and the underlying PathError fields.
func (g *FS) ReadLink(name string) (string, error) {
	if g.excludes(name) {
		return "", &fs.PathError{Op: readLinkOperation, Path: name, Err: fs.ErrNotExist}
	}
	return g.view.ReadLink(name)
}

// ReadDir MUST never modify shared listings when it removes excluded entries.
//
//nolint:wrapcheck // ReadDir retains partial listings and the underlying PathError fields while filtering membership.
func (g *FS) ReadDir(name string) ([]fs.DirEntry, error) {
	if g.excludes(name) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	entries, err := g.view.ReadDir(name)
	if len(g.membership.excluded) == 0 && len(g.membership.ignored) == 0 {
		return entries, err
	}
	index := slices.IndexFunc(
		entries,
		func(entry fs.DirEntry) bool { return g.excludes(path.Join(name, entry.Name())) },
	)
	if index < 0 {
		return entries, err
	}
	selected := slices.Clone(entries[:index])
	for _, entry := range entries[index+1:] {
		if !g.excludes(path.Join(name, entry.Name())) {
			selected = append(selected, entry)
		}
	}
	return selected, err
}

type memberFilesystem struct {
	billy.Filesystem

	names fs.FS
	input *FS
	root  string
}

// Only native Billy backends may enumerate the host directory.
func (g *FS) memberFilesystem(files billy.Filesystem, root string) *memberFilesystem {
	bridge := &memberFilesystem{Filesystem: files, input: g, root: root}
	for selected := g; len(selected.membership.excluded) == 0; {
		scoped, ok := selected.view.(*scopedView)
		if !ok {
			return bridge
		}
		selected = scoped.parent
	}
	backend, err := files.Chroot(".")
	if err != nil {
		return bridge
	}
	native := false
	switch backend := backend.(type) {
	case *osfs.BoundOS, *osfs.RootOS:
		native = true
	case *chroot.ChrootHelper:
		switch backend.Underlying().(type) {
		case *osfs.BoundOS, *osfs.RootOS:
			native = true
		}
	}
	if native {
		bridge.names = os.DirFS(files.Root())
	}
	return bridge
}

// ReadDir MUST filter excluded names before metadata access.
// Repository coordinates MUST stay intact for the index and .git/info/exclude.
//
//nolint:wrapcheck // ReadDir forwards backing ReadDir and DirEntry.Info PathError fields while retaining repository coordinates.
func (f *memberFilesystem) ReadDir(name string) ([]fs.DirEntry, error) {
	if f.names == nil {
		return f.Filesystem.ReadDir(name)
	}
	relative, err := filepath.Rel(f.root, filepath.Join(f.Filesystem.Root(), name))
	if err != nil {
		return nil, err
	}
	relative = filepath.ToSlash(relative)
	if f.input.excludes(relative) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	entries, err := fs.ReadDir(f.names, filepath.ToSlash(filepath.Clean(name)))
	if err != nil {
		return nil, err
	}
	selected := make([]fs.DirEntry, 0, len(entries))
	for _, entry := range entries {
		if f.input.excludes(path.Join(relative, entry.Name())) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		selected = append(selected, fs.FileInfoToDirEntry(info))
	}
	return selected, nil
}
