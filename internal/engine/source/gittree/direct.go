package gittree

import (
	"context"
	"io/fs"
	"path"
	"strings"
	"syscall"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6/plumbing"
)

type directView struct{ fs.FS }

type scopedView struct {
	directView

	parent *FS
	path   string
}

// Sub admits a subtree while retaining source-owned content provenance.
func Sub(input fs.FS, dir string) (fs.FS, error) {
	g, native := input.(*FS)
	input, err := fs.Sub(input, dir)
	if err != nil || !native {
		return input, err //nolint:wrapcheck // Sub forwards fs.Sub errors and its returned filesystem, including on failure.
	}
	sub := &struct {
		FS
		scopedView

		policyState localPolicy
	}{scopedView: scopedView{directView{input}, g, dir}}
	sub.view = &sub.scopedView
	sub.location = g.location
	sub.snapshot = &sub.policyState
	return &sub.FS, nil
}

// SourceDirectoryError retains the bounded filesystem's directory error.
type SourceDirectoryError struct{ Err error }

func (e *SourceDirectoryError) Error() string { return "open source directory: " + e.Err.Error() }

func (e *SourceDirectoryError) Unwrap() error { return e.Err }

func validateSourceDirectory(name string, isDir func(string) (bool, error)) error {
	if !fs.ValidPath(name) {
		return &SourceDirectoryError{Err: &fs.PathError{Op: statOperation, Path: name, Err: fs.ErrInvalid}}
	}
	dir := "."
	for part := range strings.SplitSeq(name, "/") {
		dir = path.Join(dir, part)
		directory, err := isDir(dir)
		if err == nil && !directory {
			err = &fs.PathError{Op: statOperation, Path: dir, Err: syscall.ENOTDIR}
		}
		if err != nil {
			return &SourceDirectoryError{Err: err}
		}
	}
	return nil
}

func (g *gitView) selectDirectory(name string) error {
	// Lstat can read a blob to determine the size of an intermediate entry.
	err := validateSourceDirectory(name, func(dir string) (bool, error) {
		node := g.nodes[dir]
		if node == nil {
			return false, &fs.PathError{Op: statOperation, Path: dir, Err: fs.ErrNotExist}
		}
		return node.mode.IsDir(), nil
	})
	if err != nil || name == "." {
		return err
	}
	prefix := name + "/"
	nodes := map[string]*gitNode{".": g.nodes["."]}
	for fullName, node := range g.nodes {
		if relative, ok := strings.CutPrefix(fullName, prefix); ok {
			nodes[relative] = node
		}
	}
	g.nodes = nodes
	g.list()
	return nil
}

func (g *directView) inspect(name string) (fs.FileInfo, string, error) {
	info, err := fs.Stat(g.FS, name)
	return info, "", err //nolint:wrapcheck // Preserve the filesystem's path errors.
}

func (g *directView) Lstat(
	name string,
) (fs.FileInfo, error) {
	//nolint:wrapcheck // Lstat forwards fs.Lstat PathError fields without resolving the final alias.
	return fs.Lstat(g.FS, name)
}

func (g *directView) ReadDir(
	name string,
) ([]fs.DirEntry, error) {
	//nolint:wrapcheck // ReadDir forwards fs.ReadDir entries and PathError fields.
	return fs.ReadDir(g.FS, name)
}

func (g *directView) ReadFile(
	name string,
) ([]byte, error) {
	//nolint:wrapcheck // ReadFile forwards fs.ReadFile bytes and PathError fields.
	return fs.ReadFile(g.FS, name)
}

func (g *directView) ReadLink(
	name string,
) (string, error) {
	//nolint:wrapcheck // ReadLink forwards fs.ReadLink targets and PathError fields.
	return fs.ReadLink(g.FS, name)
}

func (g *directView) OpenRegular(
	name string,
) (fs.File, error) {
	//nolint:wrapcheck // OpenRegular forwards the underlying Open file and PathError fields.
	return g.Open(name)
}

func subtreeView(
	ctx context.Context, backing billy.Filesystem, commit plumbing.Hash, opts *ViewOptions,
) (*FS, string, error) {
	current, identity := opts.Current, opts.CurrentContent
	var acquired *FS
	if current == nil {
		var err error
		acquired, identity, err = New(ctx, backing, commit, ViewOptions{
			Mode: Checkout, Location: opts.Location, Content: opts.Content, Worktree: opts.Worktree,
		})
		if err != nil {
			return acquired, "", err
		}
		current = acquired
	}
	err := validateSourceDirectory(opts.Directory, func(dir string) (bool, error) {
		info, err := fs.Lstat(current, dir)
		if err != nil {
			return false, err //nolint:wrapcheck // validateSourceDirectory wraps the original Lstat path error.
		}
		return info.IsDir(), nil
	})
	if err != nil {
		return warningOnly(acquired), "", err
	}
	scoped, err := Sub(current, opts.Directory)
	if err != nil {
		return warningOnly(acquired), "", err
	}
	view, key, err := New(ctx, nil, plumbing.ZeroHash, ViewOptions{
		Mode: opts.Mode, Location: opts.Location, Current: scoped, CurrentObserved: true,
		CurrentContent: identity, Content: struct{ Directory string }{opts.Directory},
		Ignore: opts.Ignore, Sparse: opts.Sparse,
	})
	if acquired != nil && len(acquired.Warnings) != 0 {
		if view == nil {
			view = warningOnly(acquired)
		} else {
			view.Warnings = acquired.Warnings
		}
	}
	return view, key, err
}
