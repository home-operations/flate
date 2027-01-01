package gittree

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6/plumbing"
	formatcfg "github.com/go-git/go-git/v6/plumbing/format/config"
	merklefs "github.com/go-git/go-git/v6/utils/merkletrie/filesystem"
	"github.com/go-git/go-git/v6/utils/merkletrie/noder"

	"github.com/home-operations/flate/internal/engine/source/sourceignore"
	"github.com/home-operations/flate/pkg/manifest"
)

type contentFingerprint struct {
	observations atomic.Pointer[InputObservations]
	once         sync.Once
	key          string
	err          error
}

// ContentFingerprint identifies selected bytes once per stable admitted view.
// Immutable views retain their acquisition identity; mutable identities remain separate.
func ContentFingerprint(ctx context.Context, input fs.FS) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	g, ok := input.(*FS)
	if !ok {
		return "", nil
	}
	for {
		content := g.content.Load()
		if content == nil {
			content = &contentFingerprint{}
			if !g.content.CompareAndSwap(nil, content) {
				continue
			}
		}
		run := false
		content.once.Do(func() {
			run = true
			content.initialize(ctx, g)
		})
		if errors.Is(content.err, context.Canceled) || errors.Is(content.err, context.DeadlineExceeded) {
			g.content.CompareAndSwap(content, nil)
			if !run && ctx.Err() == nil {
				continue
			}
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return content.key, content.err
	}
}

func (g *FS) identifyFiles(ctx context.Context, inventory InputObservations, fresh bool) error {
	files := inventory.Files
	selected := g.fingerprintOrigin()
	selected.fresh = fresh
	if !fresh && selected.root != "" && g.location != nil && g.location.Repository != nil &&
		(selected.git == nil || selected.git.identity == "") {
		reader := g.location.BorrowIndexReader()
		idx, err := reader.Storer.Index()
		reader.Release()
		if err != nil {
			return fmt.Errorf("read fingerprint index: %w", err)
		}
		prefix, err := filepath.Rel(g.location.RepositoryRoot, selected.root)
		if err != nil {
			return fmt.Errorf("relate fingerprint root %q: %w", selected.root, err)
		}
		selected.prefix = filepath.ToSlash(prefix)
		selected.nodes = map[string]noder.Noder{
			".": merklefs.NewRootNodeWithOptions(
				g.memberFilesystem(osfs.New(g.location.RepositoryRoot, osfs.WithBoundOS()), selected.root),
				nil,
				merklefs.Options{Index: idx},
			),
		}
	}
	for _, name := range sortedPaths(files) {
		mode, known := inventory.Types[name]
		identity, err := selected.identify(ctx, g, name, known && mode.IsRegular())
		switch {
		case fresh && errors.Is(err, fs.ErrNotExist):
			delete(files, name)
		case err != nil:
			return err
		default:
			files[name] = identity
		}
	}
	return nil
}

// FileDigests borrows completed selected-file evidence without reading content.
// Returned maps MUST remain read-only.
func (g *FS) FileDigests() map[string]string {
	if content := g.content.Load(); content != nil {
		if inventory := content.observations.Load(); inventory != nil {
			return inventory.Files
		}
	}
	return nil
}

// PolicyEvidence returns the ordered ignore-file content used to shape the view.
// Policy evidence MUST NOT be used as immutable source acquisition authority.
func (g *FS) PolicyEvidence() any {
	if g.policy == nil {
		return nil
	}
	files := g.policy.Evidence()
	content := make([]struct {
		Path string
		Data []byte
	}, 0, len(files))
	for _, file := range files {
		content = append(content, struct {
			Path string
			Data []byte
		}{file.Path, []byte(file.Data)})
	}
	return content
}

// PolicyKey identifies the rules that selected this filesystem's members.
func PolicyKey(input fs.FS) string {
	if g, ok := input.(*FS); ok {
		return g.policyKey
	}
	return ""
}

// SourcePolicy returns the admission's captured Flux policy without reshaping its files.
func (g *FS) SourcePolicy(ctx context.Context) (*sourceignore.Matcher, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return g.sourcePolicy(ctx, "", false)
}

func (c *contentFingerprint) initialize(ctx context.Context, g *FS) {
	inventory, err := g.observeInputs(ctx, false, nil)
	if err != nil {
		c.err = err
		return
	}
	if v, ok := g.view.(*gitView); ok && v.identity != "" {
		c.key = v.identity
		if len(g.membership.excluded) != 0 {
			c.key = manifest.Fingerprint(struct {
				Content, Excluded string
				ExcludedPaths     []string
			}{v.identity, g.membership.excluded.primary(), g.membership.excluded.tail()})
		}
	} else {
		c.key = manifest.Fingerprint(inventory.Files)
	}
	c.observations.Store(&inventory)
}

// InputObservations borrows selected identities and node kinds from one admitted view.
// Both maps MUST remain read-only.
type InputObservations struct {
	Files map[string]string
	Types map[string]fs.FileMode
}

func (g *FS) observeInputs(ctx context.Context, fresh bool, requested []string) (InputObservations, error) {
	v, native := g.view.(*gitView)
	contentParents := native && v.mode == Source
	var inventory InputObservations
	size := 0
	if native {
		size = len(v.nodes)
	}
	if fresh || native && v.identity != "" {
		inventory.Types = make(map[string]fs.FileMode, size)
	}
	if requested == nil {
		inventory.Files = make(map[string]string, size)
	}
	visit := func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return inventory.visit(ctx, name, entry, contentParents)
	}
	var err error
	if native {
		for name := range v.nodes {
			if g.excludes(name) {
				continue
			}
			if err = visit(name, gitEntry{v, name}, nil); err != nil {
				break
			}
		}
	} else {
		err = fs.WalkDir(g, ".", visit)
	}
	if err != nil {
		return InputObservations{}, err //nolint:wrapcheck // Preserve fs.WalkDir path errors and cancellation.
	}
	inventory.selectFiles(requested)
	if err := g.identifyFiles(ctx, inventory, fresh); err != nil {
		return InputObservations{}, err
	}
	return inventory, nil
}

func (i *InputObservations) visit(ctx context.Context, name string, entry fs.DirEntry, contentParents bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := entry.IsDir()
	if i.Files != nil && !directory {
		i.Files[name] = ""
	}
	if i.Types == nil || contentParents && directory && name != "." {
		return nil
	}
	i.Types[name] = entry.Type()
	// Source membership includes parents of every file, even when only one body is requested.
	if contentParents {
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			if _, known := i.Types[parent]; known {
				break
			}
			i.Types[parent] = fs.ModeDir
		}
	}
	return nil
}

func (g *FS) fingerprintOrigin() fileIdentity {
	var selected fileIdentity
	subdir := "."
	for input := g; input != nil; {
		switch current := input.view.(type) {
		case *localView:
			selected.root = filepath.Join(current.root, filepath.FromSlash(subdir))
			return selected
		case *scopedView:
			subdir = path.Join(current.path, subdir)
			input = current.parent
		case *gitView:
			if selected.git == nil && current.commit != plumbing.ZeroHash {
				selected.git, selected.origin = current, subdir
			}
			input, _ = current.current.(*FS)
		default:
			return selected
		}
	}
	return selected
}

type fileIdentity struct {
	fresh                bool
	git                  *gitView
	origin, prefix, root string
	nodes                map[string]noder.Noder
}

func (s *fileIdentity) loadNode(name string) error {
	if _, known := s.nodes[name]; known {
		return nil
	}
	dir := path.Dir(name)
	if err := s.loadNode(dir); err != nil {
		return err
	}
	parent := s.nodes[dir]
	if parent == nil {
		return nil
	}
	children, err := parent.Children()
	if err != nil {
		return fmt.Errorf("list fingerprint parent %q: %w", dir, err)
	}
	for _, child := range children {
		s.nodes[path.Join(dir, child.Name())] = child
	}
	return nil
}

func (s *fileIdentity) identify(ctx context.Context, g *FS, name string, regular bool) (string, error) {
	identity, err := s.blob(ctx, g, name, regular)
	if err != nil {
		return "", err
	}
	return manifest.Fingerprint([formatcfg.SHA1Size]byte(identity.Bytes())), nil
}

func (s *fileIdentity) blob(ctx context.Context, g *FS, name string, regular bool) (plumbing.Hash, error) {
	if err := ctx.Err(); err != nil {
		return plumbing.ZeroHash, err
	}
	var identity plumbing.Hash
	if g.policy != nil && !s.fresh && path.Base(name) == ".sourceignore" {
		if data, ok := g.policy.ReadPolicy(name); ok {
			hasher := plumbing.NewHasher(formatcfg.SHA1, plumbing.BlobObject, int64(len(data)))
			_, _ = io.WriteString(hasher, data)
			return hasher.Sum(), nil
		}
	}
	if s.git != nil {
		member := path.Join(s.origin, name)
		if s.git.identity != "" || s.git.changes[member] {
			if node := s.git.nodes[member]; node != nil {
				identity = node.hash
			}
		}
	}
	if identity == plumbing.ZeroHash && s.nodes != nil {
		member := path.Join(s.prefix, name)
		if err := s.loadNode(member); err != nil {
			return plumbing.ZeroHash, err
		}
		if node := s.nodes[member]; node != nil {
			identity, _ = plumbing.FromBytes(node.Hash()[:formatcfg.SHA1Size])
		}
	}
	if identity != plumbing.ZeroHash {
		return identity, nil
	}
	return g.identifyBody(ctx, name, regular)
}

type identityBuffer struct {
	hasher plumbing.Hasher
	reader identityReader
	bytes  [32 * 1024]byte
}

var identityBuffers = sync.Pool{New: func() any {
	return &identityBuffer{hasher: plumbing.NewHasher(formatcfg.SHA1, plumbing.BlobObject, 0)}
}}

func (g *FS) identifyBody(ctx context.Context, name string, regular bool) (plumbing.Hash, error) {
	if !regular {
		data, err := g.ReadFile(name)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		hasher := plumbing.NewHasher(formatcfg.SHA1, plumbing.BlobObject, int64(len(data)))
		_, _ = hasher.Write(data)
		return hasher.Sum(), nil
	}
	file, err := g.OpenRegular(name)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	info, err := file.Stat()
	if err != nil {
		return plumbing.ZeroHash, errors.Join(err, file.Close())
	}
	buffer := identityBuffers.Get().(*identityBuffer) //nolint:errcheck // The pool contains only identity buffers.
	defer func() {
		buffer.reader = identityReader{}
		identityBuffers.Put(buffer)
	}()
	buffer.reader = identityReader{ctx: ctx, input: file}
	buffer.hasher.Reset(plumbing.BlobObject, info.Size())
	n, err := io.CopyBuffer(&buffer.hasher, &buffer.reader, buffer.bytes[:])
	if err == nil && n != info.Size() {
		err = &fs.PathError{Op: "read", Path: name, Err: io.ErrUnexpectedEOF}
	}
	if readErr := errors.Join(err, file.Close()); readErr != nil {
		return plumbing.ZeroHash, readErr
	}
	return buffer.hasher.Sum(), nil
}

//nolint:containedctx // This adapter retains cancellation only for its enclosing file read.
type identityReader struct {
	ctx   context.Context
	input io.Reader
}

//nolint:wrapcheck // io.Reader MUST preserve EOF and cancellation identities.
func (r *identityReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.input.Read(p)
	if cancelErr := r.ctx.Err(); cancelErr != nil {
		return n, cancelErr
	}
	return n, err
}

// FreshRegular MUST use the caller's admitted membership and ignore mutable stat evidence.
// The caller has already observed a regular file. A missing file has an empty identity.
func (g *FS) FreshRegular(ctx context.Context, name string) (string, error) {
	if g.excludes(name) {
		return "", ctx.Err()
	}
	selected := g.fingerprintOrigin()
	selected.fresh = true
	identity, err := selected.identify(ctx, g, name, true)
	if errors.Is(err, fs.ErrNotExist) {
		return "", ctx.Err()
	}
	if err != nil {
		return "", err
	}
	return identity, ctx.Err()
}

// AdmittedInputs checks file bodies against the same path set available to discovery.
// Publication must independently recheck both membership and content with FreshInputs.
func (g *FS) AdmittedInputs(ctx context.Context) (InputObservations, error) {
	if v, ok := g.view.(*gitView); ok && v.identity == "" {
		return g.observeInputs(ctx, true, nil)
	}
	return g.FreshInputs(ctx, nil)
}

// FreshInputs MUST observe mutable bytes, membership and policy without prior operation memos or Git stat evidence.
// A nil request observes every file. An explicit request reads only those bodies while retaining complete node membership.
func (g *FS) FreshInputs(ctx context.Context, requested []string) (InputObservations, error) {
	if view, ok := g.view.(*gitView); ok && view.identity != "" {
		if _, err := ContentFingerprint(ctx, g); err != nil {
			return InputObservations{}, err
		}
		inventory := *g.content.Load().observations.Load()
		inventory.selectFiles(requested)
		return inventory, nil
	}
	input, err := g.freshInput(ctx, "")
	if err != nil {
		return InputObservations{}, err
	}
	return input.observeInputs(ctx, true, requested)
}

func (i *InputObservations) selectFiles(requested []string) {
	if requested == nil {
		return
	}
	selected := make(map[string]string, len(requested))
	for _, name := range requested {
		if mode, known := i.Types[name]; known && !mode.IsDir() {
			selected[name] = i.Files[name]
		}
	}
	i.Files = selected
}

func (g *FS) freshInput(ctx context.Context, directory string) (*FS, error) {
	directory = cmp.Or(directory, g.membership.excluded.primary())
	switch v := g.view.(type) {
	case *localView:
		admission, err := openDirectoryAt(ctx, g.location, g.membership.excluded.withPrimary(directory))
		if err != nil {
			return nil, err
		}
		input := newLocal(v.root, true, &localPolicy{})
		input.location = g.location
		input.membership = admission.membership
		// Only this freshness pass may reuse the detached Git directory listings.
		local := input.view.(*localView) //nolint:errcheck // newLocal installs a localView.
		local.repositoryRoot, local.directories = g.location.RepositoryRoot, admission.observed.directories
		_ = admission.Close()
		return input, nil
	case *scopedView:
		parentDirectory := ""
		if directory != "" {
			parentDirectory = path.Join(v.path, directory)
		}
		parent, err := v.parent.freshInput(ctx, parentDirectory)
		if err != nil {
			return nil, err
		}
		input, err := Sub(parent, v.path)
		if err != nil {
			return nil, err
		}
		return input.(*FS), nil //nolint:errcheck // Sub returns a scoped *FS for the native parent selected by freshInput.
	case *gitView:
		if v.refresh == nil {
			return g, nil
		}
		opts := *v.refresh
		opts.membership = g.membership
		opts.membership.excluded = g.membership.excluded.withPrimary(directory)
		opts.membership.captured = false
		opts.policy = nil
		if current, ok := opts.Current.(*FS); ok {
			fresh, err := current.freshInput(ctx, directory)
			if err != nil {
				return nil, err
			}
			opts.Current = fresh
			opts.CurrentObserved = v.commit.IsZero() &&
				slices.Equal(fresh.membership.excluded, opts.membership.excluded)
		}
		input, _, err := New(ctx, v.backing, v.commit, opts)
		return input, err
	default:
		selected := g.membership
		selected.excluded = selected.excluded.withPrimary(directory)
		return &FS{view: g.view, location: g.location, membership: selected, snapshot: &localPolicy{}}, nil
	}
}
