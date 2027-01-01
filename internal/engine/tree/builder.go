package tree

import (
	"bytes"
	"errors"
	"io/fs"
	"path"
	"slices"
	"strings"
)

// ErrConflict identifies incompatible node kinds at a construction path.
var ErrConflict = errors.New("file/directory conflict")

// ErrSealed identifies an operation on a builder whose ownership was transferred.
var ErrSealed = errors.New("builder is sealed")

// Builder owns mutable construction state and must not be copied or shared
// between renders or source producers. Reads can memoize lower metadata.
type Builder struct {
	view

	sealed bool
}

// NewBuilder creates a private overlay over lower, or an empty source builder
// when lower is nil. Only upper directory indexes and inserted bytes are copied.
func NewBuilder(lower fs.FS) *Builder {
	indexed, isTree := lower.(*Tree)
	b := &Builder{
		nodes:   make(map[string]*node),
		lower:   indexed,
		removed: make(map[string]struct{}),
	}
	if lower == nil || (isTree && indexed == nil) {
		b.nodes["."] = &node{name: ".", mode: fs.ModeDir | defaultDirectoryMode}
	} else if indexed == nil || indexed.input != nil {
		b.input = &foreignInput{lower: lower, memo: make(map[string]*node)}
	}
	return b
}

func (b *Builder) normalize(op, name string) (string, error) {
	if b.sealed {
		return "", &fs.PathError{Op: op, Path: name, Err: ErrSealed}
	}
	p := path.Clean(name)
	if name == "" || strings.ContainsRune(name, 0) || !fs.ValidPath(p) {
		return "", &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	}
	return p, nil
}

func (b *Builder) directory(name string) (*node, error) {
	if n := b.nodes[name]; n != nil {
		if !n.IsDir() {
			return nil, ErrConflict
		}
		return n, nil
	}
	n := &node{name: path.Base(name), mode: fs.ModeDir | defaultDirectoryMode}
	if lower, err := b.lookup(name); err == nil {
		if !lower.IsDir() {
			return nil, ErrConflict
		}
		b.copyDirectory(name, n, lower)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err := b.put(name, n); err != nil {
		return nil, err
	}
	return n, nil
}

func (b *Builder) put(name string, n *node) error {
	if name != "." {
		parent, err := b.directory(path.Dir(name))
		if err != nil {
			return err
		}
		i, exists := slices.BinarySearchFunc(parent.children, n.name, compareEntry)
		if exists {
			parent.children[i] = n
		} else {
			parent.children = slices.Insert(parent.children, i, fs.DirEntry(n))
		}
	}
	b.nodes[name] = n
	return nil
}

// AddDirectory preserves existing children, including those inherited from the lower tree.
func (b *Builder) AddDirectory(name string) error {
	p, err := b.normalize("mkdir", name)
	if err != nil {
		return err
	}
	_, err = b.directory(p)
	return err
}

// AddFile copies borrowed data. Directories and symlinks must be removed before replacement.
func (b *Builder) AddFile(name string, data []byte, mode fs.FileMode) error {
	n, err := b.addFile(name, mode)
	if err == nil {
		n.data = bytes.Clone(data)
	}
	return err
}

// AddImmutableFile retains data without copying. Neither the caller nor the tree may modify it.
func (b *Builder) AddImmutableFile(name string, data []byte, mode fs.FileMode) error {
	n, err := b.addFile(name, mode)
	if err == nil {
		n.data = data
	}
	return err
}

func (b *Builder) addFile(name string, mode fs.FileMode) (*node, error) {
	p, err := b.normalize(addFileOperation, name)
	if err != nil {
		return nil, err
	}
	if p == "." || mode.Type() != 0 {
		return nil, &fs.PathError{Op: addFileOperation, Path: name, Err: fs.ErrInvalid}
	}
	if n, err := b.lookup(p); err == nil && n.mode.Type() != 0 {
		return nil, &fs.PathError{Op: addFileOperation, Path: name, Err: ErrConflict}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	n := &node{name: path.Base(p), mode: mode}
	if err := b.put(p, n); err != nil {
		return nil, &fs.PathError{Op: addFileOperation, Path: name, Err: err}
	}
	return n, nil
}

// AddSymlink stores a lexical target, including dangling, absolute and escaping
// targets. Follow operations enforce confinement; raw scans do not follow links.
func (b *Builder) AddSymlink(name, target string) error {
	p, err := b.normalize(addSymlinkOperation, name)
	if err != nil {
		return err
	}
	if p == "." || strings.ContainsRune(target, 0) {
		return &fs.PathError{Op: addSymlinkOperation, Path: name, Err: fs.ErrInvalid}
	}
	if n, err := b.lookup(p); err == nil && n.mode&fs.ModeSymlink == 0 {
		return &fs.PathError{Op: addSymlinkOperation, Path: name, Err: ErrConflict}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	n := &node{name: path.Base(p), mode: fs.ModeSymlink | symbolicLinkMode, target: target}
	if err := b.put(p, n); err != nil {
		return &fs.PathError{Op: addSymlinkOperation, Path: name, Err: err}
	}
	return nil
}

// RemoveAll masks a subtree without mutating the lower tree. Recreated nodes
// never expose lower descendants of that subtree.
func (b *Builder) RemoveAll(name string) error {
	p, err := b.normalize("removeall", name)
	if err != nil {
		return err
	}
	for key := range b.nodes {
		if p == "." || key == p || strings.HasPrefix(key, p+"/") {
			delete(b.nodes, key)
		}
	}
	b.removed[p] = struct{}{}
	if p == "." {
		b.nodes["."] = &node{name: ".", mode: fs.ModeDir | defaultDirectoryMode}
		return nil
	}
	parentPath := path.Dir(p)
	if n, lookupErr := b.lookup(parentPath); errors.Is(lookupErr, fs.ErrNotExist) || (lookupErr == nil && !n.IsDir()) {
		return nil
	} else if lookupErr != nil {
		return lookupErr
	}
	parent, err := b.directory(parentPath)
	if err != nil {
		return &fs.PathError{Op: "removeall", Path: name, Err: err}
	}
	i, exists := slices.BinarySearchFunc(parent.children, path.Base(p), compareEntry)
	if exists {
		parent.children = slices.Delete(parent.children, i, i+1)
	}
	return nil
}

// Build transfers ownership to an immutable Tree and seals the builder.
func (b *Builder) Build() (*Tree, error) {
	if b.sealed {
		return nil, &fs.PathError{Op: "build", Path: ".", Err: ErrSealed}
	}
	b.sealed = true
	if b.input != nil {
		b.input.memo = nil
	}
	t := &Tree{view: b.view}
	b.view = view{}
	return t, nil
}

// Mount replaces a directory's indexed subtree with immutable content without copying bytes.
// Mounted inputs MUST remain read-only for the resulting tree lifetime.
func (b *Builder) Mount(name string, input fs.FS) error {
	p, err := b.normalize("mount", name)
	if err != nil {
		return err
	}
	info, err := fs.Stat(input, ".")
	if err != nil {
		//nolint:wrapcheck // The io/fs adapter preserves upstream errors and their PathError structure.
		return err
	}
	n := &node{
		name:    path.Base(p),
		mode:    info.Mode(),
		foreign: &foreignNode{source: input, path: ".", info: info, mount: p, upper: true},
	}
	if err := b.put(p, n); err != nil {
		return err
	}
	if b.input == nil {
		b.input = &foreignInput{}
	}
	if b.input.mounts == nil {
		b.input.mounts = make(map[string]fs.FS)
	}
	b.input.mounts[p] = input
	prefix := p + "/"
	for key := range b.nodes {
		if key != p && (p == "." || strings.HasPrefix(key, prefix)) {
			delete(b.nodes, key)
			delete(b.input.mounts, key)
		}
	}
	return nil
}

const (
	defaultDirectoryMode = 0o755
	symbolicLinkMode     = 0o777
)

func (b *Builder) copyDirectory(name string, n, lower *node) {
	*n = *lower
	if lower.foreign != nil {
		if lower.foreign.mount != "" {
			foreign := *lower.foreign
			foreign.info, foreign.upper = lower, true
			n.foreign = &foreign
		} else {
			n.foreign = &foreignNode{source: b.input.lower, path: name, info: lower, upper: true}
		}
		n.children = nil
	} else {
		n.children = slices.Clone(lower.children)
	}
}
