package cache

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"

	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/source/sourceignore"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/pkg/manifest"
)

type tarFS struct {
	root     *os.Root
	identity string
	name     string
	nodes    map[string]*tarNode
	files    map[string][]byte
	denied   map[string]bool
}
type tarNode struct {
	fs.FileInfo

	offset   int64
	header   int64
	sparse   bool
	explicit bool
	children []fs.DirEntry
}

func (n *tarNode) Type() fs.FileMode          { return n.Mode().Type() }
func (n *tarNode) Info() (fs.FileInfo, error) { return n, nil }
func (n *tarNode) Stat() (fs.FileInfo, error) { return n, nil }

type memoryFile struct {
	*tarNode
	bytes.Reader
}

func (*memoryFile) Close() error { return nil }

type tarFile struct {
	*tarNode
	io.Reader

	file *os.File
}

func (f *tarFile) Close() error {
	return f.file.Close() //nolint:wrapcheck // Preserve the backing file's PathError.
}

type tarDirectory struct {
	*tarNode

	cursor int
}

func (*tarDirectory) Read([]byte) (int, error) { return 0, fs.ErrInvalid }
func (*tarDirectory) Close() error             { return nil }

func (f *tarDirectory) ReadDir(n int) ([]fs.DirEntry, error) {
	if n > 0 && f.cursor == len(f.children) {
		return nil, io.EOF
	}
	end := len(f.children)
	if n > 0 {
		end = min(end, f.cursor+n)
	}
	entries := slices.Clone(f.children[f.cursor:end])
	f.cursor = end
	return entries, nil
}

func (t *tarFS) identify(content digest.Digest, key ArchiveKey) {
	t.identity = manifest.Fingerprint(struct {
		Digest  digest.Digest
		Ignore  string
		Policy  string
		Version int
	}{content, key.Ignore, key.Policy, key.shapeVersion()})
}

func (t *tarFS) lookup(name string) (*tarNode, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrInvalid}
	}
	for parent := name; len(t.denied) > 0 && parent != "."; parent = path.Dir(parent) {
		if t.denied[parent] {
			return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrPermission}
		}
	}
	node := t.nodes[name]
	if node == nil {
		return nil, &fs.PathError{Op: openOperation, Path: name, Err: fs.ErrNotExist}
	}
	return node, nil
}

func (t *tarFS) Stat(name string) (fs.FileInfo, error) {
	node, err := t.lookup(name)
	if err != nil {
		return nil, err
	}
	return node, nil
}

func (t *tarFS) Open(name string) (fs.File, error) {
	node, err := t.lookup(name)
	if err != nil {
		return nil, err
	}
	if node.IsDir() {
		return &tarDirectory{tarNode: node}, nil
	}
	if t.root == nil {
		return &memoryFile{tarNode: node, Reader: *bytes.NewReader(t.files[name])}, nil
	}
	file, err := t.root.Open(t.name)
	if err != nil {
		return nil, err //nolint:wrapcheck // tarFS.Open forwards the rooted blob Open PathError.
	}
	f := &tarFile{tarNode: node, file: file, Reader: io.NewSectionReader(file, node.offset, node.Size())}
	if node.sparse {
		tr := tar.NewReader(io.NewSectionReader(f.file, node.header, 1<<63-1-node.header))
		if _, err := tr.Next(); err != nil {
			_ = f.file.Close()
			return nil, err //nolint:wrapcheck // tarFS.Open forwards tar.Reader.Next failure for acquisition error classification.
		}
		f.Reader = tr
	}
	return f, nil
}

type positionReader struct {
	io.Reader

	offset int64
}

func (r *positionReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.offset += int64(n)
	return n, err //nolint:wrapcheck // positionReader.Read must return direct io.EOF for io.Copy and io.ReadAll.
}

func (r *positionReader) Seek(offset int64, whence int) (int64, error) {
	s, ok := r.Reader.(io.Seeker)
	if !ok {
		return r.offset, errors.ErrUnsupported
	}
	n, err := s.Seek(offset, whence)
	if err == nil {
		r.offset = n
	}
	return n, err //nolint:wrapcheck // positionReader.Seek forwards the underlying seeker result and error.
}

func alignNext(offset int64) int64 { return (offset + tarBlockSize - 1) / tarBlockSize * tarBlockSize }

type archiveReader struct {
	position          *positionReader
	reader            *tar.Reader
	key               ArchiveKey
	index             *tarFS
	total, nextHeader int64
}

func readArchive(r io.Reader, key ArchiveKey, index *tarFS) (*tarFS, error) {
	pos := &positionReader{Reader: r}
	a := archiveReader{position: pos, reader: tar.NewReader(pos), key: key, index: index}
	index.nodes = map[string]*tarNode{
		".": {FileInfo: (&tar.Header{Name: ".", Mode: cacheDirectoryMode, Typeflag: tar.TypeDir}).FileInfo()},
	}
	for {
		header := a.nextHeader
		h, err := a.reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("tar: %w", err)
		}
		if err := a.readEntry(h, header); err != nil {
			return nil, err
		}
	}
	// Disk-backed archives cannot read ignore files until the blob has a name.
	if index.root == nil || index.name != "" {
		if err := index.finish(key); err != nil {
			return nil, err
		}
	}
	return index, nil
}

func (a *archiveReader) readEntry(h *tar.Header, header int64) error {
	name, err := safepath.ArchiveName(h.Name)
	if err != nil {
		return err
	}
	if a.key.Policy == extractPolicy {
		const limit = 100 << 20
		if h.Size > limit-a.total {
			return fmt.Errorf("tar entry %q exceeds %d-byte extract limit", h.Name, limit)
		}
		a.total += h.Size
	}
	a.nextHeader = alignNext(a.position.offset + h.Size)
	link := h.Typeflag == tar.TypeSymlink || h.Typeflag == tar.TypeLink
	if a.key.Policy == extractPolicy && h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir {
		return fmt.Errorf("unsupported tar entry %q type %d", h.Name, h.Typeflag)
	}
	if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir && !link {
		return a.discardBody()
	}
	old := a.index.nodes[name]
	if admitParentsErr := a.admitParents(name, h.Typeflag == tar.TypeDir, link); admitParentsErr != nil {
		return admitParentsErr
	}
	if link {
		a.index.nodes[name] = &tarNode{
			FileInfo: (&tar.Header{Name: path.Base(name), Typeflag: tar.TypeSymlink}).FileInfo(),
		}
		if a.index.denied == nil {
			a.index.denied = make(map[string]bool)
		}
		a.index.denied[name] = true
		return nil
	}
	sparse := false
	for k := range h.PAXRecords {
		sparse = sparse || strings.HasPrefix(k, "GNU.sparse.")
	}
	a.normalizeHeader(name, h, old)
	a.index.nodes[name] = &tarNode{
		FileInfo: h.FileInfo(),
		offset:   a.position.offset,
		header:   header,
		sparse:   sparse,
		explicit: h.Typeflag == tar.TypeDir,
	}
	if h.Typeflag == tar.TypeDir {
		return nil
	}
	if a.index.root == nil {
		return a.readBody(name, h.Size)
	}
	if sparse {
		return a.discardBody()
	}
	return nil
}

func (a *archiveReader) readBody(name string, size int64) error {
	// Only trust a bounded size before the archive supplies the bytes.
	const preallocateLimit = 1 << 20
	var err error
	var data []byte
	if size <= preallocateLimit {
		data = make([]byte, size)
		_, err = io.ReadFull(a.reader, data)
	} else {
		data, err = io.ReadAll(a.reader)
	}
	if err != nil {
		return fmt.Errorf("read tar body: %w", err)
	}
	if a.index.files == nil {
		a.index.files = make(map[string][]byte)
	}
	a.index.files[name] = data
	a.nextHeader = alignNext(a.position.offset)
	return nil
}

func (a *archiveReader) discardBody() error {
	// Flux accepts source archives without an extract size limit.
	if _, err := io.Copy(
		io.Discard,
		a.reader,
	); err != nil {
		return fmt.Errorf("read tar body: %w", err)
	}
	a.nextHeader = alignNext(a.position.offset)
	return nil
}

func (a *archiveReader) admitParents(name string, directory, link bool) error {
	if !fs.ValidPath(name) {
		return &fs.PathError{Op: "archive", Path: name, Err: fs.ErrInvalid}
	}
	old := a.index.nodes[name]
	if old != nil && (old.IsDir() != directory || (old.Mode()&fs.ModeSymlink != 0) != link) {
		return tree.ErrConflict
	}
	for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
		if n := a.index.nodes[parent]; n != nil {
			if !n.IsDir() {
				return tree.ErrConflict
			}
			// Every indexed directory already has an unbroken chain to the root.
			break
		}
		mode := int64(cacheDirectoryMode)
		if a.key.Policy == extractPolicy {
			mode = 0o755
		}
		a.index.nodes[parent] = &tarNode{
			FileInfo: (&tar.Header{Name: path.Base(parent), Mode: mode, Typeflag: tar.TypeDir}).FileInfo(),
		}
	}
	return nil
}

func (a *archiveReader) normalizeHeader(name string, h *tar.Header, old *tarNode) {
	h.Name = path.Base(name)
	switch {
	case a.key.Policy == extractPolicy:
		h.Mode &= unixPermissionMask
		if old != nil {
			h.Mode = int64(old.Mode().Perm())
		}
	case h.Typeflag == tar.TypeDir:
		h.Mode = cacheDirectoryMode
	case h.Mode&0o111 != 0:
		h.Mode = 0o700
	default:
		h.Mode = privateFileMode
	}
	h.ModTime = time.Time{}
	if a.key.Policy == fixedPolicy {
		h.Uid, h.Gid, h.Uname, h.Gname = 0, 0, "", ""
		h.AccessTime, h.ChangeTime = time.Time{}, time.Time{}
	}
}

func (t *tarFS) finish(key ArchiveKey) error {
	t.list()
	if key.Policy == extractPolicy || key.Policy == "bucket" || key.Policy == fixedPolicy {
		return nil
	}
	matcher, err := sourceignore.NewFS(t, nil, key.Ignore, key.Policy == "source")
	if err != nil {
		return err
	}
	kept := map[string]bool{".": true}
	for name, node := range t.nodes {
		retainDirectory := node.IsDir() && node.explicit
		if name == "." || !node.Mode().IsRegular() && !retainDirectory {
			continue
		}
		matcher.Admit(kept, name, node.IsDir())
	}
	original := len(t.nodes)
	for name := range t.nodes {
		if !kept[name] {
			delete(t.nodes, name)
			delete(t.files, name)
		}
	}
	if len(t.nodes) != original {
		t.list()
	}
	return nil
}

func (t *tarFS) list() {
	for _, node := range t.nodes {
		node.children = nil
	}
	for name, node := range t.nodes {
		if name != "." && node.Mode()&fs.ModeSymlink == 0 {
			parent := t.nodes[path.Dir(name)]
			parent.children = append(parent.children, node)
		}
	}
	for _, node := range t.nodes {
		slices.SortFunc(node.children, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	}
}

func (t *tarFS) treeIdentity(ctx context.Context) (string, error) {
	type record struct {
		Path    string
		Mode    fs.FileMode
		Size    int64
		Content string
	}
	var backing *os.File
	var err error
	if t.root != nil {
		backing, err = t.root.Open(t.name)
		if err != nil {
			return "", fmt.Errorf("open cached tree: %w", err)
		}
		defer func() { _ = backing.Close() }()
	}
	// Empty files need a non-nil slice for stable JSON framing.
	data := []byte{}
	records := make([]record, 0, len(t.nodes))
	names := slices.AppendSeq(make([]string, 0, len(t.nodes)), maps.Keys(t.nodes))
	slices.Sort(names)
	for _, name := range names {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if name == "." {
			continue
		}
		node := t.nodes[name]
		records = append(records, record{Path: name, Mode: node.Mode(), Size: node.Size()})
		r := &records[len(records)-1]
		if !r.Mode.IsRegular() {
			continue
		}
		switch {
		case r.Size > int64(math.MaxInt):
			return "", manifest.NewError(
				manifest.ErrInput,
				nil,
				fmt.Sprintf("file %q exceeds addressable memory", name),
			)
		case backing == nil:
			data = t.files[name]
		case node.sparse:
			data, err = fs.ReadFile(t, name)
		default:
			data = slices.Grow(data[:0], int(r.Size))[:r.Size]
			_, err = backing.ReadAt(data, node.offset)
		}
		if err != nil {
			return "", fmt.Errorf("read cached tree content: %w", err)
		}
		r.Content = manifest.Fingerprint(data)
		if r.Content == "" {
			return "", manifest.NewError(manifest.ErrInput, nil, fmt.Sprintf("cannot hash file %q", name))
		}
	}
	fingerprint := manifest.Fingerprint(records)
	if fingerprint == "" {
		return "", manifest.NewError(manifest.ErrInput, nil, "cannot hash tree")
	}
	return fingerprint, nil
}
