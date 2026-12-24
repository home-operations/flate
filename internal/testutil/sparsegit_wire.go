//nolint:wrapcheck // The wire fixture preserves errors from each protocol operation.
package testutil

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/packfile"
	"github.com/go-git/go-git/v6/plumbing/format/pktline"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/protocol/capability"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/go-git/go-git/v6/storage"
	gitio "github.com/go-git/go-git/v6/utils/ioutil"
)

// SparsePack describes a request and the pack sent in response.
type SparsePack struct {
	Wants, Objects, Shallows []plumbing.Hash
	Filter                   string
	Depth, Bytes             int
	Exact                    bool
}

// SparsePeer serves controlled upload-pack responses from a fixture repository.
type SparsePeer struct {
	Store    storage.Storer
	Version  protocol.Version
	Filter   bool
	AllowPin bool
	Observe  func(*SparsePack)
	Reply    func(*SparsePack) (string, error)
}

func (p *SparsePeer) references() ([]*plumbing.Reference, error) {
	var refs []*plumbing.Reference
	it, err := p.Store.IterReferences()
	if err != nil {
		return nil, err
	}
	err = it.ForEach(func(ref *plumbing.Reference) error {
		refs = append(refs, ref)
		return nil
	})
	return refs, err
}

// Advertise writes the configured capabilities to the peer.
func (p *SparsePeer) Advertise(w io.Writer, httpRoute bool) error {
	if p.Version == protocol.V2 {
		ad := packp.CapabilityAdv{Version: protocol.V2}
		args := []string{"shallow"}
		if p.Filter {
			args = append(args, "filter")
		}
		ad.Capabilities.Set(capability.FetchCmd, args...)
		ad.Capabilities.Set(capability.LsRefs)
		return ad.Encode(w)
	}
	if httpRoute {
		if _, err := pktline.Writeln(w, "# service=git-upload-pack"); err != nil {
			return err
		}
		if err := pktline.WriteFlush(w); err != nil {
			return err
		}
	}
	refs, err := p.references()
	if err != nil {
		return err
	}
	ad := packp.AdvRefs{Version: p.Version, References: refs}
	ad.Capabilities.Set(capability.Shallow)
	for i, ref := range refs {
		if ref.Name() == plumbing.HEAD && ref.Type() == plumbing.SymbolicReference {
			target, err := p.Store.Reference(ref.Target())
			if err != nil {
				return fmt.Errorf("resolve fixture HEAD: %w", err)
			}
			ad.Capabilities.Set(capability.SymRef, "HEAD:"+ref.Target().String())
			refs[i] = plumbing.NewHashReference(plumbing.HEAD, target.Hash())
		}
	}
	if p.Filter {
		ad.Capabilities.Set(capability.Filter)
	}
	if p.AllowPin {
		ad.Capabilities.Set(capability.AllowTipSHA1InWant)
		ad.Capabilities.Set(capability.AllowReachableSHA1InWant)
	}
	return ad.Encode(w)
}

// Serve handles a stream from an SSH or transport-override client.
func (p *SparsePeer) Serve(stream io.ReadWriter) error {
	if err := p.Advertise(stream, false); err != nil {
		return err
	}
	for {
		err := p.Respond(stream, stream)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil || p.Version != protocol.V2 {
			return err
		}
	}
}

type sparseRequest struct {
	SparsePack

	command string
	haves   []plumbing.Hash
}

func (s *sparseRequest) read(r io.Reader) error {
	for {
		length, line, err := pktline.ReadLine(r)
		if err != nil {
			return err
		}
		if length == pktline.Flush {
			break
		}
		parts := strings.Fields(string(line))
		if len(parts) == 0 {
			continue
		}
		switch parts[0] {
		case "command=ls-refs", "command=fetch":
			s.command = parts[0]
		case "want":
			s.Wants = append(s.Wants, plumbing.NewHash(parts[1]))
		case "filter":
			s.Filter = parts[1]
		case "deepen":
			s.Depth, err = strconv.Atoi(parts[1])
			if err != nil {
				return err
			}
		case "have":
			s.haves = append(s.haves, plumbing.NewHash(parts[1]))
		}
	}
	return nil
}

// Respond writes the response to one Git request.
func (p *SparsePeer) Respond(r io.Reader, w io.Writer) error {
	var request sparseRequest
	if err := request.read(r); err != nil {
		return err
	}
	if request.command == "command=ls-refs" {
		refs, err := p.references()
		if err != nil {
			return err
		}
		if err := (&packp.LsRefsOutput{References: refs}).Encode(w); err != nil {
			return err
		}
		return pktline.WriteFlush(w)
	}

	walk, err := p.negotiate(r, w, &request)
	if err != nil {
		return err
	}
	request.Exact = walk.exact
	var mode string
	if p.Reply != nil {
		mode, err = p.Reply(&request.SparsePack)
	}
	if err != nil || mode == "malformed" {
		if p.Observe != nil {
			p.Observe(&request.SparsePack)
		}
		if err != nil {
			_, err = pktline.WriteError(w, err)
			return err
		}
		_, err = io.WriteString(w, "zzzz")
		return err
	}
	if mode == "incomplete" {
		walk.objects = nil
	}
	var buf bytes.Buffer
	if _, err := packfile.NewEncoder(&buf, p.Store, false).Encode(walk.objects, 0); err != nil {
		return err
	}
	pack := buf.Bytes()
	if mode == "truncated" {
		pack = pack[:10]
	}
	request.Objects, request.Bytes = walk.objects, len(pack)
	if p.Observe != nil {
		p.Observe(&request.SparsePack)
	}
	return p.writePack(w, pack, request.Shallows)
}

func (p *SparsePeer) negotiate(r io.Reader, w io.Writer, request *sparseRequest) (*sparsePackWalk, error) {
	walk, err := p.packObjects(request)
	if err != nil {
		return nil, err
	}
	request.Shallows = walk.shallows
	if p.Version == protocol.V2 {
		return walk, nil
	}
	// A stateful v0/v1 client waits for the shallow boundary before sending its haves.
	if request.Depth > 0 {
		update := packp.ShallowUpdate{Shallows: request.Shallows}
		if err := update.Encode(w); err != nil {
			return nil, err
		}
	}
	var haves packp.UploadHaves
	if err := haves.Decode(r); err != nil {
		return nil, err
	}
	if len(haves.Haves) == 0 {
		return walk, nil
	}
	request.haves = haves.Haves
	return p.packObjects(request)
}

func (p *SparsePeer) packObjects(request *sparseRequest) (*sparsePackWalk, error) {
	walk := &sparsePackWalk{
		store: p.Store, request: request, seen: make(map[plumbing.Hash]bool), exact: len(request.Wants) > 0,
	}
	for _, hash := range request.Wants {
		obj, err := p.Store.EncodedObject(plumbing.AnyObject, hash)
		if err != nil {
			return nil, err
		}
		walk.exact = walk.exact && obj.Type() == plumbing.BlobObject
		if err := walk.visit(hash, 1); err != nil {
			return nil, err
		}
	}
	return walk, nil
}

type sparsePackWalk struct {
	store    storage.Storer
	request  *sparseRequest
	seen     map[plumbing.Hash]bool
	objects  []plumbing.Hash
	shallows []plumbing.Hash
	exact    bool
}

func (w *sparsePackWalk) visit(hash plumbing.Hash, depth int) error {
	if w.seen[hash] || slices.Contains(w.request.haves, hash) {
		return nil
	}
	w.seen[hash] = true
	w.objects = append(w.objects, hash)
	obj, err := w.store.EncodedObject(plumbing.AnyObject, hash)
	if err != nil {
		return err
	}
	switch obj.Type() {
	case plumbing.CommitObject:
		return w.commit(obj, depth)
	case plumbing.TreeObject:
		return w.tree(obj, depth)
	case plumbing.TagObject:
		tag, err := object.DecodeTag(w.store, obj)
		if err != nil {
			return err
		}
		return w.visit(tag.Target, depth)
	case plumbing.BlobObject:
		return nil
	case plumbing.InvalidObject, plumbing.OFSDeltaObject, plumbing.REFDeltaObject, plumbing.AnyObject:
		return fmt.Errorf("unexpected fixture object type %s", obj.Type())
	}
	return fmt.Errorf("unknown fixture object type %d", obj.Type())
}

func (w *sparsePackWalk) commit(obj plumbing.EncodedObject, depth int) error {
	commit, err := object.DecodeCommit(w.store, obj)
	if err != nil {
		return err
	}
	if err := w.visit(commit.TreeHash, depth); err != nil {
		return err
	}
	if w.request.Depth > 0 && depth == w.request.Depth {
		if len(commit.ParentHashes) > 0 {
			w.shallows = append(w.shallows, commit.Hash)
		}
		return nil
	}
	for _, parent := range commit.ParentHashes {
		if err := w.visit(parent, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (w *sparsePackWalk) tree(obj plumbing.EncodedObject, depth int) error {
	tree, err := object.DecodeTree(w.store, obj)
	if err != nil {
		return err
	}
	for _, entry := range tree.Entries {
		if entry.Mode != filemode.Submodule && (entry.Mode == filemode.Dir || w.request.Filter == "") {
			if err := w.visit(entry.Hash, depth); err != nil {
				return err
			}
		}
	}
	return nil
}

const sparseSidebandChunk = 32 << 10

func (p *SparsePeer) writePack(w io.Writer, pack []byte, shallows []plumbing.Hash) error {
	if p.Version != protocol.V2 {
		if _, err := pktline.Writeln(w, "NAK"); err != nil {
			return err
		}
		_, err := w.Write(pack)
		return err
	}
	out := packp.FetchOutput{Packfile: true}
	if len(shallows) > 0 {
		out.ShallowInfo = &packp.ShallowInfo{Shallows: shallows}
	}
	if err := out.Encode(w); err != nil {
		return err
	}
	for len(pack) > 0 {
		n := min(len(pack), sparseSidebandChunk)
		if _, err := pktline.Write(w, append([]byte{1}, pack[:n]...)); err != nil {
			return err
		}
		pack = pack[n:]
	}
	return pktline.WriteFlush(w)
}

// SparsePeerConn adapts a pipe to the Git stream transport.
type SparsePeerConn struct {
	net.Conn

	Result <-chan error
}

// Reader supplies the peer response stream.
func (c SparsePeerConn) Reader() io.Reader { return c.Conn }

// Writer keeps the pipe open for further protocol commands.
func (c SparsePeerConn) Writer() io.WriteCloser { return gitio.WriteNopCloser(c.Conn) }

// Connect returns a local client pipe and the server result.
func (p *SparsePeer) Connect() SparsePeerConn {
	client, server := net.Pipe()
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		done <- p.Serve(server)
	}()
	return SparsePeerConn{Conn: client, Result: done}
}
