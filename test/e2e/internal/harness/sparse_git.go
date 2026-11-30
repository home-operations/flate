package harness

import (
	"context"
	"maps"
	"net/url"
	"slices"
	"sync"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/transport"

	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

// UseSparseGit requires a filtered tree request and an exact-blob request for each transfer.
func (c *Case) UseSparseGit(t *testing.T, endpoint string, witnesses map[string]string) {
	t.Helper()
	address, err := url.Parse(endpoint)
	assert.NoError(t, err)
	c.references = nil
	declaredRoute := c.transport.git[address.Scheme]
	probeRoute := c.transport.probeGit[address.Scheme]
	var mu sync.Mutex
	var packs []testutil.SparsePack
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		var filtered, exact int
		for _, pack := range packs {
			switch {
			case pack.Filter == "blob:none":
				filtered++
			case pack.Exact:
				exact++
			}
		}
		if filtered == 0 || filtered != exact {
			t.Errorf("filtered fetches = %d, exact fetches = %d", filtered, exact)
		}
		if len(witnesses) == 0 {
			return
		}
		assert.Equal(t, filtered+exact, len(packs))
		st, err := c.fixture.Load(address)
		assert.NoError(t, err)
		for _, name := range slices.Sorted(maps.Keys(witnesses)) {
			hash := plumbing.NewHash(c.fixture.Resolve(t, "@@commit:"+name+"@@", ""))
			commit, err := object.GetCommit(st, hash)
			assert.NoError(t, err)
			file, err := commit.File(witnesses[name])
			assert.NoError(t, err)
			assert.ErrorIf(t, !slices.ContainsFunc(packs, func(pack testutil.SparsePack) bool {
				return pack.Filter == "blob:none" && slices.Contains(pack.Wants, hash)
			}), "missing filtered request for %s", name)
			assert.ErrorIf(t, !slices.ContainsFunc(packs, func(pack testutil.SparsePack) bool {
				return pack.Exact && slices.Contains(pack.Wants, file.Hash)
			}), "missing exact request for %s", name)
		}
	})
	connect := func(ctx context.Context, req sourcegit.TransportRequest, route sourcegit.Transport, observe func(*testutil.SparsePack)) (sourcegit.Connection, error) {
		if req.URL.String() != endpoint {
			return route(ctx, req)
		}
		if req.Command != transport.UploadPackService {
			return nil, transport.ErrUnsupportedService
		}
		st, err := c.fixture.Load(req.URL)
		if err != nil {
			return nil, err
		}
		peer := &testutil.SparsePeer{
			Store: st, Version: protocol.Version(req.Protocol), Filter: true,
			Observe: observe,
		}
		conn := peer.Connect()
		t.Cleanup(func() {
			assert.NoError(t, conn.Close())
			assert.NoError(t, <-conn.Result)
		})
		return conn, nil
	}
	c.transport.git[address.Scheme] = func(ctx context.Context, req sourcegit.TransportRequest) (sourcegit.Connection, error) {
		return connect(ctx, req, declaredRoute, func(pack *testutil.SparsePack) {
			mu.Lock()
			defer mu.Unlock()
			packs = append(packs, *pack)
		})
	}
	c.transport.probeGit[address.Scheme] = func(ctx context.Context, req sourcegit.TransportRequest) (sourcegit.Connection, error) {
		return connect(ctx, req, probeRoute, nil)
	}
}
