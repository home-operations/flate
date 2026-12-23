package git

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/protocol"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/networktest"
)

func testSparseWireRestartWithReader(t *testing.T) {
	t.Helper()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var restart atomic.Bool
	steps, resume := make(chan bool), make(chan struct{})
	peer := &testutil.SparsePeer{
		Store: fixture.Repo.Storer, Version: protocol.V2, Filter: true,
		Reply: func(pack *testutil.SparsePack) (string, error) {
			if !restart.Load() || !pack.Exact && pack.Filter != "" {
				return "", nil
			}
			select {
			case steps <- pack.Exact:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			select {
			case <-resume:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			if pack.Exact {
				return "", errors.New("exact objects unavailable")
			}
			return "", nil
		},
	}
	spec, inputs := sparseHTTPS(t, peer, false)
	spec.SparseCheckout = []string{"app"}
	root := t.TempDir()
	f := &Fetcher{Cache: cachetest.New(t, root, sourcecache.New), Network: networktest.New(t), Depth: 1}
	fetch := func() (*store.SourceArtifact, error) {
		return fetchtest.Fetch(ctx, f.Fetch, spec, inputs.readSet(spec), &sourcecache.Policy{}, nil)
	}
	first, err := fetch()
	assert.NoError(t, err)
	assert.Equal(t, first.Revision, fixture.Head.String())
	assert.NoError(t, f.Cache.Close())
	old := sparseWireMarker(t, root, first.Key)
	f.Cache = cachetest.New(t, root, sourcecache.New)
	first, err = fetchtest.Fetch(
		ctx, f.Fetch, spec, inputs.readSet(spec), &sourcecache.Policy{MaxAge: sourcecache.Forever}, nil,
	)
	assert.NoError(t, err)
	const file = "app/input.yaml"
	want, err := os.ReadFile(filepath.Join(fixture.Root, file))
	assert.NoError(t, err)
	assertWorktree(t, first.FS, file, string(want))
	branch := plumbing.NewBranchReferenceName("master")
	assert.NoError(t, fixture.Repo.Storer.SetReference(plumbing.NewHashReference(branch, fixture.Base)))
	restart.Store(true)

	type result struct {
		artifact *store.SourceArtifact
		err      error
	}
	done := make(chan result, 1)
	go func() {
		artifact, fetchErr := fetch()
		done <- result{artifact: artifact, err: fetchErr}
	}()
	staging := filepath.Join(root, "oci", "git", first.Key, "staging")
	var failedCopy string
	for _, wantExact := range []bool{true, false} {
		select {
		case exact := <-steps:
			assert.Equal(t, exact, wantExact)
		case early := <-done:
			t.Fatalf("fetch completed before retry observation (exact=%t): %v", wantExact, early.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		assert.Diff(t, sparseWireMarker(t, root, first.Key), old)
		assertWorktree(t, first.FS, file, string(want))
		copies, err := os.ReadDir(staging)
		assert.NoError(t, err)
		assert.FatalIf(t, len(copies) != 1, "expected one unpublished copy, got %v", copies)
		if wantExact {
			failedCopy = copies[0].Name()
		} else {
			assert.ErrorIf(t, copies[0].Name() == failedCopy, "retry inherited the unpublished sparse copy")
		}
		resume <- struct{}{}
	}
	retried := <-done
	assert.NoError(t, retried.err)
	assert.Equal(t, retried.artifact.Key, first.Key)
	assert.Equal(t, retried.artifact.Revision, fixture.Base.String())
	assertWorktree(t, first.FS, file, string(want))
	assert.Equal(t, sparseWireCopyCount(t, root), 2)
}
