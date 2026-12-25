package git

import (
	"context"
	"io/fs"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	gogit "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/plumbing/transport/file"
	"github.com/go-git/go-git/v6/storage"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

const remoteInput = "app/cm.yaml"

type countedFixtureLoader struct {
	store             storage.Storer
	endpoint          url.URL
	revision, payload string
	calls             atomic.Int64
}

func (l *countedFixtureLoader) Load(endpoint *url.URL) (storage.Storer, error) {
	l.calls.Add(1)
	if endpoint.String() != l.endpoint.String() {
		return nil, transport.ErrRepositoryNotFound
	}
	return struct{ storage.Storer }{l.store}, nil
}

func remoteFetcher(t *testing.T, cacheRoot string) (*Fetcher, *countedFixtureLoader) {
	t.Helper()
	dir := t.TempDir()
	payload := manifesttest.YAML(manifesttest.ConfigMap("apps", "output", map[string]string{"value": "committed"}))
	mustInitRepoWithFiles(t, dir, map[string]string{remoteInput: payload})
	revision := mustSetRefToHEAD(t, dir, plumbing.Main.String())
	remote, err := gogit.PlainOpen(dir)
	assert.NoError(t, err)
	loader := &countedFixtureLoader{
		store: remote.Storer, payload: payload, revision: revision,
		endpoint: url.URL{Scheme: "git", Host: "remote.invalid", Path: "/source"},
	}
	server := file.NewTransport(file.Options{Loader: loader})
	fetcher := &Fetcher{
		Network: networktest.New(t),
		Cache:   cachetest.New(t, cacheRoot, sourcecache.New),
		Depth:   0,
		GitTransports: Transports{
			loader.endpoint.Scheme: func(ctx context.Context, req TransportRequest) (Connection, error) {
				return server.Connect(
					ctx,
					&transport.Request{URL: req.URL, Command: req.Command, Protocol: protocol.Version(req.Protocol)},
				)
			},
		},
	}
	return fetcher, loader
}

func TestFetcher_FixtureConcurrentAndWarmCache(t *testing.T) {
	t.Parallel()
	fetcher, loader := remoteFetcher(t, t.TempDir())
	repo := &manifest.GitRepository{
		Name: "remote", Namespace: "apps", URL: loader.endpoint.String(),
		Reference: &sourcev1.GitRepositoryRef{Branch: plumbing.Main.Short()},
	}
	var artifacts [2]*store.SourceArtifact
	var errors [2]error
	var workers sync.WaitGroup
	for i := range artifacts {
		workers.Go(func() {
			artifacts[i], errors[i] = fetchtest.Fetch(
				t.Context(),
				fetcher.Fetch,
				repo,
				(testInputs{}).readSet(repo),
				&sourcecache.Policy{MaxAge: sourcecache.Forever},
				nil,
			)
		})
	}
	workers.Wait()
	for _, err := range errors {
		assert.NoError(t, err)
	}
	assert.Equal(t, loader.calls.Load(), int64(1))
	assert.FatalIf(t, artifacts[0].Key == "", "source cache supplied no identity")
	assert.Equal(t, artifacts[0].Key, artifacts[1].Key)
	warm, err := fetchtest.Fetch(
		t.Context(),
		fetcher.Fetch,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		nil,
	)
	assert.NoError(t, err)
	assert.Equal(t, loader.calls.Load(), int64(1))
	assert.Equal(t, warm.Key, artifacts[0].Key)
	assert.Equal(t, warm.Revision, loader.revision)
	data, err := fs.ReadFile(warm.FS, remoteInput)
	assert.NoError(t, err)
	assert.Equal(t, string(data), loader.payload)
}
