package oci

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/fetchtest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/opencontainers/go-digest"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testFetcherFreshnessCase(t *testing.T, tt *struct {
	name        string
	interval    time.Duration
	pinned      bool
	mixed       bool
	advance     bool
	offline     bool
	failRefresh bool
	blockBlobs  bool
},
) {
	t.Helper()

	v1 := newFakeOCIArtifact(t, map[string]string{"app.yaml": manifesttest.YAML(map[string]string{"version": "v1"})})
	v2 := newFakeOCIArtifact(t, map[string]string{"app.yaml": manifesttest.YAML(map[string]string{"version": "v2"})})
	if tt.pinned {
		v1.manifestDigest = ""
	}
	registry := newMutableFakeRegistry(t, v1, v2)

	var resolves, pulls atomic.Int32
	var blockBlobs atomic.Bool
	handler := registry.server.Config.Handler
	registry.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testFetcherFreshnessCaseCallback(
			w,
			r,
			testFetcherFreshnessCaseCallbackInputs{
				resolves:   &resolves,
				pulls:      &pulls,
				blockBlobs: &blockBlobs,
				handler:    &handler,
			},
		)
	},
	)
	registry.server.StartTLS()
	f := &Fetcher{Network: newTestNetwork(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
	repo := &manifest.OCIRepository{
		Name: "freshness", Namespace: "test",
		URL: "oci://" + mustURL(t, registry.server.URL).Host + "/app", Insecure: true,
		Interval:  &metav1.Duration{Duration: time.Hour},
		Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
	}
	if tt.pinned {
		repo.Reference = &sourcev1.OCIRepositoryRef{Digest: digest.SHA512.FromBytes(v1.manifest).String()}
		if tt.mixed {
			repo.Reference.Tag = "latest"
			repo.Reference.SemVer = "1.x"
		}
	}
	first, err := fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{MaxAge: tt.interval},
		nil,
	)
	assert.NoError(t, err)

	{
		got := mustReadFile(t, first.FS, "app.yaml")
		assert.FatalIf(t, got != manifesttest.YAML(map[string]string{"version": "v1"}), "first content = %q", got)
	}
	beforeResolve, beforePull := resolves.Load(), pulls.Load()
	assert.FatalIf(
		t,
		beforeResolve == 0 || beforePull == 0,
		"first fetch: resolves=%d pulls=%d",
		beforeResolve,
		beforePull,
	)
	if tt.advance {
		registry.setArtifact(1)
	}
	blockBlobs.Store(tt.blockBlobs)
	if tt.offline {
		registry.server.Close()
	}
	shared := &Fetcher{Network: newTestNetwork(t), Cache: f.Cache}
	second, err := fetchtest.Fetch(
		t.Context(),
		shared.Fetch,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{MaxAge: tt.interval},
		nil,
	)
	if tt.failRefresh {
		assert.FatalIf(t, err == nil, "%s", "expected refresh to fail after registry shutdown")

		{
			got := mustReadFile(t, first.FS, "app.yaml")
			assert.FatalIf(
				t,
				got != manifesttest.YAML(map[string]string{"version": "v1"}),
				"failed refresh damaged held content: %q",
				got,
			)
		}
		return
	}
	assert.NoError(t, err)

	want := manifesttest.YAML(map[string]string{"version": "v1"})
	if tt.advance && !tt.offline {
		want = manifesttest.YAML(map[string]string{"version": "v2"})
		if second.Digest == first.Digest || second.Revision == first.Revision ||
			resolves.Load() <= beforeResolve ||
			pulls.Load() <= beforePull {
			t.Fatalf(
				"mutable tag was not refreshed: digest=%s revision=%s resolves=%d pulls=%d",
				second.Digest,
				second.Revision,
				resolves.Load()-beforeResolve,
				pulls.Load()-beforePull,
			)
		}
	} else if second.Digest != first.Digest || second.Revision != first.Revision || resolves.Load() != beforeResolve || pulls.Load() != beforePull {
		t.Fatalf(
			"cache hit changed digest/revision or requested content: resolves=%d pulls=%d",
			resolves.Load()-beforeResolve,
			pulls.Load()-beforePull,
		)
	}
	if second.Key != first.Key {
		t.Fatalf("acquisition key changed: %q -> %q", first.Key, second.Key)
	}
	{
		got := mustReadFile(t, second.FS, "app.yaml")
		assert.FatalIf(t, got != want, "second content = %q, want %q", got, want)
	}
}

type testFetcherFreshnessCaseCallbackInputs struct {
	resolves   *atomic.Int32
	pulls      *atomic.Int32
	blockBlobs *atomic.Bool
	handler    *http.Handler
}

func testFetcherFreshnessCaseCallback(
	w http.ResponseWriter,
	r *http.Request,
	testCaseInput testFetcherFreshnessCaseCallbackInputs,
) {
	if strings.Contains(r.URL.Path, "/manifests/") {
		testCaseInput.resolves.
			Add(1)
	}
	if strings.Contains(r.URL.Path, "/blobs/") {
		testCaseInput.pulls.
			Add(1)
		if testCaseInput.blockBlobs.Load() {
			http.Error(w, "blob pulls disabled", http.StatusServiceUnavailable)
			return
		}
	}
	(*testCaseInput.handler).
		ServeHTTP(w, r)
}
