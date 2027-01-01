package oci

import (
	"bytes"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/fetchtest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testFetcherRevalidationCase(t *testing.T, operation *string,
) {
	t.Helper()

	v1 := newFakeOCIArtifact(t, map[string]string{"app.yaml": manifesttest.YAML(map[string]string{"version": "v1"})})
	v2 := newFakeOCIArtifact(t, map[string]string{"app.yaml": manifesttest.YAML(map[string]string{"version": "v2"})})
	v2.manifestType = "application/json"
	registry := newMutableFakeRegistry(t, v1, v2)

	var heads, manifests, layers atomic.Int32
	var failResolve atomic.Bool
	handler := registry.server.Config.Handler
	registry.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testFetcherRevalidationCaseCallback(
			w,
			r,
			testFetcherRevalidationCaseCallbackInputs{
				heads:       &heads,
				manifests:   &manifests,
				layers:      &layers,
				failResolve: &failResolve,
				handler:     &handler,
			},
		)
	},
	)
	registry.server.StartTLS()
	root := t.TempDir()
	f := &Fetcher{Network: newTestNetwork(t), Cache: cachetest.New(t, root, sourcecache.New)}
	repo := &manifest.OCIRepository{
		Name:          "revalidate",
		Namespace:     "test",
		URL:           "oci://" + mustURL(t, registry.server.URL).Host + "/app",
		Insecure:      true,
		Reference:     &sourcev1.OCIRepositoryRef{Tag: "latest"},
		LayerSelector: &sourcev1.OCILayerSelector{Operation: (*operation)},
	}
	var identity string
	for _, step := range []struct {
		phase        string
		heads, pulls int32
	}{
		{"initial", 0, 1},
		{"unchanged", 1, 0},
		{"reopened", 1, 0},
		{"changed", 1, 1},
		{"missing", 0, 1},
		{"truncated", 0, 1},
		{"resolve failure", 1, 0},
	} {
		phase := step.phase
		if phase == "missing" || phase == "truncated" {
			payload := v2.layer
			payload = revalidationPayload(t, payload, operation)
			found := 0
			err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				return testFetcherRevalidationCaseCallback2(
					path,
					entry,
					err,
					testFetcherRevalidationCaseCallback2Inputs{phase: &phase, payload: &payload, found: &found},
				)
			},
			)
			assert.FatalIf(t, err != nil || found != 1, "%s backing: found=%d error=%v", phase, found, err)
		}
		if phase == "reopened" || phase == "missing" || phase == "truncated" {
			{
				err := f.Cache.Close()
				assert.NoError(t, err)
			}

			f.Cache = cachetest.New(t, root, sourcecache.New)
		}
		if phase == "changed" {
			registry.setArtifact(1)
		}
		failResolve.Store(phase == "resolve failure")
		beforeHeads, beforeManifests, beforeLayers := heads.Load(), manifests.Load(), layers.Load()
		art, err := fetchtest.Fetch(
			t.Context(),
			f.Fetch,
			repo,
			(testInputs{}).readSet(repo),
			&sourcecache.Policy{MaxAge: repo.SourceInterval()},
			nil,
		)
		h, m, l := heads.Load()-beforeHeads, manifests.Load()-beforeManifests, layers.Load()-beforeLayers
		assert.FatalIf(
			t,
			h != step.heads || m != step.pulls || l != step.pulls,
			"%s HEAD/manifest GET/layer GET=%d/%d/%d, want %d/%d/%d",
			phase, h, m, l, step.heads, step.pulls, step.pulls,
		)
		t.Logf("%s HEAD/manifest GET/layer GET=%d/%d/%d", phase, h, m, l)
		if phase == "resolve failure" {
			assert.FatalIf(
				t,
				err == nil || !errors.Is(err, manifest.ErrFlux) || art != nil,
				"stale revalidation result: artifact=%+v error=%v",
				art,
				err,
			)
			continue
		}
		assert.NoError(t, err)

		got := sourcecache.AcquisitionIdentity(art.FS)
		checkRevalidationIdentity(t, phase, &identity, got)

		checkRevalidationOutput(t, revalidationOutput{
			operation: *operation, phase: phase, v1: &v1, v2: &v2, art: art,
		})
	}
}

type testFetcherRevalidationCaseCallbackInputs struct {
	heads       *atomic.Int32
	manifests   *atomic.Int32
	layers      *atomic.Int32
	failResolve *atomic.Bool
	handler     *http.Handler
}

func testFetcherRevalidationCaseCallback(
	w http.ResponseWriter,
	r *http.Request,
	testCaseInput testFetcherRevalidationCaseCallbackInputs,
) {
	switch {
	case strings.Contains(r.URL.Path, "/manifests/") && r.Method == http.MethodHead:
		testCaseInput.heads.
			Add(1)
		if testCaseInput.failResolve.Load() {
			http.Error(w, "resolution failed", http.StatusBadRequest)
			return
		}
	case strings.Contains(r.URL.Path, "/manifests/"):
		testCaseInput.manifests.
			Add(1)
	case strings.Contains(r.URL.Path, "/blobs/"):
		testCaseInput.layers.
			Add(1)
	}
	(*testCaseInput.handler).
		ServeHTTP(w, r)
}

type testFetcherRevalidationCaseCallback2Inputs struct {
	phase   *string
	payload *[]byte
	found   *int
}

func testFetcherRevalidationCaseCallback2(
	path string,
	entry fs.DirEntry,
	err error,
	testCaseInput testFetcherRevalidationCaseCallback2Inputs,
) error {
	if err != nil || !entry.Type().IsRegular() {
		return err
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, (*testCaseInput.payload)) {
		return err
	}
	(*testCaseInput.found)++
	if (*testCaseInput.phase) == "missing" {
		return os.Remove(path)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return err
	}
	return os.WriteFile(path, []byte("truncated"), 0o600)
}
