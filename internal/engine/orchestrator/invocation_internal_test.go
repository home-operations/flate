package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestInvocation_LazySelectionLifetime(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{
		"completed", "resource_failure", "preparation_failure", "discovery_failure", "invalid_identity", "canceled",
	} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			testInvocationLazySelectionLifetime(t, stage)
		})
	}
}

func testInvocationLazySelectionLifetime(t *testing.T, stage string) {
	t.Helper()
	root, cacheDir := t.TempDir(), t.TempDir()
	invocation, err := NewInvocation(t.Context(), Config{Concurrency: 2, CacheDir: cacheDir})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
	files := map[string]string{
		"flux.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"owner",
				"./app",
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		),
		"app/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"app/cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("", "result", nil)),
		"lazy.txt":               strings.Repeat("retained source\n", 4096),
	}
	if stage == "resource_failure" {
		delete(files, "app/cm.yaml")
	}
	var archive bytes.Buffer
	testutil.WriteTar(t, &archive, files, 0o644)
	input, _, identity, err := invocation.Config.Cache.Acquire(t.Context(),
		sourcecache.ArchiveKey{Content: stage}, &sourcecache.Policy{},
		func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			_, writeErr := w.Write(archive.Bytes())
			return sourcecache.ProducerResult{}, writeErr
		})
	assert.NoError(t, err)
	artifact := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		FS:        input,
		LocalPath: root,
		LocalRoot: root,
		Content:   identity,
	}
	tree := Tree{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Input: artifact, Path: root}
	switch stage {
	case "preparation_failure":
		tree.Input = nil
		tree.Path = ""
	case "discovery_failure":
		tree.Path = filepath.Join(root, "absent")
	case "invalid_identity":
		tree.ID.Side = manifest.TreeHead + 1
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if stage == "canceled" {
		cancel()
	}
	err = invocation.Render(ctx, []Tree{tree})
	if stage == "completed" {
		assert.NoError(t, err)
	} else {
		assert.FatalIf(t, err == nil, "missing %s error", stage)
	}
	switch stage {
	case "canceled":
		assert.Equal(t, errors.Is(err, context.Canceled), true)
	case "invalid_identity":
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	}
	assert.Equal(t, errors.Is(invocation.err, err), true)
	data, readErr := fs.ReadFile(input, "lazy.txt")
	assert.NoError(t, readErr)
	assert.Equal(t, string(data), files["lazy.txt"])
	if stage == "completed" || stage == "resource_failure" {
		assert.Equal(t, len(invocation.Results), 1)
		retained, retainedErr := fs.ReadFile(invocation.results[0].cfg.Input.FS, "lazy.txt")
		assert.NoError(t, retainedErr)
		assert.Equal(t, string(retained), files["lazy.txt"])
		projected, projection := Select(invocation.results, err,
			[]manifest.NamedResource{testutil.KustomizationID("apps", "owner")}, nil)
		assert.Equal(t, len(projected), 1)
		assert.Equal(t, len(projected[0].Objects) > 0, true)
		if stage == "completed" {
			assert.NoError(t, projection.Selected)
			assert.Equal(t, len(projected[0].Manifests) > 0, true)
		}
	}
	invocation.Results = nil
	assert.NoError(t, invocation.Close())
	assert.NoError(t, invocation.Close())
	_, readErr = fs.ReadFile(input, "lazy.txt")
	assert.Equal(t, errors.Is(readErr, fs.ErrClosed), true)
	res, sweepErr := sourcecache.Sweep(t.Context(), cacheDir, sourcecache.SweepOpts{})
	assert.NoError(t, sweepErr)
	assert.Equal(t, len(res.Errors), 0)
}

func TestInvocation_ValidationAndPartialAllocation(t *testing.T) {
	t.Parallel()
	valid := Tree{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}
	malformed := Tree{ID: manifest.TreeID{Cluster: "../app", Side: manifest.TreeHead}}
	for _, tc := range []struct {
		name, setup, identityError string
		trees                      []Tree
	}{
		{name: "duplicate", identityError: "duplicate tree ./1", trees: []Tree{valid, valid}},
		{name: "malformed_before_supply", setup: "supply", identityError: `invalid cluster path "../app"`, trees: []Tree{malformed}},
		{name: "duplicate_before_transport", setup: "transport", identityError: "duplicate tree ./1", trees: []Tree{valid, valid}},
		{name: "malformed_before_cache", setup: "cache", identityError: `invalid cluster path "../app"`, trees: []Tree{malformed}},
		{name: "supply", setup: "supply", trees: []Tree{valid}},
		{name: "transport", setup: "transport", trees: []Tree{valid}},
		{name: "cache", setup: "cache", trees: []Tree{valid}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{Concurrency: 2, CacheDir: filepath.Join(t.TempDir(), "cache")}
			switch tc.setup {
			case "supply":
				cfg.Supply = []store.Declaration{{Doc: map[string]any{"kind": "ConfigMap"}}}
			case "transport":
				cfg.GitTransports = sourcegit.Transports{"": nil}
			case "cache":
				testutil.WriteFileAt(t, cfg.CacheDir, "not a directory")
			}
			invocation, err := RenderTrees(t.Context(), tc.trees, cfg)
			t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
			assert.FatalIf(t, err == nil, "missing %s error", tc.name)

			if tc.identityError != "" {
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				assert.Equal(t, err.Error(), tc.identityError)
				assert.Equal(t, invocation == nil, true)
				if tc.setup != "cache" {
					_, statErr := os.Stat(cfg.CacheDir)
					assert.Equal(t, errors.Is(statErr, fs.ErrNotExist), true)
				}
				return
			}

			if tc.setup == "transport" {
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
			}
			if tc.setup == "cache" || tc.setup == "transport" {
				assert.FatalIf(t, invocation == nil || invocation.Config.Network == nil,
					"allocated network lost on %s initialization failure: %v", tc.setup, err)
				assert.Equal(t, errors.Is(invocation.err, err), true)
				assert.NoError(t, invocation.Close())
				assert.NoError(t, invocation.Close())
			} else {
				assert.Equal(t, invocation == nil, true)
			}
		})
	}
}

func TestInvocation_InjectedResources(t *testing.T) {
	t.Parallel()
	for _, ownership := range []string{"borrowed", "transferred"} {
		t.Run(ownership, func(t *testing.T) {
			t.Parallel()
			cacheDir := t.TempDir()
			cache, err := sourcecache.New(t.Context(), cacheDir)
			assert.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, cache.Close()) })
			network := new(source.Network)
			t.Cleanup(network.Close)
			trees := []Tree{{
				ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: t.TempDir(),
			}}
			cfg := Config{Concurrency: 2, Cache: cache, Network: network}
			invocation, err := RenderTrees(t.Context(), trees, cfg)
			assert.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
			assert.Equal(t, invocation.releaseCache == nil, true)
			assert.Equal(t, invocation.releaseNetwork == nil, true)
			if ownership == "transferred" {
				invocation.releaseCache, invocation.releaseNetwork = cache.Close, network.Close
			}
			assert.NoError(t, invocation.Close())
			res, err := sourcecache.Sweep(t.Context(), cacheDir, sourcecache.SweepOpts{})
			if ownership == "borrowed" {
				assert.FatalIf(t, err == nil && len(res.Errors) == 0, "borrower released caller cache")
			} else {
				assert.NoError(t, err)
				assert.Equal(t, len(res.Errors), 0)
			}
			assert.NoError(t, cache.Close())
			res, err = sourcecache.Sweep(t.Context(), cacheDir, sourcecache.SweepOpts{})
			assert.NoError(t, err)
			assert.Equal(t, len(res.Errors), 0)
		})
	}
}
