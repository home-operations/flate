package discovery_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_RemoteInputFailure(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, _ *http.Request) { requests.Add(1); fmt.Fprint(w, "VALUE=remote\n") },
		),
	)
	defer server.Close()
	root := t.TempDir()
	owner := manifesttest.Kustomization("apps", "owner", "./apps")
	owner.Spec.Interval.Duration = 5 * time.Minute
	testutil.WriteManifests(t, root, "flux.yaml", owner)
	testutil.WriteManifests(
		t,
		root,
		"orphan.yaml",
		manifesttest.ConfigMap("apps", "orphan", map[string]string{"VALUE": "orphan"}),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "remote", EnvSources: []string{server.URL}}},
			},
		),
	)
	st := store.New()
	result, err := discovery.Run(t.Context(), discovery.Config{Path: root, RepoRoot: root, Store: st})
	assert.FatalIf(
		t,
		!errors.Is(err, manifest.ErrInput) || result != nil,
		"fatal finalization published success: result=%+v err=%v",
		result,
		err,
	)
	assert.Equal(t, requests.Load(), int32(0))
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "remote"}
	assert.Equal(t, len(st.Productions(id, nil)), 0)
	id.Name = "orphan"
	assert.FatalIf(t, st.GetObject(id) != nil, "%v", "fatal finalization promoted an orphan")
}

func TestRun_BuiltRemoteGenerator(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		fmt.Fprint(w, "selected-remote-value")
	}))
	defer server.Close()
	owner := cachetest.New(t, "", cache.New)
	network := new(source.Network)
	t.Cleanup(network.Close)
	tasks := task.NewBounded(2)
	inputs := source.NewHTTPInputs(owner, network, tasks)
	t.Cleanup(inputs.Close)
	trees := kustomize.NewTreeCache(owner, &inputs, tasks)

	const root = "/virtual/remote-generator"
	input := fstest.MapFS{
		"kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						ConfigMapGenerator: []types.ConfigMapArgs{
							{Name: "generated", FileSources: []string{"chosen=" + server.URL}},
						},
					},
				),
			),
		},
	}
	st := store.New()
	result, err := discovery.Run(
		t.Context(),
		discovery.Config{
			Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			Path:  root,
			Store: st,
			Cache: owner, Trees: trees,
			RemoteInputs: &inputs,
		},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	var id manifest.NamedResource
	for candidate, record := range result.Index.Records {
		if strings.HasPrefix(candidate.Name, "generated-") && record.Parent == result.Binding.Producer {
			id = candidate
		}
	}
	assert.FatalIf(
		t,
		id.Name == "" || st.GetObject(id) != nil,
		"%v",
		"prepared generator missing ownership or published early",
	)
	{
		_, raw := result.Index.Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "generated"})
		assert.FatalIf(t, raw, "%v", "raw generator declaration resurrected")
	}
	assert.Equal(t, requests.Load(), int32(1))
	record, _ := result.Index.Lookup(id)
	assert.FatalIf(
		t,
		!slices.Contains(record.Inputs, "kustomization.yaml") || len(result.Index.Readers) == 0,
		"remote generator lost declaration input or acquired render ownership: %+v",
		record,
	)
}

func TestRun_MarkerlessRemoteOwnership(t *testing.T) {
	t.Parallel()
	var probes, acquisitions atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probes.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	owner := cachetest.New(t, "", cache.New)
	network := new(source.Network)
	t.Cleanup(network.Close)
	tasks := task.NewBounded(2)
	inputs := source.NewHTTPInputs(owner, network, tasks)
	t.Cleanup(inputs.Close)
	trees := kustomize.NewTreeCache(owner, &inputs, tasks)

	trees.SetGitBaseFetcher(
		func(_ context.Context, request kustomize.GitBaseRequest, _ cache.RetryConfig) (*store.SourceArtifact, error) {
			acquisitions.Add(1)
			if request.URL != server.URL+"/org/repo" || request.Ref != "" || request.Timeout != 27*time.Second ||
				!request.Submodules {
				return nil, fmt.Errorf("remote request lost upstream defaults: %+v", request)
			}
			return &store.SourceArtifact{
				Key:      "remote-ownership",
				Content:  "remote-ownership-generation",
				Revision: "fixed",
				FS: fstest.MapFS{
					"base/kustomization.yaml": {Data: []byte(manifesttest.Resources("bundle.yaml"))},
					"base/bundle.yaml": manifesttest.ManifestFile(
						manifesttest.ConfigMap("apps", "admitted", map[string]string{"value": "remote"}),
					),
				},
			}, nil
		},
	)
	root := testutil.TempDir(t)
	testutil.WriteManifests(
		t,
		root,
		"flux/owner.yaml",
		manifesttest.KustomizationFrom("flux-system", "owner", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteFile(
		t,
		root,
		"flux/kustomization.yaml",
		manifesttest.Resources("owner.yaml", server.URL+"/org/repo/base"),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Namespace: "apps", Resources: []string{"release.yaml", "repository.yaml"}},
		),
	)
	remote := testutil.HelmRelease(
		"remote",
		"",
		"demo",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "remote"},
	)
	remote.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "apps/release.yaml", remote)
	testutil.WriteFile(
		t,
		root,
		"apps/repository.yaml",
		manifesttest.YAML(
			&sourcev1.HelmRepository{
				Name: "remote",
				Spec: sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts"},
			},
		),
	)
	testutil.WriteManifests(t, root, "unowned/sibling.yaml", manifesttest.ConfigMap("apps", "unowned", nil))
	st := store.New()
	result, err := discovery.Run(
		t.Context(),
		discovery.Config{
			Cache:        owner,
			Trees:        trees,
			Path:         root + "/flux",
			RepoRoot:     root,
			Store:        st,
			RemoteInputs: &inputs,
		},
	)
	assert.NoError(t, err)
	release := testutil.HelmReleaseID("apps", "remote")
	if _, indexed := result.Index.Lookup(release); !indexed || st.GetObject(release) != nil {
		t.Fatalf("owned remote declaration lost index-only state: indexed=%v object=%v", indexed, st.GetObject(release))
	}
	repository := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmRepository,
		Namespace: "apps",
		Name:      "remote",
	}
	if _, indexed := result.Index.Lookup(repository); !indexed || st.GetObject(repository) != nil {
		t.Fatalf("owned source lost index-only scope: indexed=%v object=%v", indexed, st.GetObject(repository))
	}
	alias := st.GetArtifact(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "flux-system",
			Name:      "flux-system",
		},
		store.ArtifactContent,
	)
	assert.FatalIf(
		t,
		alias == nil || alias.(*store.SourceArtifact).LocalPath != root,
		"%v",
		"remote graph lost bootstrap source classification",
	)
	assert.Diff(
		t,
		ownersForTest(result.Index, "apps/kustomization.yaml"),
		[]manifest.NamedResource{testutil.KustomizationID("flux-system", "owner")},
	)
	record, ok := result.Index.Lookup(
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "admitted"},
	)
	assert.FatalIf(t, !ok || record.Parent != result.Binding.Producer ||
		st.GetObject(
			manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "unowned"},
		) != nil, "%v", "markerless output or scoped sibling admission changed")
	if probes.Load() != 1 || acquisitions.Load() == 0 {
		t.Fatalf("markerless admission: HTTP=%d Git=%d", probes.Load(), acquisitions.Load())
	}
}
