package orchestrator

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/kustomize"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBootstrap_RemoteGeneratorSharedAcquisition(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		fmt.Fprint(w, "VALUE=stable\n")
	}))
	defer server.Close()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("flux.yaml"))
	owner := manifesttest.Kustomization("apps", "owner", "./apps")
	owner.Spec.Interval.Duration = 5 * time.Minute
	testutil.WriteManifests(t, root, "flux.yaml", owner)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace: "apps",
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "env", EnvSources: []string{server.URL}},
					{Name: "file", FileSources: []string{"payload=" + server.URL}},
				},
				SecretGenerator:  []types.SecretArgs{{Name: "secret", EnvSources: []string{server.URL}}},
				GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
			},
		),
	)
	o, err := newTestOrchestrator(
		t,
		Tree{Path: root, RepoRoot: root},
		Config{CacheDir: t.TempDir(), Concurrency: 2, SourceRetry: sourcecache.RetryConfig{Attempts: 2}},
	)
	assert.NoError(t, err)
	defer func() { o.stop() }()
	assert.NoError(t, o.bootstrap(t.Context()))
	reconcileEntryForTest(t, o)
	for name, want := range map[string]map[string]any{
		"env": {"VALUE": "stable"}, "file": {"payload": "VALUE=stable\n"},
	} {
		obj, ok := values.NewStoreProvider(o.store, manifest.NamedResource{}).Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: name}).Data.(*manifest.ConfigMap)
		assert.FatalIf(t, !ok, "bootstrap ConfigMap %s missing", name)
		assert.Diff(t, obj.Data, want)
	}
	secret, ok := values.NewStoreProvider(o.store, manifest.NamedResource{}).Lookup(manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "secret"}).Data.(*manifest.Secret)
	assert.FatalIf(t, !ok, "%v", "bootstrap Secret missing")
	assert.Diff(t, secret.Data, map[string]any{"VALUE": base64.StdEncoding.EncodeToString([]byte("stable"))})
	ks, ok := o.store.Get[*manifest.Kustomization](testutil.KustomizationID("apps", "owner"))
	assert.FatalIf(t, !ok, "%v", "bootstrap owner missing")
	req := kustomize.RenderRequest{
		Source:  o.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact),
		SubPath: "apps",
		Spec:    ks,
	}
	first, _, err := testutil.RenderMaps(kustomize.Render(t.Context(), o.ksc.Trees, req, o.cfg.SourceRetry))
	assert.NoError(t, err)
	second, _, err := testutil.RenderMaps(kustomize.Render(t.Context(), o.ksc.Trees, req, o.cfg.SourceRetry))
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(first) == 0 || !reflect.DeepEqual(first, second),
		"rendered documents differ: first=%v second=%v",
		first,
		second,
	)
	assert.Equal(t, requests.Load(), int32(1))
	assert.FatalIf(
		t,
		len(o.store.ListObjects("", manifest.KindConfigMap))+len(o.store.ListObjects("", manifest.KindSecret)) != 0,
		"%v",
		"bootstrap generator lookup entered canonical inventory",
	)
}
