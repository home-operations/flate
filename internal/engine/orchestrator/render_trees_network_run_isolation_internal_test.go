package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // StubDNS changes the process-wide resolver and proxy environment.
func TestRenderTrees_NetworkRunIsolation(t *testing.T) {
	for _, workers := range []int{2, 4} {
		t.Run(strconv.Itoa(workers), func(t *testing.T) {
			testRenderTreesNetworkRunIsolationCase(t, &workers)
		},
		)
	}
	t.Run(
		"remote-generators",
		func(t *testing.T) {
			testRenderTreesNetworkRunIsolationRemoteGenerators(t)
		},
	)
}

func TestRenderTrees_ErrorProjectionRetainsCleanup(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	writeSubstitutionCluster(t, root, "values", "value")
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("flux.yaml", "healthy.yaml", "values.yaml"),
	)
	testutil.WriteFile(t, root, "healthy.yaml", manifesttest.YAML(substitutionOwner("healthy", "healthy")))
	testutil.WriteFile(t, root, "healthy/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "healthy/cm.yaml", manifesttest.ConfigMap("", "partial", nil))
	testutil.WriteManifests(
		t,
		root,
		"values.yaml",
		manifesttest.ConfigMap("apps", "values", map[string]string{"VALUE": "stable"}),
	)
	assert.NoError(t, os.Remove(filepath.Join(root, "app", "cm.yaml")))
	invocation, err := RenderTrees(t.Context(),
		[]Tree{{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: root, RepoRoot: root}},
		Config{Concurrency: 2},
	)

	assert.FatalIf(t, invocation == nil, "missing retained invocation: %v", err)
	t.Cleanup(func() { _ = invocation.Close() })
	runs := invocation.Results
	assert.FatalIf(
		t,
		err == nil || len(runs) != 1 || runs[0].Orchestrator == nil || len(runs[0].Result.Manifests) == 0,
		"partial output lost: runs=%v error=%v",
		runs,
		err,
	)

	earlier, earlierErrors := Select(runs, err,
		[]manifest.NamedResource{testutil.KustomizationID("", "healthy")}, nil)
	assert.NoError(t, earlierErrors.Selected)
	assert.NoError(t, earlierErrors.Remaining)
	assert.Equal(t, len(earlier[0].Manifests) > 0, true)

	cleanupErr := errors.New("backing close failed")
	joined := errors.Join(err, cleanupErr)
	projectedResults0, projectionErrors0 := Select(
		runs,
		joined,
		[]manifest.NamedResource{testutil.KustomizationID("", "healthy")},
		nil,
	)
	_, selected, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	for _, projected := range []error{selected, remainder} {
		assert.FatalIf(
			t,
			!errors.Is(projected, cleanupErr) || strings.Count(projected.Error(), cleanupErr.Error()) != 1,
			"cleanup error must survive once: %v",
			projected,
		)

		{
			_, ok := errors.AsType[*selection.FailuresError](projected)
			assert.FatalIf(t, ok, "unrelated resource failure retained: %v", projected)
		}
	}
	catalog := invocation.results[0].Result.catalog
	id := earlier[0].Manifests[0].Parent.Named()
	assert.Equal(t, catalog.CatalogObject(id) != nil, true)
	file, fileErr := os.CreateTemp(t.TempDir(), "owned")
	assert.NoError(t, fileErr)
	assert.NoError(t, file.Close())
	cacheClose, networkClose := invocation.releaseCache, invocation.releaseNetwork
	cacheCloses, networkCloses := 0, 0
	invocation.releaseCache = func() error {
		cacheCloses++
		assert.Equal(t, catalog.CatalogObject(id) == nil, true)
		assert.Equal(t, invocation.stores == nil && invocation.results == nil, true)
		return errors.Join(cacheClose(), file.Close())
	}
	invocation.releaseNetwork = func() {
		networkCloses++
		assert.Equal(t, cacheCloses, 1)
		networkClose()
	}
	closeErr := invocation.Close()
	assert.Equal(t, errors.Is(closeErr, fs.ErrClosed), true)
	assert.Equal(t, invocation.Close(), closeErr)
	assert.Equal(t, cacheCloses, 1)
	assert.Equal(t, networkCloses, 1)
	assert.NoError(t, earlierErrors.Selected)
	assert.NoError(t, earlierErrors.Remaining)
	assert.Equal(t, len(earlier[0].Manifests) > 0, true)
}

func TestOrchestrator_RunJoinsRemoteWorkers(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{2, 4} {
		for _, backing := range []string{"memory", "disk"} {
			t.Run(fmt.Sprintf("%d/%s", workers, backing), func(t *testing.T) {
				t.Parallel()
				testOrchestratorRunJoinsRemoteWorkersCase(
					t,
					testOrchestratorRunJoinsRemoteWorkersCaseInputs{workers: &workers, backing: &backing},
				)
			},
			)
		}
	}
}

func TestRSRawSink_DeterministicCollisionWinner(t *testing.T) {
	t.Parallel()

	parent := testutil.KustomizationID("flux-system", "apps")
	ownerA := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      manifest.KindResourceSet,
		Namespace: "flux-system",
		Name:      "rs-a",
	}
	ownerB := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      manifest.KindResourceSet,
		Namespace: "flux-system",
		Name:      "rs-b",
	}
	mkDoc := func(owner string) map[string]any {
		declaration := manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: "example.com/v1",
				Kind:       "Widget",
				Name:       "shared",
				Namespace:  "default",
			},
		)
		declaration["spec"] = map[string]any{"owner": owner}
		return declaration
	}
	docA, docB := mkDoc("a-loses"), mkDoc("b-wins")
	other := mkDoc("other-group")
	other["apiVersion"] = "other.example/v1"
	version := mkDoc("version-loses")
	version["apiVersion"] = "example.com/v2"

	omitted := manifesttest.Document(manifesttest.ConfigMap("", "foo", map[string]string{"value": "a-omitted"}))
	explicit := manifest.DeepCopyMap(omitted)
	explicit["metadata"].(map[string]any)["namespace"] = "flux-system"
	explicit["data"].(map[string]any)["value"] = "a-explicit"
	winningCM := manifest.DeepCopyMap(explicit)
	winningCM["data"].(map[string]any)["value"] = "b-wins"
	namespace2 := manifesttest.Document(&corev1.Namespace{Name: "shared"})
	namespace2["spec"] = map[string]any{"owner": "a-loses"}
	namespaceA := namespace2
	namespaceB := manifest.DeepCopyMap(namespaceA)
	namespaceB["spec"].(map[string]any)["owner"] = "b-wins"
	incomplete := []map[string]any{
		manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.com/v1", Kind: "Widget"}),
		manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.com/v1", Name: "kindless"}),
		manifesttest.Document(&metav1.PartialObjectMetadata{Kind: "Widget", Name: "versionless"}),
	}
	kustomization2 := manifesttest.Document(&kustomizev1.Kustomization{Name: "invalid", Namespace: "flux-system"})
	kustomization2["spec"] = map[string]any{"path": []any{"invalid"}}
	malformed := kustomization2

	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%t", reverse), func(t *testing.T) {
			t.Parallel()
			testRSRawSinkDeterministicCollisionWinnerCase(
				t,
				&testRSRawSinkDeterministicCollisionWinnerCaseInputs{
					parent:     &parent,
					ownerA:     &ownerA,
					ownerB:     &ownerB,
					docA:       &docA,
					docB:       &docB,
					other:      &other,
					version:    &version,
					omitted:    &omitted,
					explicit:   &explicit,
					winningCM:  &winningCM,
					namespaceA: &namespaceA,
					namespaceB: &namespaceB,
					incomplete: &incomplete,
					malformed:  &malformed,
					reverse:    &reverse,
				},
			)
		},
		)
	}
}

func TestOrchestrator_SourceValuesReadersRenderEmitter(t *testing.T) {
	t.Parallel()
	for _, form := range []string{"inline", "chartRef"} {
		t.Run(form, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("ks.yaml"))
			testutil.WriteManifests(
				t,
				root,
				"flux/ks.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"demo",
					"./apps/demo",
					manifesttest.GitSource("", "flux-system"),
				),
			)
			resources := manifesttest.Resources("hr.yaml", "sibling.yaml")
			chartConsumer := testutil.HelmRelease(
				"demo",
				"apps",
				"charts/demo",
				manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "flux-system", Namespace: "flux-system"},
			)
			chartConsumer.Spec.Chart.Spec.ValuesFiles = []string{"./config/prod.yaml"}
			chartConsumer.Spec.Interval.Duration = 10 * time.Minute
			if form == "chartRef" {
				resources = manifesttest.Resources("hr.yaml", "sibling.yaml", "chart.yaml")
				chartConsumer.Spec.Chart = nil
				chartConsumer.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
					Kind:      sourcev1.HelmChartKind,
					Name:      "chart",
					Namespace: "flux-system",
				}
				testutil.WriteManifests(
					t,
					root,
					"apps/demo/chart.yaml",
					&sourcev1.HelmChart{
						Name:      "chart",
						Namespace: "flux-system",
						Spec: sourcev1.HelmChartSpec{
							Chart: "charts/demo",
							SourceRef: sourcev1.LocalHelmChartSourceReference{
								Kind: sourcev1.GitRepositoryKind,
								Name: "flux-system",
							},
							ValuesFiles: []string{"./config/prod.yaml"},
						},
					},
				)
			}
			testutil.WriteFile(t, root, "apps/demo/kustomization.yaml", resources)
			testutil.WriteManifests(t, root, "apps/demo/hr.yaml", chartConsumer)
			testutil.WriteManifests(
				t,
				root,
				"apps/demo/sibling.yaml",
				&helmv2.HelmRelease{
					Name:      "sibling",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind: sourcev1.OCIRepositoryKind,
							Name: "unavailable",
						},
					},
				},
			)
			testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
			testutil.WriteFile(
				t,
				root,
				"charts/demo/values.yaml",
				manifesttest.YAML(map[string]string{"greeting": "default"}),
			)
			testutil.WriteFile(
				t,
				root,
				"charts/demo/templates/cm.yaml",
				manifesttest.YAML(
					manifesttest.ConfigMap("apps", "rendered", map[string]string{"greeting": "{{ .Values.greeting }}"}),
				),
			)
			testutil.WriteFile(
				t,
				root,
				"config/prod.yaml",
				manifesttest.YAML(map[string]string{"greeting": "production"}),
			)
			o, err := newTestOrchestrator(t, Tree{
				Path: filepath.Join(root, "flux"), RepoRoot: root,
				ExternalChanges: detectChanges(t, []string{"config/prod.yaml"}, []string{"config/prod.yaml"}),
			}, Config{CacheDir: t.TempDir(), Concurrency: 2},
			)

			assert.FatalIf(t, err != nil, "%v", err)

			t.Cleanup(func() { o.stop() })
			assert.NoError(t, o.bootstrap(t.Context()))
			release := testutil.HelmReleaseID("apps", "demo")
			owner := testutil.KustomizationID("flux-system", "demo")
			assert.Equal(t, o.store.GetObject(release) == nil, true)
			assert.Equal(t, o.selection.Snapshot().Reconcile(owner), true)
			result, err := o.collectResult(t.Context(), o.run(t.Context()))
			t.Cleanup(result.Close)

			assert.FatalIf(t, err != nil, "%v", err)

			assert.Equal(t, len(result.Failed), 0)
			assert.Equal(t, len(result.Blocked), 0)
			assert.Equal(t, o.store.GetArtifact(owner, store.ArtifactContent) != nil, true)
			rendered, ok := o.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "rendered"},
			)

			assert.FatalIf(t, !ok, "%v", "selected release did not render")

			assert.Equal(t, rendered.Data["greeting"], "production")
			assert.Equal(t, o.selection.Snapshot().Reconcile(testutil.HelmReleaseID("apps", "sibling")), false)
			assert.Equal(
				t,
				o.store.GetArtifact(testutil.HelmReleaseID("apps", "sibling"), store.ArtifactContent) == nil,
				true,
			)
		})
	}
}

func testRenderTreesNetworkRunIsolationCase(t *testing.T, testCaseInput *int,
) {
	t.Helper()

	c := cachetest.New(t, "", sourcecache.New)
	root := t.TempDir()
	testutil.WriteManifests(t, root, "cm.yaml", manifesttest.ConfigMap("", "input", nil))
	tree := Tree{RepoRoot: root}
	cfg := treeConfig{Cache: c, Concurrency: (*testCaseInput), Tree: Tree{}}
	renderedTrees4, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				RepoRoot:        tree.RepoRoot,
				Path:            tree.Path,
				SelfURLs:        tree.SelfURLs,
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				ExternalChanges: cfg.ExternalChanges,
				Input:           cfg.BaseInput,
				BaseInput:       cfg.Input,
			},
			{
				RepoRoot:        tree.RepoRoot,
				Path:            tree.Path,
				SelfURLs:        tree.SelfURLs,
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				Input:           cfg.Input,
				BaseInput:       cfg.BaseInput,
				ExternalChanges: cfg.ExternalChanges,
			},
		},
		cfg.Config,
	)
	baseline, head := renderedTrees4[0], renderedTrees4[1]

	assert.FatalIf(t, err != nil, "%v", err)

	network := baseline.cfg.Network

	assert.FatalIf(
		t,
		network == nil || head.cfg.Network != network,
		"%v",
		"diff sides did not share one Network",
	)

	var hits atomic.Int32
	srv := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, _ *http.Request) { hits.Add(1); _, _ = io.WriteString(w, "new run") },
		),
	)
	t.Cleanup(srv.Close)
	var failing atomic.Bool
	failing.Store(true)
	testutil.StubDNS(t, func(context.Context, string) error {
		if failing.Load() {
			return os.ErrDeadlineExceeded
		}
		return nil
	})
	target := strings.Replace(srv.URL, "127.0.0.1", "example.com", 1)
	tr, err := network.HTTPTransport(source.HTTPTransportConfig{Insecure: true})
	assert.NoError(t, err)
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	_, err = (&http.Client{Transport: tr}).Do(req)
	terminal, ok := errors.AsType[*sourcecache.TerminalError](err)

	assert.FatalIf(t, !ok || !terminal.Attempted, "seed: %v", err)

	cause := terminal.Err
	failing.Store(false)
	for i, side := range []Rendered{baseline, head} {
		{
			_, localErr := side.inputs.Acquire(
				t.Context(),
				&source.HTTPRequest{URL: target, Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
			)
			assert.FatalIf(t, !errors.Is(
				localErr,
				fs.ErrClosed,
			), "returned side %d is not terminal: %v", i, localErr)
		}

		trees := source.NewHTTPInputs(c, side.cfg.Network, task.NewBounded(2))

		_, innerLocalErr := trees.Acquire(
			t.Context(),
			&source.HTTPRequest{
				URL:      fmt.Sprintf("%s/%d", target, i),
				Retry:    sourcecache.RetryConfig{Attempts: 3, MinWait: time.Hour},
				HeldSlot: nil,
			},
		)
		terminal, ok := errors.AsType[*sourcecache.TerminalError](innerLocalErr)

		assert.FatalIf(
			t,
			!ok || terminal.Attempted || !errors.Is(innerLocalErr, cause),
			"side %d: %v",
			i,
			innerLocalErr,
		)
	}
	if hits.Load() != 0 {
		t.Fatalf("suppressed requests=%d", hits.Load())
	}
	renderedTrees5, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{
				RepoRoot:        tree.RepoRoot,
				Path:            tree.Path,
				SelfURLs:        tree.SelfURLs,
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				Input:           cfg.BaseInput,
				BaseInput:       cfg.Input,
				ExternalChanges: cfg.ExternalChanges,
			},
			{
				RepoRoot:        tree.RepoRoot,
				Path:            tree.Path,
				SelfURLs:        tree.SelfURLs,
				ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				BaseInput:       cfg.BaseInput,
				ExternalChanges: cfg.ExternalChanges,
				Input:           cfg.Input,
			},
		},
		cfg.Config,
	)
	next, other := renderedTrees5[0], renderedTrees5[1]

	assert.FatalIf(t, err != nil, "%v", err)

	assert.FatalIf(
		t,
		next.cfg.Network == network || other.cfg.Network != next.cfg.Network,
		"%v",
		"Network leaked across invocations sharing Cache",
	)

	for _, side := range []Rendered{next, other} {
		{
			_, innerInnerLocalErr := side.inputs.Acquire(
				t.Context(),
				&source.HTTPRequest{URL: target, Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
			)
			assert.FatalIf(t, !errors.Is(
				innerInnerLocalErr,
				fs.ErrClosed,
			), "fresh returned side is not terminal: %v", innerInnerLocalErr)
		}
	}
	trees := source.NewHTTPInputs(c, next.cfg.Network, task.NewBounded(2))

	input, err := trees.Acquire(
		t.Context(),
		&source.HTTPRequest{URL: target + "/0", Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
	)
	var body []byte
	if err == nil {
		body, err = fs.ReadFile(input, "content")
	}
	if err != nil || string(body) != "new run" || hits.Load() != 1 {
		t.Fatalf("fresh run: %q %v hits=%d", body, err, hits.Load())
	}
}

func testRenderTreesNetworkRunIsolationRemoteGenerators(t *testing.T) {
	t.Helper()

	var requests, version atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		fmt.Fprintf(w, "VALUE=run-%d\n", version.Load())
	}))
	defer server.Close()
	root := t.TempDir()
	owner := manifesttest.Kustomization("apps", "owner", "./apps")
	owner.Spec.Interval.Duration = 5 * time.Minute
	testutil.WriteManifests(t, root, "flux.yaml", owner)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:          "apps",
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "remote", EnvSources: []string{server.URL}}},
				GeneratorOptions:   &types.GeneratorOptions{DisableNameSuffixHash: true},
			},
		),
	)
	cfg := treeConfig{Cache: cachetest.New(t, "", sourcecache.New), Concurrency: 2, Tree: Tree{}}
	for _, v := range []int32{1, 2} {
		version.Store(v)
		before := requests.Load()
		renderedTrees6, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					RepoRoot:        root,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					ExternalChanges: cfg.ExternalChanges,
					Input:           cfg.BaseInput,
					BaseInput:       cfg.Input,
				},
				{
					RepoRoot:        root,
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					ExternalChanges: cfg.ExternalChanges,
					Input:           cfg.Input,
					BaseInput:       cfg.BaseInput,
				},
			},
			cfg.Config,
		)
		baseline, head := renderedTrees6[0], renderedTrees6[1]
		assert.NoError(t, err)
		for _, side := range []Rendered{baseline, head} {
			obj, ok := side.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "remote"},
			)

			assert.FatalIf(t, !ok, "%v", "snapshot lost bootstrap generator data")

			assert.Diff(t, obj.Data, map[string]any{"VALUE": fmt.Sprintf("run-%d", v)})
		}

		{
			fetched := requests.Load() - before
			assert.FatalIf(
				t,
				fetched < 1 || fetched > 2,
				"new invocation made %d requests, want one shared request or two independent waves",
				fetched,
			)
		}

		assert.FatalIf(
			t,
			baseline.cfg.Network != head.cfg.Network || &baseline.inputs == &head.inputs,
			"%v",
			"snapshots must share transport and retain independent input owners",
		)
	}
}

type testOrchestratorRunJoinsRemoteWorkersCaseInputs struct {
	workers *int
	backing *string
}

func testOrchestratorRunJoinsRemoteWorkersCase(
	t *testing.T,
	testCaseInput testOrchestratorRunJoinsRemoteWorkersCaseInputs,
) {
	t.Helper()

	root := ""
	if (*testCaseInput.backing) == "disk" {
		root = t.TempDir()
	}
	o, err := newTestOrchestrator(
		t,
		Tree{Path: t.TempDir()},
		Config{CacheDir: root, Concurrency: (*testCaseInput.workers)},
	)
	assert.NoError(t, err)
	entered, completed := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(completed)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { o.stop() })
	callers := make(chan error, (*testCaseInput.workers))
	for range *testCaseInput.workers {
		go func() {
			_, innerInnerInnerLocalErr := o.inputs.Acquire(
				t.Context(),
				&source.HTTPRequest{URL: srv.URL, Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
			)
			callers <- innerInnerInnerLocalErr
		}()
	}
	<-entered
	result, err := o.render(t.Context(), t)
	assert.NoError(t, err)

	assert.FatalIf(t, result == nil, "%v", "cleanup discarded successful result")

	for range *testCaseInput.workers {
		{
			err := <-callers
			assert.FatalIf(
				t,
				!errors.Is(err, context.Canceled) && !errors.Is(err, fs.ErrClosed),
				"remote caller after Stop: %v",
				err,
			)
		}
	}
	<-completed

	{
		_, err := o.inputs.Acquire(
			t.Context(),
			&source.HTTPRequest{URL: srv.URL, Retry: sourcecache.RetryConfig{}, HeldSlot: nil},
		)
		assert.FatalIf(t, !errors.Is(
			err,
			fs.ErrClosed,
		), "run left TreeCache live: %v", err)
	}

	assert.NoError(t, o.cache.Close())
	if root != "" {
		res, err := sourcecache.Sweep(t.Context(), root, sourcecache.SweepOpts{})

		assert.FatalIf(t, err != nil || len(res.Errors) != 0, "run retained backing: %+v %v", res, err)
	}
}

type testRSRawSinkDeterministicCollisionWinnerCaseInputs struct {
	parent     *manifest.NamedResource
	ownerA     *manifest.NamedResource
	ownerB     *manifest.NamedResource
	docA       *map[string]any
	docB       *map[string]any
	other      *map[string]any
	version    *map[string]any
	omitted    *map[string]any
	explicit   *map[string]any
	winningCM  *map[string]any
	namespaceA *map[string]any
	namespaceB *map[string]any
	incomplete *[]map[string]any
	malformed  *map[string]any
	reverse    *bool
}

func testRSRawSinkDeterministicCollisionWinnerCase(
	t *testing.T,
	fixture *testRSRawSinkDeterministicCollisionWinnerCaseInputs,
) {
	t.Helper()
	testCaseInput := *fixture

	s := store.New()
	a := &manifest.ResourceSet{Name: testCaseInput.ownerA.Name, Namespace: testCaseInput.ownerA.Namespace}
	b := &manifest.ResourceSet{Name: testCaseInput.ownerB.Name, Namespace: testCaseInput.ownerB.Namespace}
	for _, object := range []manifest.BaseManifest{
		a,
		b,
		&manifest.Kustomization{Name: testCaseInput.parent.Name, Namespace: testCaseInput.parent.Namespace},
	} {
		s.AddObject(object)
	}
	o := &Orchestrator{
		store: s,
		index: &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				(*testCaseInput.ownerA): {Parent: (*testCaseInput.parent)},
				(*testCaseInput.ownerB): {Parent: (*testCaseInput.parent)},
			},
		},
	}
	ids := []manifest.NamedResource{(*testCaseInput.ownerA), (*testCaseInput.ownerB)}
	if *testCaseInput.reverse {
		slices.Reverse(ids)
	}
	testRSRawSinkDeterministicCollisionWinnerCaseSegment(t, &testCaseInput, &s, &ids)
	assert.Equal(t, s.GetObject(testutil.KustomizationID("flux-system", "invalid")), manifest.BaseManifest(nil))
	want := append(
		slices.Clone((*testCaseInput.incomplete)),
		(*testCaseInput.docB),
		(*testCaseInput.other),
		(*testCaseInput.winningCM),
		(*testCaseInput.namespaceB),
	)
	assert.Diff(
		t,
		outputByParent(o.collectManifests()),
		map[manifest.NamedResource][]map[string]any{(*testCaseInput.parent): want},
	)
}

func testRSRawSinkDeterministicCollisionWinnerCaseSegment(
	t *testing.T,
	testCaseInput *testRSRawSinkDeterministicCollisionWinnerCaseInputs,
	s **store.Store,
	ids *[]manifest.NamedResource,
) {
	t.Helper()
	for _, id := range *ids {
		input := []map[string]any{
			(*testCaseInput.docB),
			(*testCaseInput.other),
			(*testCaseInput.winningCM),
			(*testCaseInput.namespaceB),
		}
		if id == (*testCaseInput.ownerA) {
			input = append(
				[]map[string]any{
					(*testCaseInput.docA),
					(*testCaseInput.version),
					(*testCaseInput.omitted),
					(*testCaseInput.explicit),
					(*testCaseInput.namespaceA),
					(*testCaseInput.malformed),
				},
				(*testCaseInput.incomplete)...)
		}
		parent := &manifest.RawObject{
			APIVersion: id.Group + "/v1",
			Kind:       id.Kind,
			Name:       id.Name,
			Namespace:  id.Namespace,
		}
		parseChildrenResult := (&base.Execution{Controller: &base.Controller{}}).ParseChildren(
			parent,
			testutil.DocumentOccurrences(input),
			manifest.ParseDocOptions{},
		)
		children, authoritative, failures := parseChildrenResult.Children, parseChildrenResult.Visible, parseChildrenResult.Failures
		assert.Diff(t, testutil.DocumentMaps(authoritative), input)
		mixedChildren := 0
		childValues := children
		for i := range childValues {
			child := childValues[i]
			if child.Obj.Named().Namespace == "" && manifest.KindOf(child.Obj).Namespaced() {
				children[i].Obj = child.Obj.WithNamespace(id.Namespace)
			}
			if children[i].Obj.Named() == (manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "foo"}) {
				mixedChildren++
			}

			assert.FatalIf(
				t,
				child.Obj.Named().Name == "invalid",
				"%v",
				"malformed typed document admitted",
			)
		}
		if id == (*testCaseInput.ownerA) {
			assert.Equal(t, mixedChildren, 2)
		}
		(*s).RecordEmitted(
			id,
			&store.Emission{Children: children, Manifests: authoritative, Failures: failures, Complete: true},
			nil,
		)
		_, _, admitted := (*s).GetEmission(id)
		admitted.Finish()
		assertCollisionEmission(t, admitted.Children)
	}
}

func assertCollisionEmission(t *testing.T, children []store.Child) {
	t.Helper()
	mixedChildren := 0
	childValues2 := children
	for childIndex := range childValues2 {
		child := childValues2[childIndex]
		if child.Obj.Named().Kind == manifest.KindConfigMap {
			mixedChildren++
		}
		if child.Obj.Named().Kind == "Namespace" {
			assert.Equal(t, child.Obj.Named().Namespace, "")
		}
	}
	assert.Equal(t, mixedChildren, 1)
}
