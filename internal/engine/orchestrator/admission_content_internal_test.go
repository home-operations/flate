package orchestrator

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type namespaceFixture struct {
	tree     Tree
	artifact string
}

func namespaceChildrenFixture(tb testing.TB, peers int) namespaceFixture {
	tb.Helper()
	root, artifact := tb.TempDir(), tb.TempDir()
	selected := manifesttest.KustomizationFrom(
		"apps",
		"selected",
		"./payload",
		kustomizev1.CrossNamespaceSourceReference{
			Kind:      sourcev1.OCIRepositoryKind,
			Name:      "app",
			Namespace: "monitoring",
		},
	)
	selected.Spec.Interval.Duration = time.Minute
	excluded := manifesttest.Kustomization("monitoring", "excluded", "./peer")
	excluded.Spec.Interval.Duration = time.Minute
	excluded.Spec.TargetNamespace = "monitoring"
	testutil.WriteFile(
		tb,
		root,
		"flux/set.yaml",
		manifesttest.YAML(
			&fluxopv1.ResourceSet{
				Name:      "factory",
				Namespace: "apps",
				Spec: fluxopv1.ResourceSetSpec{
					ResourcesTemplate: manifesttest.Manifests(
						selected,
						excluded,
						&sourcev1.OCIRepository{
							Name:      "app",
							Namespace: "monitoring",
							Spec: sourcev1.OCIRepositorySpec{
								Interval:  &metav1.Duration{Duration: time.Minute},
								URL:       "oci://fixture.invalid/app",
								Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
							},
						},
						&sourcev1.OCIRepository{
							Name:      "excluded",
							Namespace: "monitoring",
							Spec: sourcev1.OCIRepositorySpec{
								Interval:  &metav1.Duration{Duration: time.Minute},
								URL:       "oci://fixture.invalid/excluded",
								Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
							},
						},
					),
				},
			},
		),
	)
	for i := range peers {
		owner := manifesttest.Kustomization("monitoring", fmt.Sprintf("peer-%d", i), "./peer")
		owner.Spec.TargetNamespace = "monitoring"
		testutil.WriteManifests(tb, root, fmt.Sprintf("flux/peer-%d.yaml", i), owner)
	}
	testutil.WriteFile(tb, root, "peer/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(tb, root, "peer/cm.yaml", manifesttest.ConfigMap("", "excluded", nil))
	testutil.WriteFile(tb, artifact, "payload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		tb,
		artifact,
		"payload/cm.yaml",
		manifesttest.ConfigMap("apps", "selected", map[string]string{"value": "expected"}),
	)
	return namespaceFixture{tree: Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}, artifact: artifact}
}

func TestRender_EmittedNamespaceChildren(t *testing.T) {
	t.Parallel()
	namespaceChildrenFixtureResult1 := namespaceChildrenFixture(t, 2)
	tree, artifact := namespaceChildrenFixtureResult1.tree, namespaceChildrenFixtureResult1.artifact
	roots := []manifest.NamedResource{
		testutil.KustomizationID("apps", ""),
		testutil.HelmReleaseID("apps", ""),
		{Group: manifest.FluxOperatorDomain, Kind: manifest.KindResourceSet, Namespace: "apps"},
	}
	selected, excluded := testutil.KustomizationID(
		"apps",
		"selected",
	), testutil.KustomizationID(
		"monitoring",
		"excluded",
	)
	var oracle []map[string]any
	for _, mode := range []string{"full", "namespace", "namespace_again"} {
		cfg := Config{Concurrency: 2}
		if mode != "full" {
			cfg.Selection = selection.Request{Roots: roots}
		}
		o, err := newTestOrchestrator(t, tree, cfg)
		assert.NoError(t, err)
		fetcher := &generatedOCIFetcher{root: artifact}
		o.src.Fetchers[manifest.KindOCIRepository] = fetcher
		var renders atomic.Int64
		unsub := o.store.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, payload any) {
			if _, ok := payload.(*store.Emission); ok && id == excluded {
				renders.Add(1)
			}
		}, false)
		result, err := o.render(t.Context(), t)
		unsub()
		assert.NoError(t, err)
		output := outputByParent(result.Manifests)[selected]
		membershipResult1 := o.selection.Snapshot()
		needed, selectedRoot, dirty := membershipResult1.Reconcile(
			selected,
		), membershipResult1.Output(
			selected,
		), membershipResult1.Changed(
			selected,
		)
		t.Logf("%s: selected membership needed=%t selected=%t dirty=%t", mode, needed, selectedRoot, dirty)
		t.Logf(
			"%s: fetches=%d excluded renders=%d selected documents=%d",
			mode,
			fetcher.calls.Load(),
			renders.Load(),
			len(output),
		)
		if mode == "full" {
			oracle = output
			continue
		}
		assert.Diff(t, output, oracle)
		assert.Equal(t, len(output), 1)
		assert.Equal(t, fetcher.calls.Load(), int64(1))
		assert.Equal(t, renders.Load(), int64(0))
		for _, id := range []manifest.NamedResource{excluded, testutil.KustomizationID("monitoring", "peer-0"), testutil.KustomizationID("monitoring", "peer-1")} {
			membershipResult2 := o.selection.Snapshot()
			needed, selected, dirty := membershipResult2.Reconcile(
				id,
			), membershipResult2.Output(
				id,
			), membershipResult2.Changed(
				id,
			)
			assert.Equal(t, needed || selected || dirty, false)
			_, dispatched := o.store.GetStatus(id)
			assert.Equal(t, dispatched, false)
		}
		parent := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "factory",
		}
		_, _, batch := o.store.GetEmission(parent)
		assert.Equal(t, len(batch.Children), 4)
		assert.Equal(t, len(batch.Manifests), 4)
		batch.Finish()
	}
}

func TestRender_UnindexedSourceMaterializer(t *testing.T) {
	t.Parallel()
	root, artifact := t.TempDir(), t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"flux/consumer.yaml",
		manifesttest.KustomizationFrom(
			"apps",
			"consumer",
			"./payload",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "app"},
		),
	)
	release := testutil.HelmRelease(
		"producer",
		"apps",
		"charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
	)
	release.Spec.Interval.Duration = 10 * time.Minute
	testutil.WriteManifests(t, root, "flux/producer.yaml", release)
	testutil.WriteFile(
		t,
		root,
		"flux/charts.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "charts", "https://fixture.invalid/repo"),
		),
	)
	unrelated := manifesttest.Kustomization("foreign", "unrelated", "./unrelated")
	unrelated.Spec.TargetNamespace = "foreign"
	testutil.WriteManifests(t, root, "flux/unrelated.yaml", unrelated)
	testutil.WriteFile(t, root, "unrelated/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "unrelated/cm.yaml", manifesttest.ConfigMap("", "unrelated", nil))
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
	testutil.WriteFile(
		t,
		root,
		"charts/demo/templates/source.yaml",
		manifesttest.YAML(
			&sourcev1.OCIRepository{
				Name:      "app",
				Namespace: "apps",
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://fixture.invalid/app",
					Interval:  &metav1.Duration{Duration: time.Hour},
					Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
				},
			},
		),
	)
	testutil.WriteFile(t, artifact, "payload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, artifact, "payload/cm.yaml", manifesttest.ConfigMap("", "artifact-output", nil))
	consumer := testutil.KustomizationID("apps", "consumer")
	producer := testutil.HelmReleaseID("apps", "producer")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "app",
	}
	var oracle []map[string]any
	for _, restricted := range []bool{false, true} {
		cfg := Config{Concurrency: 2}
		if restricted {
			cfg.Selection = selection.Request{Roots: []manifest.NamedResource{consumer}}
		}
		o, err := newTestOrchestrator(
			t,
			Tree{Path: filepath.Join(root, "flux"), RepoRoot: root, SelfURLs: []string{"https://fixture.invalid/repo"}},
			cfg,
		)
		assert.NoError(t, err)
		fetcher := &generatedOCIFetcher{root: artifact}
		o.src.Fetchers[manifest.KindOCIRepository] = fetcher
		assert.NoError(t, o.bootstrap(t.Context()))
		if restricted {
			_, indexed := o.index.Lookup(source)
			assert.Equal(t, indexed, false)
			assert.Equal(t, o.store.GetObject(source) == nil, true)
			membershipResult3 := o.selection.Snapshot()
			needed, selected, dirty := membershipResult3.Reconcile(
				producer,
			), membershipResult3.Output(
				producer,
			), membershipResult3.Changed(
				producer,
			)
			assert.Equal(t, needed, true)
			assert.Equal(t, selected, false)
			assert.Equal(t, dirty, false)
		}
		result, err := o.render(t.Context(), t)
		assert.NoError(t, err)
		assert.Equal(t, fetcher.fetched.Load(), true)
		info, _ := o.store.GetStatus(consumer)
		assert.Equal(t, info.Outcome(), store.OutcomePassed)
		output := outputByParent(result.Manifests)[consumer]
		if !restricted {
			oracle = output
		} else {
			assert.Diff(t, output, oracle)
			_, dispatched := o.store.GetStatus(testutil.KustomizationID("foreign", "unrelated"))
			assert.Equal(t, dispatched, false)
		}
	}
}

func TestRender_OpaqueSelectionDemand(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"flux/set.yaml",
		&fluxopv1.ResourceSet{
			Name:      "factory",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("child")}},
				ResourcesTemplate: manifesttest.Manifests(
					testutil.HelmRelease("<< inputs.name >>", "apps", "charts/demo", manifest.BootstrapSourceID),
				),
			},
		},
	)
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
	testutil.WriteManifests(
		t,
		root,
		"charts/demo/templates/cm.yaml",
		manifesttest.ConfigMap("", "generated", map[string]string{"value": "expected"}),
	)
	child := testutil.HelmReleaseID("apps", "child")
	var oracle []map[string]any
	testutil.WriteManifests(
		t,
		root,
		"flux/indexed.yaml",
		testutil.HelmRelease("indexed", "apps", "charts/demo", manifest.BootstrapSourceID),
	)
	for _, name := range []string{"full", "all_releases", "named_release"} {
		cfg := Config{Concurrency: 2}
		if name != "full" {
			selected := child
			if name == "all_releases" {
				selected.Name = ""
			}
			cfg.Selection = selection.Request{Roots: []manifest.NamedResource{selected}}
		}
		o, err := newTestOrchestrator(t, Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}, cfg)
		assert.NoError(t, err)
		var dispatches atomic.Int64
		unsub := o.store.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, payload any) {
			if _, ok := payload.(*store.Emission); id == child && ok {
				dispatches.Add(1)
			}
		}, false)
		result, err := o.render(t.Context(), t)
		unsub()
		assert.NoError(t, err)
		documents := outputByParent(result.Manifests)[child]
		membershipResult4 := o.selection.Snapshot()
		needed, selected, dirty := membershipResult4.Reconcile(
			child,
		), membershipResult4.Output(
			child,
		), membershipResult4.Changed(
			child,
		)
		t.Logf("%s: child membership needed=%t selected=%t dirty=%t", name, needed, selected, dirty)
		t.Logf("%s: child dispatches=%d documents=%d", name, dispatches.Load(), len(documents))
		assert.Equal(t, dispatches.Load() > 0, true)
		if name == "full" {
			assert.FatalIf(t, len(documents) != 1, "full oracle output=%v", documents)
			oracle = documents
		} else {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				testRenderOpaqueSelectionDemandCase2(
					t,
					testRenderOpaqueSelectionDemandCase2Inputs{oracle: &oracle, documents: &documents},
				)
			},
			)
		}
	}
}

type testRenderOpaqueSelectionDemandCaseInputs struct {
	oracle    *[]map[string]any
	documents *[]map[string]any
}

func testRenderOpaqueSelectionDemandCase(t *testing.T, testCaseInput testRenderOpaqueSelectionDemandCaseInputs) {
	t.Helper()

	assert.Diff(t, (*testCaseInput.documents), (*testCaseInput.oracle))
}

type testRenderOpaqueSelectionDemandCase2Inputs struct {
	oracle    *[]map[string]any
	documents *[]map[string]any
}

func testRenderOpaqueSelectionDemandCase2(t *testing.T, testCaseInput testRenderOpaqueSelectionDemandCase2Inputs) {
	t.Helper()
	testRenderOpaqueSelectionDemandCase(
		t,
		testRenderOpaqueSelectionDemandCaseInputs(testCaseInput),
	)
}
