package orchestrator

import (
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// Prediction must precede the leaf's first render so children receive the
// overlay's target namespace even without a structural parent.
func TestOrchestrator_TransformerTargetNamespace(t *testing.T) {
	t.Parallel()
	assert.Diff(t, hrIDs(&Orchestrator{store: store.New()}), []string(nil))
	dir := t.TempDir()

	testutil.WriteFile(t, dir, "transformers/kustomization.yaml", manifesttest.Resources("./transformer.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"transformers/transformer.yaml",
		manifesttest.Builtin(
			"apply-ns",
			&builtins.NamespaceTransformerPlugin{
				FieldSpecs: []types.FieldSpec{
					{Path: "metadata/name", Kind: "Namespace", CreateIfNotPresent: true},
					{
						Path:               "spec/targetNamespace",
						Group:              "kustomize.toolkit.fluxcd.io",
						Kind:               kustomizev1.KustomizationKind,
						CreateIfNotPresent: true,
					},
				},
				Namespace: ".invalid",
			},
		),
	)

	testutil.WriteFile(
		t,
		dir,
		"apps/myapp/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources:    []string{"./namespace.yaml", "./myapp/ks.yaml"},
				Transformers: []string{"./transformers"},
			},
		),
	)
	testutil.WriteManifests(t, dir, "apps/myapp/namespace.yaml", &corev1.Namespace{Name: ".invalid"})
	testutil.WriteFile(
		t,
		dir,
		"apps/myapp/transformers/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "myns", Resources: []string{"../../../transformers"}}),
	)

	// Namespace prediction MUST qualify a leaf with no structural parent before its first render.
	testutil.WriteManifests(
		t,
		dir,
		"apps/myapp/myapp/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"myapp",
			"./apps/myapp/myapp/app",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "apps/myapp/myapp/app/kustomization.yaml", manifesttest.Resources("./helmrelease.yaml"))
	myapp := testutil.HelmRelease("myapp", "", "./charts/myapp", manifest.BootstrapSourceID)
	myapp.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "apps/myapp/myapp/app/helmrelease.yaml", myapp)
	testutil.WriteFile(t, dir, "charts/myapp/Chart.yaml", manifesttest.ChartMetadata("myapp", "1.0.0"))
	testutil.WriteManifests(t, dir, "charts/myapp/templates/cm.yaml", manifesttest.ConfigMap("", "chart-output", nil))

	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 4, RecordWork: true},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	res := renderedSingleton1[0].Result
	assert.FatalIf(t, err != nil, "Render: %v", err)

	canonical := testutil.KustomizationID("myns", "myapp")
	assert.ErrorIf(t, o.store.GetObject(canonical) == nil, "%v", "transformer-projected Kustomization is missing")
	stale := canonical
	stale.Namespace = "flux-system"
	assert.ErrorIf(
		t,
		o.store.GetObject(stale) != nil,
		"%v",
		"authored Kustomization identity survived the namespace transformer",
	)

	namespaced := testutil.HelmReleaseID("myns", "myapp")
	assert.Diff(t, hrIDs(o), []string{namespaced.String()})
	assert.ErrorIf(t, o.store.GetObject(namespaced) == nil,
		"expected HelmRelease at myns/myapp; HR objects in store: %v",
		hrIDs(o))

	// The empty-namespace phantom must never reach the store.
	phantom := testutil.HelmReleaseID("", "myapp")
	assert.Equal(t, workCounts(res.Work, phantom, manifest.WorkHelm), manifest.WorkCounts{})
	assert.Equal(t, workCounts(res.Work, namespaced, manifest.WorkHelm), manifest.WorkCounts{Attempts: 1, Completed: 1})
	{
		obj := o.store.GetObject(phantom)
		assert.ErrorIf(t, obj != nil, "empty-namespace HelmRelease phantom present in store: %v", phantom)
	}

	for id := range res.Failed {
		assert.ErrorIf(t, id.Kind == manifest.KindHelmRelease,
			"unexpected HelmRelease failure: %s = %v", id, res.Failed[id])
	}

	testutil.WriteFile(
		t,
		dir,
		"apps/shared/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace: "other",
				Resources: []string{"../myapp/myapp/ks.yaml"},
				Patches: []types.Patch{
					{
						Target: &types.Selector{Kind: kustomizev1.KustomizationKind},
						Patch:  manifesttest.JSONPatch("add", "/spec/targetNamespace", "other"),
					},
				},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"cluster/ks.yaml",
		manifesttest.Kustomization("flux-system", "cluster-a", "./apps/myapp"),
		manifesttest.Kustomization("flux-system", "cluster-b", "./apps/shared"),
	)
	path := dir + "/cluster"
	renderedSingleton2, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: path, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 4},
	)
	assert.FatalIf(t, len(renderedSingleton2) != 1, "missing render: %v", err)
	o = renderedSingleton2[0].Orchestrator
	res = renderedSingleton2[0].Result
	assert.FatalIf(t, err != nil, "%v", err)
	assert.FatalIf(t, len(res.Failed) != 0,
		"shared-context failures: %v", res.Failed)

	assert.Diff(t, hrIDs(o), []string{
		testutil.HelmReleaseID("myns", "myapp").String(),
		testutil.HelmReleaseID("other", "myapp").String(),
	})
	for _, ns := range []string{"myns", "other"} {
		for _, info := range reconcilableKinds {
			kind := info.Kind
			id := manifest.NamedResource{Group: info.Group, Kind: kind, Namespace: ns, Name: "myapp"}
			assert.ErrorIf(t, o.store.GetObject(id) == nil, "shared-context render omitted %s", id)
		}
	}

	t.Run("changed_only_second_source", func(t *testing.T) {
		t.Parallel()
		testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource2(
			t,
			testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource2Inputs{dir: &dir, path: &path},
		)
	},
	)
}

func hrIDs(o *Orchestrator) []string {
	objects := o.store.ListObjects(manifest.HelmReleaseDomain, manifest.KindHelmRelease)
	if len(objects) == 0 {
		return nil
	}
	out := make([]string, len(objects))
	for i, obj := range objects {
		out[i] = obj.Named().String()
	}
	return out
}

type testOrchestratorTransformerTargetNamespaceChangedOnlySecondSourceInputs struct {
	dir  *string
	path *string
}

func testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource(
	t *testing.T,
	testCaseInput testOrchestratorTransformerTargetNamespaceChangedOnlySecondSourceInputs,
) {
	t.Helper()

	testutil.WriteManifests(
		t,
		(*testCaseInput.dir),
		"apps/myapp/myapp/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"myapp",
			"./apps/myapp/myapp/app",
			manifesttest.GitSource("", "flux-system"),
		),
	)
	for _, ns := range []string{"myns", "other"} {
		testutil.WriteFile(
			t,
			(*testCaseInput.dir),
			"cluster/source-"+ns+".yaml",
			manifesttest.YAML(manifesttest.GitRepository(ns, "flux-system", "https://fixture.invalid/cluster")),
		)
	}
	const dirty = "cluster/source-other.yaml"
	o, err := newTestOrchestrator(t, Tree{
		Path: (*testCaseInput.path), RepoRoot: (*testCaseInput.dir),
		SelfURLs:        []string{"https://fixture.invalid/cluster"},
		ExternalChanges: detectChanges(t, []string{dirty}, []string{dirty}),
	}, Config{Concurrency: 4},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	{
		localErr := o.bootstrap(t.Context())
		assert.FatalIf(t, localErr != nil, "Bootstrap: %v", localErr)
	}
	for _, ns := range []string{"myns", "other"} {
		source := manifest.NamedResource{
			Group:     sourcev1.GroupVersion.Group,
			Kind:      manifest.KindGitRepository,
			Namespace: ns,
			Name:      "flux-system",
		}
		record, ok := o.index.Lookup(source)
		assert.FatalIf(
			t,
			!ok || record.File != "cluster/source-"+ns+".yaml",
			"source fixture %s: indexed=%t record=%+v",
			source,
			ok,
			record,
		)
		ownership := o.index.OwnersOfFile(record.File)
		owners, ancestors := ownership.Owners, ownership.Ancestors
		t.Logf("source %s: File=%s owners=%v ancestors=%v", source, record.File, owners, ancestors)
		assert.FatalIf(
			t,
			len(owners) != 0 || len(ancestors) != 0,
			"source fixture %s has unrelated ownership selection",
			source,
		)
		id := testutil.KustomizationID(ns, "myapp")
		record, ok = o.index.Lookup(id)
		t.Logf(
			"consumer %s: indexed=%t File=%s Authored=%s Refs=%v",
			id,
			ok,
			record.File,
			record.Authored,
			record.Refs,
		)
		authored := testutil.KustomizationID("flux-system", "myapp")
		assert.ErrorIf(t, !ok || record.File != "apps/myapp/myapp/ks.yaml" || record.Authored != authored ||
			!slices.Equal(
				record.Refs,
				[]manifest.NamedResource{source},
			), "projected consumer %s: indexed=%t record=%+v", id, ok, record)
	}
	other := testutil.KustomizationID("other", "myapp")

	res, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(res.Close)
	assert.FatalIf(t, err != nil || len(res.Failed) != 0,
		"changed-only Render: %v; failures=%v", err, res.Failed)

	t.Logf(
		"dirty=%s ShouldReconcile(%s)=%t keep=%v",
		dirty,
		other,
		o.selection.Snapshot().Reconcile(other),
		selectionNamesForTest(o.selection, o.store, o.index),
	)
	assert.ErrorIf(
		t,
		o.selection == nil || !o.selection.Snapshot().Reconcile(other),
		"second-source change did not select %s",
		other,
	)

	docs := outputByParent(res.Manifests)[other]
	assert.FatalIf(
		t,
		len(docs) != 1 || manifest.DocKind(docs[0]) != manifest.KindHelmRelease,
		"rendered children of %s = %v, want one HelmRelease",
		other,
		docs,
	)
	{
		metadata := manifest.DocMetadata(docs[0])
		name := metadata.Name
		assert.ErrorIf(t, name != "myapp", "rendered child name = %q, want myapp", name)
	}
}

type testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource2Inputs struct {
	dir  *string
	path *string
}

func testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource2(
	t *testing.T,
	testCaseInput testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource2Inputs,
) {
	t.Helper()
	testOrchestratorTransformerTargetNamespaceChangedOnlySecondSource(
		t,
		testOrchestratorTransformerTargetNamespaceChangedOnlySecondSourceInputs(testCaseInput),
	)
}
