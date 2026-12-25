package orchestrator

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRS_EmissionGrouping(t *testing.T) {
	t.Parallel()

	for _, reverse := range []bool{false, true} {
		t.Run(strconv.FormatBool(reverse), func(t *testing.T) {
			t.Parallel()
			testRSEmissionGroupingCase(t, &reverse)
		},
		)
	}
}

func TestOrchestrator_Render(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	testutil.WriteManifests(
		t,
		dir,
		"ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./apps",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("", "hello", map[string]string{"k": "v"}))

	renderedSingleton3, err := renderTreesForTest(context.Background(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{},
	)
	assert.FatalIf(t, len(renderedSingleton3) != 1, "missing render: %v", err)
	res := renderedSingleton3[0].Result
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, res == nil, "%v", "Render returned nil Result")
	ksID := testutil.KustomizationID("flux-system", "apps")
	mans, ok := outputByParent(res.Manifests)[ksID]
	assert.FatalIf(t, !ok,
		"Result.Manifests missing %s; keys=%v", ksID, keysOf(outputByParent(res.Manifests)))

	assert.ErrorIf(t, len(mans) == 0, "expected rendered docs for %s; got empty", ksID)
	assert.ErrorIf(t, len(res.Failed) != 0,
		"expected no failures; got %v", res.Failed)
	assert.ErrorIf(t, len(res.Orphans) != 0,
		"expected no orphans; got %v", res.Orphans)

	again, err := renderTreesForTest(t.Context(), t,
		[]Tree{{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: dir}},
		Config{Concurrency: 2},
	)
	assert.NoError(t, err)
	assert.FatalIf(t, len(again) != 1, "%v", "second invocation lost tree")
	assert.Diff(t, canonicalBatches(again[0].Result), canonicalBatches(res))
}

func TestOrchestrator_TypedNullErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ field, diagnostic string }{
		{"patches", "must specify one of patch and path"},
		{"components", "new root cannot be empty"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			t.Parallel()
			invalid := manifesttest.Document(manifesttest.Kustomization("flux-system", "apps", "./apps"))
			invalid["spec"].(map[string]any)[tc.field] = []any{nil}
			dir := testutil.WriteTree(t, map[string]string{
				"ks.yaml":                 manifesttest.YAML(invalid),
				"apps/kustomization.yaml": manifesttest.Resources("cm.yaml"),
				"apps/cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("", "demo", nil)),
			})
			renderedSingleton1, err := renderTreesForTest(t.Context(), t,
				[]Tree{{Path: dir, RepoRoot: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
				Config{CacheDir: t.TempDir(), Concurrency: 2},
			)
			assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
			res := renderedSingleton1[0].Result
			{
				_, ok := errors.AsType[*selection.FailuresError](err)
				assert.FatalIf(t, !ok, "render error = %v, want resource failure", err)
			}
			assert.FatalIf(t, !strings.Contains(err.Error(), tc.diagnostic), "missing upstream diagnostic: %v", err)
			assert.FatalIf(t, res == nil, "%v", "missing render result")
			id := testutil.KustomizationID("flux-system", "apps")
			{
				info, ok := res.Failed[id]
				assert.FatalIf(
					t,
					!ok || !strings.Contains(info.String(), tc.diagnostic),
					"Kustomization failure = %+v, present = %t",
					info,
					ok,
				)
			}
		})
	}
}

func TestOrchestrator_Render_RSExtensionAttributedToParentKS(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("ks.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"apps",
			"./apps",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	spec := fluxopv1.ResourceSetSpec{
		InputsFrom: []fluxopv1.InputProviderReference{
			{
				APIVersion: fluxopv1.GroupVersion.String(),
				Kind:       manifest.KindResourceSetInputProvider,
				Selector:   &metav1.LabelSelector{MatchLabels: map[string]string{"role": "db"}},
			},
		},
		ResourcesTemplate: manifesttest.YAML(manifesttest.ExternalSecret("flux-system", "acl", "acl")),
	}
	patch := []fluxpatch.JSON6902{
		{Op: "replace", Path: "/apiVersion", Value: manifesttest.JSON(fluxopv1.GroupVersion.String())},
		{Op: "replace", Path: "/kind", Value: manifesttest.JSON(manifest.KindResourceSet)},
		{Op: "remove", Path: "/data"},
		{Op: "add", Path: "/spec", Value: manifesttest.JSON(spec)},
	}
	testutil.WriteFile(t, dir, "apps/kustomization.yaml", manifesttest.YAML(types.Kustomization{
		Namespace:          "flux-system",
		Resources:          []string{"rsip.yaml"},
		GeneratorOptions:   &types.GeneratorOptions{DisableNameSuffixHash: true},
		ConfigMapGenerator: []types.ConfigMapArgs{{Name: "acl", LiteralSources: []string{"seed=value"}}},
		Patches: []types.Patch{
			{Target: &types.Selector{Kind: manifest.KindConfigMap, Name: "acl"}, Patch: manifesttest.YAML(patch)},
		},
	}))
	testutil.WriteManifests(
		t,
		dir,
		"apps/rsip.yaml",
		&fluxopv1.ResourceSetInputProvider{
			Name:      "rsip",
			Namespace: "flux-system",
			Labels:    map[string]string{"role": "db"},
			Spec: fluxopv1.ResourceSetInputProviderSpec{
				Type:          fluxopv1.InputProviderStatic,
				DefaultValues: fluxopv1.ResourceSetInput{"user": manifesttest.JSON("alice")},
			},
		},
	)

	o, err := newTestOrchestrator(t, Tree{Path: dir}, Config{Concurrency: 2})
	assert.FatalIf(t, err != nil, "New: %v", err)
	{
		localErr := o.bootstrap(t.Context())
		assert.FatalIf(t, localErr != nil, "%v", localErr)
	}
	rsID := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      manifest.KindResourceSet,
		Namespace: "flux-system",
		Name:      "acl",
	}
	{
		_, ok := o.index.Lookup(rsID)
		assert.FatalIf(t, ok, "%v", "fixture ResourceSet must only exist in render output")
	}
	res, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(res.Close)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	ksID := testutil.KustomizationID("flux-system", "apps")
	{
		owners := testutil.Owners(o.store.Productions(rsID, nil))
		assert.FatalIf(t, !slices.Contains(owners, ksID), "missing independent contributor: %v", owners)
	}
	mans := outputByParent(res.Manifests)[ksID]
	var found bool
	for _, doc := range mans {
		md, _ := doc["metadata"].(map[string]any)
		name, _ := md["name"].(string)
		kind, _ := doc["kind"].(string)
		if kind == "ExternalSecret" && name == "acl" {
			found = true
			break
		}
	}
	assert.ErrorIf(t, !found,

		"expected ExternalSecret/acl in outputByParent(res.Manifests)[%s] (the RS-rendered child); kinds in stream: %v",
		ksID,
		kindsOf(mans))
}

func kindsOf(docs []map[string]any) []string {
	out := make([]string, 0, len(docs))
	for _, d := range docs {
		k, _ := d["kind"].(string)
		out = append(out, k)
	}
	return out
}

func TestOrchestrator_AllowMissingSecretsPropagates(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	privateRegistryResult1 := privateRegistry(t)
	registryURL, registryConfig := privateRegistryResult1.url, privateRegistryResult1.credentials
	testutil.WriteManifests(
		t,
		dir,
		"oci.yaml",
		&sourcev1.OCIRepository{
			Name:      "private-app",
			Namespace: "default",
			Spec: sourcev1.OCIRepositorySpec{
				Interval:  &metav1.Duration{Duration: 5 * time.Minute},
				Insecure:  true,
				URL:       registryURL + "/private/app",
				SecretRef: &fluxmeta.LocalObjectReference{Name: "ghcr-creds"},
			},
		},
	)
	owner := manifesttest.KustomizationFrom(
		"default",
		"private-app",
		"./app",
		kustomizev1.CrossNamespaceSourceReference{
			Kind:      sourcev1.OCIRepositoryKind,
			Name:      "private-app",
			Namespace: "default",
		},
	)
	owner.Spec.Interval.Duration = 5 * time.Minute
	testutil.WriteManifests(t, dir, "ks.yaml", owner)

	renderedSingleton4, err := renderTreesForTest(context.Background(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{
			RegistryConfig:    registryConfig,
			AllowMissingKinds: []string{manifest.KindSecret, manifest.KindConfigMap},
		},
	)
	assert.FatalIf(t, len(renderedSingleton4) != 1, "missing render: %v", err)
	o := renderedSingleton4[0].Orchestrator
	res := renderedSingleton4[0].Result
	assert.FatalIf(t, err != nil, "Render: %v", err)

	ociID := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindOCIRepository,
		Namespace: "default",
		Name:      "private-app",
	}
	ksID := testutil.KustomizationID("default", "private-app")

	if _, failed := res.Failed[ociID]; failed {
		t.Errorf(
			"OCIRepository must not be in Failed when --allow-missing-kinds Secret is on; got %v",
			res.Failed[ociID],
		)
	}
	if _, failed := res.Failed[ksID]; failed {
		t.Errorf("dependent KS must propagate skip, not fail; got %v", res.Failed[ksID])
	}

	ociInfo, ok := o.store.GetStatus(ociID)
	assert.ErrorIf(
		t,
		!ok || ociInfo.Outcome() != store.OutcomeSkipped,
		"OCIRepository should be Ready+skipped; got %+v",
		ociInfo,
	)
	ksInfo, ok := o.store.GetStatus(ksID)
	assert.ErrorIf(
		t,
		!ok || ksInfo.Outcome() != store.OutcomeSkipped,
		"KS should be Ready+skipped; got %+v",
		ksInfo,
	)
}

func TestOrchestrator_AllowMissingSecretsHRSkipsBeforePull(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	privateRegistryResult2 := privateRegistry(t)
	registryURL, registryConfig := privateRegistryResult2.url, privateRegistryResult2.credentials
	testutil.WriteManifests(
		t,
		dir,
		"oci.yaml",
		&sourcev1.OCIRepository{
			Name:      "app-template",
			Namespace: "flux-system",
			Spec: sourcev1.OCIRepositorySpec{
				Interval:  &metav1.Duration{Duration: 5 * time.Minute},
				Insecure:  true,
				URL:       registryURL + "/private/chart",
				SecretRef: &fluxmeta.LocalObjectReference{Name: "ghcr-creds"},
			},
		},
	)
	testutil.WriteManifests(
		t,
		dir,
		"hr.yaml",
		&helmv2.HelmRelease{
			Name:      "demo",
			Namespace: "default",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: 5 * time.Minute},
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "app-template",
					Namespace: "flux-system",
				},
			},
		},
	)

	renderedSingleton5, err := renderTreesForTest(context.Background(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{
			RegistryConfig:    registryConfig,
			AllowMissingKinds: []string{manifest.KindSecret, manifest.KindConfigMap},
		},
	)
	assert.FatalIf(t, len(renderedSingleton5) != 1, "missing render: %v", err)
	o := renderedSingleton5[0].Orchestrator
	res := renderedSingleton5[0].Result
	assert.FatalIf(t, err != nil, "Render: %v", err)

	hrID := testutil.HelmReleaseID("default", "demo")
	if _, failed := res.Failed[hrID]; failed {
		t.Errorf("HR must propagate skip before helm.Template runs; got %v", res.Failed[hrID])
	}
	hrInfo, ok := o.store.GetStatus(hrID)
	assert.ErrorIf(
		t,
		!ok || hrInfo.Outcome() != store.OutcomeSkipped,
		"HR should be Ready+skipped (chart source skipped); got %+v. "+
			"If status is Failed with a registry-pull error, the pre-check is missing and "+
			"helm tried an anonymous pull — exactly the silent-downgrade the pre-check exists to prevent.",
		hrInfo,
	)
}

func keysOf[V any](m map[manifest.NamedResource]V) []manifest.NamedResource {
	out := make([]manifest.NamedResource, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

//nolint:tparallel // Priming must release the cache owner before the changed-only invocation reopens the same directory.
func TestOrchestrator_ChangedOnlyKeepsSubstituteFromProducer(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"kustomization.yaml",
		manifesttest.Resources("kubernetes/flux/cluster-apps.yaml", "kubernetes/flux/cluster-vars.yaml"),
	)

	ownerOwner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	ownerOwner.Spec.Interval.Duration = 10 * time.Minute
	ownerOwner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-settings")
	ownerOwner.Spec.Prune = true
	testutil.WriteManifests(t, dir, "kubernetes/flux/cluster-apps.yaml", ownerOwner)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/flux/cluster-vars.yaml",
		&kustomizev1.Kustomization{
			Name:      "cluster-vars",
			Namespace: "flux-system",
			Spec: kustomizev1.KustomizationSpec{
				Interval:  metav1.Duration{Duration: 10 * time.Minute},
				Path:      "./kubernetes/flux/vars",
				Prune:     true,
				SourceRef: manifesttest.GitSource("flux-system", "flux-system"),
			},
		},
	)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/flux/vars/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Namespace: "flux-system", Components: []string{"../../components/cluster-settings"}},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/components/cluster-settings/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"cluster-settings.yaml", "retained.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/components/cluster-settings/cluster-settings.yaml",
		manifesttest.ConfigMap("", "cluster-settings", map[string]string{"CLUSTER_DOMAIN": "example.test"}),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/components/cluster-settings/retained.yaml",
		manifesttest.ConfigMap("", "retained", map[string]string{"value": "kept"}),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/consumed.yaml",
		manifesttest.ConfigMap("flux-system", "consumed", map[string]string{"domain": "${CLUSTER_DOMAIN}"}),
	)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/kustomization.yaml",
		manifesttest.Resources("communication/ntfy/ks.yaml", "consumed.yaml"),
	)
	ntfy := manifesttest.KustomizationFrom(
		"communication",
		"ntfy",
		"./kubernetes/apps/communication/ntfy/app",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	ntfy.Spec.Interval.Duration = 10 * time.Minute
	ntfy.Spec.Prune = true
	testutil.WriteManifests(t, dir, "kubernetes/apps/communication/ntfy/ks.yaml", ntfy)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/communication/ntfy/app/kustomization.yaml",
		manifesttest.Resources("helmrelease.yaml"),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/communication/ntfy/app/helmrelease.yaml",
		&helmv2.HelmRelease{
			Name:      "ntfy",
			Namespace: "communication",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: 10 * time.Minute},
				Suspend:  true,
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "ntfy",
					Namespace: "flux-system",
				},
			},
		},
	)

	input := &countedProducerFS{FS: os.DirFS(dir)}
	artifact := &store.SourceArtifact{Provider: store.ProviderInput, FS: input, LocalPath: dir, Key: "fixture-pin"}
	cacheDir := t.TempDir()
	producerID := testutil.KustomizationID("flux-system", "cluster-vars")
	t.Run("prime", func(t *testing.T) {
		prime, err := newTestOrchestrator(
			t,
			Tree{Path: dir, RepoRoot: dir, Input: artifact},
			Config{CacheDir: cacheDir, Concurrency: 2, RecordWork: true},
		)
		assert.NoError(t, err)
		assert.NoError(t, prime.bootstrap(t.Context()))
		assert.NoError(t, prime.run(t.Context()))
		assert.Equal(
			t,
			workCounts(prime.freezeWork(), producerID, manifest.WorkKustomize),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
	})

	coldReads := input.reads.Swap(0)
	coldRetained := input.retained.Swap(0)

	o, err := newTestOrchestrator(t, Tree{
		Path: dir, RepoRoot: dir, Input: artifact,

		ExternalChanges: detectChanges(t, []string{
			"kubernetes/apps/communication/ntfy/app/helmrelease.yaml",
		}, []string{
			"kubernetes/apps/communication/ntfy/app/helmrelease.yaml",
		}),
	}, Config{
		CacheDir: cacheDir, Concurrency: 2, RecordWork: true,
	},
	)
	assert.FatalIf(t, err != nil, "New: %v", err)
	t.Cleanup(func() { o.stop() })
	{
		err := o.bootstrap(context.Background())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}

	f := o.selection
	assert.FatalIf(t, f == nil, "selection session is nil; ExternalChanges should activate changed-only mode")
	assert.FatalIf(t, !f.Snapshot().Reconcile(producerID),
		"producer %s must be in keep set; keep=%v", producerID, selectionNamesForTest(f, o.store, o.index))

	if err := o.run(context.Background()); err != nil {
		assert.FatalIf(
			t,
			strings.Contains(err.Error(), "ConfigMap/flux-system/cluster-settings: dependency not found"),
			"changed-only skipped unchanged substituteFrom producer: %v",
			err,
		)
		t.Fatalf("Run: %v", err)
	}

	{
		got := o.store.GetArtifact(producerID, store.ArtifactContent)
		assert.ErrorIf(
			t,
			got == nil,
			"producer %s artifact missing after Run; producer was kept but never reconciled",
			producerID,
		)
	}
	cmID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "cluster-settings"}
	{
		got := o.store.GetObject(cmID)
		assert.ErrorIf(
			t,
			got == nil,
			"rendered %s missing after Run; producer reconcile did not materialize the substituteFrom CM",
			cmID,
		)
	}
	consumedID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "consumed"}
	consumed, ok := o.store.GetObject(consumedID).(*manifest.ConfigMap)
	assert.FatalIf(
		t,
		!ok || consumed.Data["domain"] != "example.test",
		"producer data did not reach changed-only consumer: %#v",
		consumed,
	)
	retainedID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "retained"}
	assert.FatalIf(t, o.store.GetObject(retainedID) == nil, "%v", "persisted producer lost its retained child")
	warmReads := input.reads.Load()
	warmRetained := input.retained.Load()
	t.Logf("reads: before=%d,%d, after=%d,%d", coldReads, coldRetained, warmReads, warmRetained)
	want := manifest.WorkCounts{Attempts: 1, Completed: 1}
	if sourcecache.RenderPersistenceDisabledReason() == "" {
		want = manifest.WorkCounts{}
		assert.FatalIf(
			t,
			warmReads >= coldReads,
			"persisted producer rebuilt: cold reads=%d, warm reads=%d",
			coldReads,
			warmReads,
		)
	} else {
		// The consumer may promote its input before its owner publishes. The retained sibling never needs promotion.
		assert.Equal(t, coldRetained, int32(6))
		assert.Equal(t, warmRetained, int32(6))
		assert.Equal(t, coldReads == coldRetained || coldReads == coldRetained+1, true)
		assert.Equal(t, warmReads == warmRetained || warmReads == warmRetained+1, true)
	}
	assert.Equal(t, workCounts(o.freezeWork(), producerID, manifest.WorkKustomize), want)
}

type countedProducerFS struct {
	fs.FS

	reads    atomic.Int32
	retained atomic.Int32
}

func testRSEmissionGroupingCase(t *testing.T, testCaseInput *bool,
) {
	t.Helper()

	s := store.New()
	parent := testutil.KustomizationID("flux-system", "parent")
	s.AddObject(&manifest.Kustomization{Name: parent.Name, Namespace: parent.Namespace})
	a := &manifest.ResourceSet{Name: "a", Namespace: "apps"}
	b := &manifest.ResourceSet{Name: "b", Namespace: "apps"}
	s.AddObject(a)
	s.AddObject(b)
	index := &manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			a.Named(): {Parent: parent},
			b.Named(): {Parent: parent},
		},
	}
	o := &Orchestrator{store: s, index: index}
	doc := manifesttest.Document(manifesttest.ConfigMap("apps", "shared", map[string]string{"value": "equal"}))
	parseChildrenForTestResult3 := parseChildrenForTest(parent, []map[string]any{doc}, manifest.ParseDocOptions{})
	children, docs := parseChildrenForTestResult3.Children, parseChildrenForTestResult3.Documents
	ids := []manifest.NamedResource{a.Named(), b.Named()}
	if *testCaseInput {
		slices.Reverse(ids)
	}
	for _, id := range ids {
		s.RecordEmitted(
			id,
			&store.Emission{Children: children, Manifests: testutil.DocumentOccurrences(docs), Complete: true},
			nil,
		)
	}
	assert.Diff(
		t,
		outputByParent(o.collectManifests()),
		map[manifest.NamedResource][]map[string]any{parent: docs},
	)
	second := manifest.DeepCopyMap(doc)
	second["metadata"].(map[string]any)["name"] = "second"
	for _, ordered := range [][]map[string]any{{doc, second}, {second, doc}} {
		parseChildrenForTestResult4 := parseChildrenForTest(b.Named(), ordered, manifest.ParseDocOptions{})
		entries, authoritative := parseChildrenForTestResult4.Children, parseChildrenForTestResult4.Documents
		s.RecordEmitted(
			b.Named(),
			&store.Emission{
				Children:  entries,
				Manifests: testutil.DocumentOccurrences(authoritative),
				Complete:  true,
			},
			nil,
		)
		{
			got := outputByParent(o.collectManifests())[parent]
			assert.FatalIf(t, len(got) != 2 ||
				resourcesetinput.Key(
					got[0],
				) != resourcesetinput.Key(
					ordered[0],
				), "authoritative document order lost: %v", got)
		}
	}
	unequal := manifest.DeepCopyMap(doc)
	unequal["data"] = map[string]any{"value": "different"}
	parseChildrenForTestResult5 := parseChildrenForTest(parent, []map[string]any{unequal}, manifest.ParseDocOptions{})
	changed, changedDocs := parseChildrenForTestResult5.Children, parseChildrenForTestResult5.Documents
	for _, id := range ids {
		if id == a.Named() {
			s.RecordEmitted(
				id,
				&store.Emission{
					Children:  children,
					Manifests: testutil.DocumentOccurrences(docs),
					Complete:  true,
				},
				nil,
			)
		} else {
			s.RecordEmitted(
				id,
				&store.Emission{
					Children:  changed,
					Manifests: testutil.DocumentOccurrences(changedDocs),
					Complete:  true,
				},
				nil,
			)
		}
	}
	assert.Diff(
		t,
		outputByParent(o.collectManifests()),
		map[manifest.NamedResource][]map[string]any{parent: changedDocs},
	)
}
