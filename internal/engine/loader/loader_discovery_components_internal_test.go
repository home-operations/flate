package loader

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// TestLoader_OrphanNestedSubtreeSkipped pins the buroa/k8s-gitops
// case: a commented-out wrapper KS in `default/kustomization.yaml`
// (resources: [./valheim/ks.yaml, # ./atuin/ks.yaml]) should leave
// BOTH the wrapper AND the deep HelmRelease under
// `default/atuin/app/helmrelease.yaml` invisible. The wrapper lives
// in a directory (`atuin/`) that has no kustomization.yaml of its
// own; the HR lives in `atuin/app/` which DOES have one but is only
// reachable via the orphan wrapper's spec.path. PR #346 fixed only
// the same-dir orphan case; this test reproduces the deeper shape.
func TestLoader_OrphanNestedSubtreeSkipped(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"default/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"./valheim/ks.yaml"},
			},
		)+"# - ./atuin/ks.yaml   \n",
	)
	for _, app := range []string{"valheim", "atuin"} {
		testutil.WriteManifests(
			t,
			dir,
			"default/"+app+"/ks.yaml",
			manifesttest.KustomizationFrom(
				"",
				app,
				"./default/"+app+"/app",
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		)
		testutil.WriteFile(
			t,
			dir,
			"default/"+app+"/app/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.KustomizationVersion,
					Kind:       types.KustomizationKind,
					Resources:  []string{"./helmrelease.yaml"},
				},
			),
		)
		release := testutil.HelmRelease(
			app,
			"",
			"app-template",
			manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "bjw-s", Namespace: "flux-system"},
		)
		release.Spec.Interval.Duration = 0
		release.Spec.Chart.Spec.Version = "5.0.0"
		testutil.WriteManifests(t, dir, "default/"+app+"/app/helmrelease.yaml", release)
	}
	s := store.New()
	// Entry the loader at `default/` so its kustomization.yaml is the
	// graph root. The orphan-tree skip only applies under graph-walk;
	// see Loader.Load doc-comment.
	l := loaderFixture(s, nil)
	{
		_, err := loadForTest(context.Background(), t, l, filepath.Join(dir, "default"))
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	// Valheim (claimed) MUST be present.
	{
		_, ok := l.Index.Lookup(testutil.KustomizationID("", "valheim"))
		assert.ErrorIf(t, !ok, "%s", "claimed Kustomization 'valheim' missing")
	}
	// Atuin (commented out) MUST be absent.
	assert.ErrorIf(
		t,
		s.GetObject(testutil.KustomizationID("", "atuin")) != nil,
		"%s",
		"orphan Kustomization 'atuin' should be skipped (#346 deep-orphan)",
	)
	// Atuin's deep HR MUST also be absent — its only kustomize-graph
	// connection is via the orphan wrapper.
	assert.ErrorIf(
		t,
		s.GetObject(testutil.HelmReleaseID("", "atuin")) != nil,
		"%s",
		"HelmRelease only reachable via orphan wrapper should be skipped",
	)
	// Valheim's HR should NOT load via the initial graph walk either
	// — it lives in `default/valheim/app/` which is only reachable
	// via the wrapper's spec.path, NOT via `default/kustomization.yaml`'s
	// resource graph. The orchestrator's discovery later calls
	// loadAt(valheim/app/) which becomes a fresh entry-point.
	// (This test stops before that step, so the HR is absent here —
	// which is the correct flux-local behavior.)
	assert.ErrorIf(
		t,
		s.GetObject(testutil.HelmReleaseID("", "valheim")) != nil,
		"%s",
		"HelmRelease in unreachable subtree leaked into initial walk",
	)
}

// TestLoader_OrphanYAMLSkipped pins the issue-#342 fix: a YAML
// file in a directory governed by a kustomization.yaml is loaded
// only when it appears in `resources:`. The unreferenced file (a
// "toggle stub" — common pattern where maintainers comment out
// resources entries to disable a wrapper without deleting the file)
// must NOT reach the store. Before the fix, the orphan was
// discovered and reconciled against the wrong overlay state,
// producing spurious "dependency not found" failures for any chart
// source the parent's namespace transform was supposed to inject.
func TestLoader_OrphanYAMLSkipped(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"apps/games/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "games",
				Resources:  []string{"./valheim.yaml"},
			},
		)+"# - ./vrising.yaml   \n",
	)
	owner := manifesttest.KustomizationFrom(
		"",
		"valheim",
		"./apps/base/games/valheim",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "apps/games/valheim.yaml", owner)
	vrisingOwner := manifesttest.KustomizationFrom(
		"",
		"vrising",
		"./apps/base/games/vrising",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	vrisingOwner.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "apps/games/vrising.yaml", vrisingOwner)
	s := store.New()
	s.AddObject(&manifest.Kustomization{Name: "games", Path: "./apps/games"})
	l := New(s)
	l.SourceRoot = dir
	{
		_, err := loadForTest(t.Context(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	// valheim is referenced — must load. Kustomization namespace
	// is left empty by the parser (the YAML has no
	// metadata.namespace); the parent kustomization.yaml's
	// `namespace:` overlay would fill it at render time.
	{
		_, ok := l.Index.Lookup(testutil.KustomizationID("games", "valheim"))
		assert.ErrorIf(t, !ok, "%s", "referenced Kustomization 'valheim' missing from store")
	}
	// vrising is NOT referenced — must be skipped as orphan.
	assert.ErrorIf(
		t,
		s.GetObject(testutil.KustomizationID("", "vrising")) != nil,
		"%s",
		"orphan Kustomization 'vrising' should not be loaded (issue #342)",
	)
}

// Component data must retain producer evidence for substituteFrom dependencies
// without admitting templated Flux resources outside their parent's render.
func TestLoader_DiscoveryRecordsComponentDataResources(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"components/settings/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"./cluster-settings.yaml", "./cluster-secret.yaml", "./templated-ks.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"components/settings/cluster-settings.yaml",
		manifesttest.ConfigMap("flux-system", "cluster-settings", map[string]string{"FOO": "bar"}),
	)
	testutil.WriteManifests(
		t,
		dir,
		"components/settings/cluster-secret.yaml",
		&corev1.Secret{
			Name:       "cluster-secret",
			Namespace:  "flux-system",
			StringData: map[string]string{"TOKEN": "fixture"},
		},
	)
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"consumer",
		"./app",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: "ConfigMap", Name: "cluster-settings"},
			{Kind: "Secret", Name: "cluster-secret"},
		},
	}
	testutil.WriteManifests(t, dir, "consumer.yaml", owner)
	ownerOwner := manifesttest.KustomizationFrom(
		"ns",
		"${APP}-leak",
		"./irrelevant",
		manifesttest.GitSource("", "flux-system"),
	)
	ownerOwner.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "components/settings/templated-ks.yaml", ownerOwner)
	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}

	cmID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "cluster-settings"}
	{
		_, ok := l.Index.Lookup(cmID)
		assert.ErrorIf(t, !ok, "Component-housed CM must be recorded in Existence during discovery")
	}
	{
		_, ok := filesForTest(l.Index)[cmID]
		assert.ErrorIf(t, !ok, "Component-housed CM must be recorded in SourceFiles during discovery")
	}
	assert.ErrorIf(
		t,
		s.GetObject(cmID) != nil,
		"Component-housed CM must NOT be in Store during discovery (existence-only)",
	)
	secretID := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "flux-system", Name: "cluster-secret"}
	_, recorded := l.Index.Lookup(secretID)
	assert.Equal(t, recorded, true)
	consumer, found := l.Index.Lookup(testutil.KustomizationID("flux-system", "consumer"))
	assert.FatalIf(t, !found, "consumer must be recorded during discovery")
	assert.Diff(t, consumer.Refs, []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "flux-system"},
		cmID,
		secretID,
	})
	leakID := testutil.KustomizationID("ns", "${APP}-leak")
	assert.ErrorIf(
		t,
		s.GetObject(leakID) != nil,
		"templated Flux CR inside a Component must NOT leak into the Store",
	)
}

func TestLoader_DiscoveryRecordsSourceRefs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "hr.yaml")
	testutil.WriteManifests(
		t,
		dir,
		"hr.yaml",
		&helmv2.HelmRelease{
			Name:      "envoy-gateway",
			Namespace: "envoy-gateway",
			Spec: helmv2.HelmReleaseSpec{
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "envoy-gateway",
					Namespace: "flux-system",
				},
				DependsOn: []helmv2.DependencyReference{{Name: "parent"}},
				ValuesFrom: []helmv2.ValuesReference{
					{Kind: "ConfigMap", Name: "settings"},
					{Kind: "Secret", Name: "credentials", Optional: true},
				},
			},
		},
	)
	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(t.Context(), t, l, dir)
		assert.NoError(t, err)
	}
	hrID := testutil.HelmReleaseID("envoy-gateway", "envoy-gateway")
	assert.Equal(t, s.GetObject(hrID), manifest.BaseManifest(nil))
	want := []manifest.NamedResource{
		{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "flux-system",
			Name:      "envoy-gateway",
		},
		{Kind: manifest.KindConfigMap, Namespace: "envoy-gateway", Name: "settings"},
		{Kind: manifest.KindSecret, Namespace: "envoy-gateway", Name: "credentials"},
	}
	assert.Diff(t, l.Index.Records[hrID].Refs, want)
	assert.Equal(t, len(l.documents.cache[path].objects), 1)
	ksPath := filepath.Join(dir, "ks.yaml")
	testutil.WriteManifests(t, dir, "ks.yaml", manifesttest.Kustomization("apps", "app", "./apps"))
	{
		_, err := l.loadFile(t.Context(), ksPath, &l.documents)
		assert.NoError(t, err)
	}
	assert.Equal(t, len(l.documents.cache[ksPath].objects), 1)
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		file := filepath.Join(dir, kind+".yaml")
		testutil.WriteManifests(
			t,
			dir,
			kind+".yaml",
			&metav1.PartialObjectMetadata{APIVersion: "v1", Kind: kind, Name: "data", Namespace: "apps"},
		)
		{
			_, err := l.loadFile(t.Context(), file, &l.documents)
			assert.NoError(t, err)
		}
		assert.Equal(t, len(l.documents.cache[file].objects), 1)
		assert.Equal(
			t,
			s.GetObject(manifest.NamedResource{Kind: kind, Name: "data", Namespace: "apps"}),
			manifest.BaseManifest(nil),
		)
	}
	chart := &manifest.HelmChartSource{
		Name:      "chart",
		Namespace: "apps",
		SourceRef: sourcev1.LocalHelmChartSourceReference{Name: "source"},
	}
	l.recordObject(chart, filepath.Join(dir, "chart.yaml"))
	assert.Diff(
		t,
		l.Index.Records[chart.Named()].Refs,
		[]manifest.NamedResource{
			{Group: sourcev1.GroupVersion.Group, Kind: manifest.KindHelmRepository, Namespace: "apps", Name: "source"},
		},
	)
	for _, source := range []kustomizev1.CrossNamespaceSourceReference{{Kind: manifest.KindGitRepository}, {Name: "source"}, {}} {
		ks := &manifest.Kustomization{Name: "incomplete", Namespace: "apps", SourceRef: source}
		l.recordObject(ks, ksPath)
		assert.Equal(t, len(l.Index.Records[ks.Named()].Refs), 0)
	}
	ks := &manifest.Kustomization{
		Name:      "references",
		Namespace: "apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "source"},
	}
	ks.DependsOn = []kustomizev1.DependencyReference{{Name: "parent"}}
	ks.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
		{Kind: manifest.KindConfigMap, Name: "settings"},
		{Kind: manifest.KindSecret, Name: "credentials"},
		{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
	}}
	l.recordObject(ks, ksPath)
	assert.Diff(t, l.Index.Records[ks.Named()].Refs, []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "source"},
		{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"},
		{Kind: manifest.KindSecret, Namespace: "apps", Name: "credentials"},
		{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"},
	})
	assert.Diff(t, l.Index.Records[hrID].Refs, want)
}

func TestLoader_DiscoveryRecordsNestedComponentData(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"components/outer/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Components: []string{"../inner"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"components/inner/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"./shared.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"components/inner/shared.yaml",
		manifesttest.ConfigMap("flux-system", "shared-cm", map[string]string{"KEY": "value"}),
	)
	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	// Drive the loader at the outer Component directly — same shape
	// as TestLoader_SkipsKustomizeComponentSubtree's entry pattern.
	{
		_, err := loadForTest(context.Background(), t, l, filepath.Join(dir, "components", "outer"))
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}

	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "shared-cm"}
	{
		_, ok := l.Index.Lookup(id)
		assert.ErrorIf(t, !ok, "inner Component CM reached via Component-of-Component must be recorded in Existence")
	}
	{
		_, ok := filesForTest(l.Index)[id]
		assert.ErrorIf(t, !ok, "inner Component CM must be recorded in SourceFiles")
	}
	for _, role := range []string{"resources", "components"} {
		t.Run("ordinary directory through "+role, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"entry/kustomization.yaml",
				manifesttest.Resources("../component", "../ordinary"),
			)
			component := types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
			if role == "resources" {
				component.Resources = []string{"../ordinary"}
			} else {
				component.Components = []string{"../ordinary"}
			}
			testutil.WriteFile(t, root, "component/kustomization.yaml", manifesttest.YAML(component))
			testutil.WriteFile(t, root, "ordinary/kustomization.yaml", manifesttest.Resources("ks.yaml"))
			testutil.WriteManifests(
				t,
				root,
				"ordinary/ks.yaml",
				manifesttest.Kustomization("apps", "ordinary", "./workload"),
			)
			l := New(store.New())
			l.SourceRoot = root
			count, err := loadForTest(t.Context(), t, l, filepath.Join(root, "entry"))
			assert.NoError(t, err)
			_, found := l.Index.Lookup(testutil.KustomizationID("apps", "ordinary"))
			want := role == "resources"
			wantCount := 0
			if want {
				wantCount = 1
			}
			assert.FatalIf(
				t,
				found != want || count != wantCount,
				"ordinary Resource after Component %s: found=%t, count=%d",
				role,
				found,
				count,
			)
		})
	}
}

func TestLoader_DiscoveryComponentCycleTerminates(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"components/a/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Components: []string{"../b"},
			},
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"components/b/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Components: []string{"../a"},
			},
		),
	)
	s := store.New()
	l := loaderFixture(s, nil)
	// No timeout context: if cycle protection fails, the test hangs
	// and the test framework's overall timeout surfaces the bug.
	{
		_, err := loadForTest(context.Background(), t, l, filepath.Join(dir, "components", "a"))
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
}
