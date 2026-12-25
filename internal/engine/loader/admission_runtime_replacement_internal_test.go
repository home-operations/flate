package loader

import (
	"slices"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/filtertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAddEmitted_AlreadySelectedSourceRetained(t *testing.T) {
	t.Parallel()
	parent := testutil.KustomizationID("apps", "parent")
	child := &manifest.HelmRelease{
		Name:      "app",
		Namespace: "apps",
		Chart: manifest.HelmChart{
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "apps",
				Name:      "new-chart",
			},
		},
		ChartRef: &helmv2.CrossNamespaceSourceReference{
			Kind:      manifest.KindOCIRepository,
			Name:      "new-chart",
			Namespace: "apps",
		},
	}
	old := *child.Clone()
	old.ChartRef.Name = "old-chart"
	old.Chart = manifest.HelmChart{}
	oldSource := old.ChartSource()
	objects := filtertest.MapLister{old.Named(): &old}
	f := newAdmission(
		t,
		admissionConfig{
			changes: detectChanges(
				t,
				[]string{"parent.yaml", "old-chart.yaml"},
				[]string{"parent.yaml", "old-chart.yaml"},
			),
			index: new(filterFixture{files: map[manifest.NamedResource]string{
				parent: "parent.yaml", oldSource: "old-chart.yaml",
			}, objects: objects}).index(),
			inventory: objects,
			root:      "",
		},
	)
	assert.Equal(t, f.Reconcile(oldSource), true)
	assert.Equal(t, f.Reconcile(child.Named()), true)
	assert.Equal(t, f.Reconcile(child.ChartSource()), false)

	added := f.AddEmitted(parent, new(store.Child{Obj: child}), f.objs)

	assert.Equal(t, len(added), 1)
	for _, id := range []manifest.NamedResource{child.Named(), child.ChartSource()} {
		assert.Equal(t, f.Reconcile(id), true)
		assert.Equal(t, slices.Contains(added, id), id == child.ChartSource())
	}
	assert.Equal(t, f.Reconcile(oldSource), true)
	assert.Equal(t, slices.Contains(added, oldSource), false)
}

func TestAddEmitted_ConcurrentReplacementReturnsEachIDOnce(t *testing.T) {
	t.Parallel()
	parent := testutil.KustomizationID("apps", "parent")
	child := &manifest.HelmRelease{
		Name:      "app",
		Namespace: "apps",
		Chart: manifest.HelmChart{
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "apps",
				Name:      "new-chart",
			},
		},
		ChartRef: &helmv2.CrossNamespaceSourceReference{
			Kind:      manifest.KindOCIRepository,
			Name:      "new-chart",
			Namespace: "apps",
		},
	}
	old := *child.Clone()
	old.ChartRef.Name = "old-chart"
	old.Chart = manifest.HelmChart{}
	objects := filtertest.MapLister{
		parent: &manifest.Kustomization{Name: parent.Name, Namespace: parent.Namespace}, old.Named(): &old,
	}
	f := newAdmission(
		t,
		admissionConfig{
			changes: detectChanges(t, []string{"parent.yaml"}, []string{"parent.yaml"}),
			index: new(filterFixture{
				files:   map[manifest.NamedResource]string{parent: "parent.yaml"},
				objects: objects,
			}).index(),
			inventory: objects,
			root:      "",
		},
	)
	for _, id := range []manifest.NamedResource{child.Named(), child.ChartSource(), old.ChartSource()} {
		assert.Equal(t, f.Reconcile(id), false)
	}
	start := make(chan struct{})
	var ready, joined sync.WaitGroup
	var results [2][]manifest.NamedResource
	ready.Add(len(results))
	for i := range results {
		joined.Go(func() {
			ready.Done()
			<-start
			results[i] = f.AddEmitted(parent, new(store.Child{Obj: child}), f.objs)
		})
	}
	ready.Wait()
	close(start)
	joined.Wait()

	returned := make(map[manifest.NamedResource]int)
	for _, ids := range results {
		for _, id := range ids {
			returned[id]++
		}
	}
	assert.Diff(t, returned, map[manifest.NamedResource]int{child.Named(): 1, child.ChartSource(): 1})
	assert.Equal(t, f.Reconcile(child.Named()), true)
	assert.Equal(t, f.Reconcile(child.ChartSource()), true)
	assert.Equal(t, f.Reconcile(old.ChartSource()), false)
}

// TestFilter_KeepByNameDoesNotLeakAcrossNamespaces pins the
// asymmetric-fallback contract: a fully-namespaced keep entry must
// NOT match a fully-namespaced lookup that happens to share
// (Kind, Name). Without this, a kept
// Kustomization.kustomize.toolkit.fluxcd.io/cluster-infra/external-secrets would silently scope-in
// an unrelated Kustomization.kustomize.toolkit.fluxcd.io/database/external-secrets (and likewise
// for the runtime AddEmitted / Add paths), broadening changed-only
// mode in ways the user can't see. The empty-namespace bridge in
// TestFilter_ShouldReconcileEmptyNamespaceFallback is preserved
// because it indexes only entries whose Namespace is empty.
func TestFilter_KeepByNameDoesNotLeakAcrossNamespaces(t *testing.T) {
	t.Parallel()
	before, after := t.TempDir(), t.TempDir()
	testutil.WriteManifests(t, before, "changed.yaml", &kustomizev1.Kustomization{Name: "same"})
	testutil.WriteManifests(
		t,
		after,
		"changed.yaml",
		&metav1.PartialObjectMetadata{APIVersion: "foreign.example/v1", Kind: "Kustomization", Name: "same"},
	)
	changes, err := change.Detect(t.Context(), testInput(before), testInput(after), change.DetectConfig{})
	assert.NoError(t, err)
	assert.Diff(t, changes.Paths(), []string{"changed.yaml"})
	for _, tc := range []struct {
		name, group, namespace, otherGroup, otherNamespace string
	}{
		{"namespace", manifest.FluxKustomizeDomain, "cluster-infra", manifest.FluxKustomizeDomain, "database"},
		{"real changed", manifest.FluxKustomizeDomain, "apps", "foreign.example", "apps"},
		{"foreign changed", "foreign.example", "apps", manifest.FluxKustomizeDomain, "apps"},
		{"real bare changed", manifest.FluxKustomizeDomain, "", "foreign.example", "apps"},
		{"foreign bare changed", "foreign.example", "", manifest.FluxKustomizeDomain, "apps"},
		{"core bare changed", "", "", manifest.FluxKustomizeDomain, "apps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kept := manifest.NamedResource{
				Group:     tc.group,
				Kind:      manifest.KindKustomization,
				Namespace: tc.namespace,
				Name:      "same",
			}
			collider := manifest.NamedResource{
				Group:     tc.otherGroup,
				Kind:      kept.Kind,
				Namespace: tc.otherNamespace,
				Name:      kept.Name,
			}
			files := map[manifest.NamedResource]string{kept: "changed.yaml", collider: "unchanged.yaml"}
			objects := filtertest.MapLister{kept: refObj(kept)}
			f := newAdmission(
				t,
				admissionConfig{
					changes:   changes,
					index:     new(filterFixture{files: files}).index(),
					inventory: objects,
					root:      "",
				},
			)
			assert.Equal(t, f.Reconcile(kept), true)
			assert.Equal(t, f.Reconcile(collider), false)
			projected := kept
			projected.Namespace = "effective"
			assert.Equal(t, f.Reconcile(projected), false)
			child := kept
			child.Name, child.Namespace = "emitted", ""
			assert.Equal(t, len(f.AddEmitted(collider, new(store.Child{Obj: refObj(child)}), f.objs)), 0)
			assert.Equal(t, f.Reconcile(child), false)
			f.AddEmitted(kept, new(store.Child{Obj: refObj(child)}), f.objs)
			assert.Equal(t, f.Reconcile(child), true)
			child.Namespace = "effective"
			assert.Equal(t, f.Reconcile(child), false)
			child.Group = tc.otherGroup
			child.Namespace = tc.otherNamespace
			if tc.group != tc.otherGroup {
				assert.Equal(t, f.Reconcile(child), false)
			}
		})
	}
}
