package base

import (
	"slices"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/engine/schedule"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/home-operations/flate/internal/engine/depwait"
	_ "github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkCollectDeps_Scope(b *testing.B) {
	for _, target := range []struct{ api, kind string }{{apix.SchemeGroupVersion.String(), manifest.KindCustomResourceDefinition}, {"v1", manifest.KindConfigMap}, {"example.com/v1", "Widget"}} {
		b.Run(target.kind, func(b *testing.B) {
			c := gateExecution(New(store.New(), task.NewBounded(2)), manifest.NamedResource{})
			rs := &manifest.ResourceSet{
				Name:      "app",
				Namespace: "ns",
				DependsOn: []fluxopv1.Dependency{{APIVersion: target.api, Kind: target.kind, Name: "dependency"}},
			}
			manifest.KindOf(&manifest.RawObject{APIVersion: target.api, Kind: target.kind}).Namespaced()
			for b.Loop() {
				collectGates(c, rs, manifest.GateInputs)
			}
		})
	}
}

func TestDependencies_Resourceset_ScopeAndImmutability(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ api, kind, namespace, want string }{
		{apix.SchemeGroupVersion.String(), manifest.KindCustomResourceDefinition, "", ""},
		{rbacv1.SchemeGroupVersion.String(), "ClusterRole", "", ""},
		{"v1", "Namespace", "", ""},
		{apix.SchemeGroupVersion.String(), manifest.KindCustomResourceDefinition, "explicit", ""},
		{rbacv1.SchemeGroupVersion.String(), "ClusterRole", "explicit", ""},
		{"v1", "Namespace", "explicit", ""},
		{"v1", manifest.KindConfigMap, "", "apps"},
		{"example.com/v1", "Widget", "other", "other"},
		{"v1", manifest.KindSecret, "", "apps"},
		{"example.com/v1", "Widget", "", "apps"},
		{"v1", manifest.KindConfigMap, "other", "other"},
		{"nvidia.com/v1", "ClusterPolicy", "", "apps"},
		{"nvidia.com/v1", "ClusterPolicy", "explicit", "explicit"},
		{"foreign.example/v1", "ClusterPolicy", "", "apps"},
		{"foreign.example/v1", "ClusterPolicy", "other", "other"},
		{"node.k8s.io/v1", "RuntimeClass", "", ""},
		{"storage.k8s.io/v1", "CSIDriver", "", ""},
		{"rbac.authorization.k8s.io/v999", "ClusterRole", "", "apps"},
		{"foreign.example/v1", "ClusterRole", "", "apps"},
		{"foreign.example/v1", "ClusterRole", "other", "other"},
	} {
		t.Run(tc.api+"/"+tc.kind+"/"+tc.namespace, func(t *testing.T) {
			t.Parallel()
			s := store.New()
			c := gateExecution(New(s, task.NewBounded(2)), manifest.NamedResource{})

			rs := &manifest.ResourceSet{
				Name:      "app",
				Namespace: "apps",
				DependsOn: []fluxopv1.Dependency{
					{
						APIVersion: tc.api,
						Kind:       tc.kind,
						Name:       "dependency",
						Namespace:  tc.namespace,
						Ready:      true,
						ReadyExpr:  "true",
					},
				},
			}
			manifest.KindOf(&manifest.RawObject{APIVersion: tc.api, Kind: tc.kind}).Namespaced()
			s.AddObject(rs)
			want := []manifest.DependencyRef{
				{
					Group:     schema.FromAPIVersionAndKind(tc.api, tc.kind).Group,
					Kind:      tc.kind,
					Name:      "dependency",
					Namespace: tc.want,
					ReadyExpr: new("true"),
				},
			}
			assert.Diff(t, c.dependenciesForTest(rs), want)
			assert.Equal(t, rs.DependsOn[0].Namespace, tc.namespace)
			stored, ok := s.Get[*manifest.ResourceSet](rs.Named())
			assert.FatalIf(t, !ok, "%v", "missing stored ResourceSet")
			assert.Equal(t, stored.DependsOn[0].Namespace, tc.namespace)
		})
	}
}

func TestCollectDeps_ParentAndInputs(t *testing.T) {
	t.Parallel()
	for _, hasParent := range []bool{false, true} {
		t.Run(strconv.FormatBool(hasParent), func(t *testing.T) {
			t.Parallel()
			c := gateExecution(New(store.New(), task.NewBounded(2)), manifest.NamedResource{})
			parent := testutil.KustomizationID("apps", "parent")
			parents := map[manifest.NamedResource]manifest.NamedResource{}
			if hasParent {
				parents[manifest.NamedResource{Group: manifest.FluxOperatorDomain, Kind: manifest.KindResourceSet, Name: "app", Namespace: "apps"}] = parent
			}
			c.Configure(Options{Index: parentIndexForTest(parents)})
			dependency := &manifest.Kustomization{Name: "pending", Namespace: "apps"}
			c.Store.AddObject(dependency)
			c.Store.UpdateStatus(dependency.Named(), store.StatusInfo{Status: store.StatusPending, Message: "working"})
			rs := &manifest.ResourceSet{
				Name:      "app",
				Namespace: "apps",
				DependsOn: []fluxopv1.Dependency{
					{
						APIVersion: manifest.FluxKustomizeDomain + "/v1",
						Kind:       manifest.KindKustomization,
						Name:       "pending",
					},
				},
				InputsFrom: []fluxopv1.InputProviderReference{
					{Kind: manifest.KindResourceSetInputProvider, Name: "named"},
					{Kind: manifest.KindResourceSetInputProvider},
				},
			}
			rs.InputsFrom = append(rs.InputsFrom, rs.InputsFrom[0],
				fluxopv1.InputProviderReference{APIVersion: "example.test/v1", Name: "named"},
				fluxopv1.InputProviderReference{APIVersion: corev1.SchemeGroupVersion.String(), Name: "named"},
				fluxopv1.InputProviderReference{Kind: manifest.KindResourceSet, Name: "named"})
			want := slices.Grow([]manifest.DependencyRef{
				{NamedResource: dependency.Named()},
				{
					Group:     manifest.FluxOperatorDomain,
					Kind:      manifest.KindResourceSetInputProvider,
					Namespace: "apps",
					Name:      "named",
				},
			}, 6-2)
			want = append(
				want,
				want[1],
				manifest.DependencyRef{
					Group:     "example.test",
					Kind:      manifest.KindResourceSetInputProvider,
					Namespace: "apps",
					Name:      "named",
				},
				manifest.DependencyRef{Kind: manifest.KindResourceSetInputProvider, Namespace: "apps", Name: "named"},
				manifest.DependencyRef{
					Group:     manifest.FluxOperatorDomain,
					Kind:      manifest.KindResourceSet,
					Namespace: "apps",
					Name:      "named",
				},
			)
			manifest.KindOf(&manifest.RawObject{APIVersion: manifest.FluxKustomizeDomain + "/v1", Kind: manifest.KindKustomization}).
				Namespaced()
			if hasParent {
				c.Store.AddObject(rs)
				for _, name := range []string{"z-parent", "a-parent"} {
					owner := &manifest.Kustomization{Name: name, Namespace: "apps"}
					c.Store.AddObject(owner)
					c.Store.RecordEmitted(
						owner.Named(),
						&store.Emission{Children: []store.Child{{Obj: rs, Productions: []manifest.Production{
							{Owner: rs.Named(), File: "self.yaml"},
							{Path: "file.yaml"},
						}}}, Complete: true},
						nil,
					)
				}
			}
			deps := collectGates(c, rs, manifest.GateInputs)
			assert.Diff(t, deps, want)
			var reads store.ReadSet
			reads.Init(c.Store, rs.Named(), nil)
			defer reads.Retire()
			w := &depwait.Waiter{Store: &reads, Missing: depwait.NewMissingPolicy(nil)}
			assert.Equal(t, rs.DependsOn[0].Ready, false)
			assert.Equal(t, w.Classify(t.Context(), deps[0], manifest.DrainNone).Kind, schedule.Blocked)
		})
	}
}
