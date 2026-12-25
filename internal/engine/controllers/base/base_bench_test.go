package base_test

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkDispatchNodeReady(b *testing.B) {
	st := store.New()
	obj := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "app",
		Namespace: "apps",
	}
	st.AddObject(obj)
	st.UpdateStatus(obj.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	c := base.New(st, nil)
	reconcile := func(struct{}, context.Context, *manifest.HelmRelease, manifest.DrainLevel) error { return nil }
	b.ReportAllocs()
	for b.Loop() {
		execution := controllertest.NewExecution(c, obj.Named())
		execution.Dispatch(b.Context(), manifest.DrainNone, struct{}{}, reconcile)
		execution.Close()
		for range st.Sweep() {
		}
	}
}

func BenchmarkRequire_Dependency(b *testing.B) {
	for _, state := range []store.Status{store.StatusReady, store.StatusPending, store.StatusFailed} {
		b.Run(string(state), func(b *testing.B) {
			st := store.New()
			obj := &manifest.Kustomization{Name: "dep", Namespace: "apps"}
			st.AddObject(obj)
			st.UpdateStatus(obj.Named(), store.StatusInfo{Status: state, Reason: "", Message: "reason"})
			c := base.New(st, nil)
			deps := []manifest.DependencyRef{{NamedResource: obj.Named()}}
			id := testutil.HelmReleaseID("apps", "consumer")
			execution := controllertest.NewExecution(c, id)
			defer execution.Close()
			b.ReportAllocs()
			for b.Loop() {
				_ = execution.Require(b.Context(), deps, manifest.DrainNone)
			}
		})
	}
}

func BenchmarkEmit_Children(b *testing.B) {
	for _, kind := range []manifest.KindInfo{{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization}, {Group: manifest.FluxOperatorDomain, Kind: manifest.KindResourceSet}} {
		b.Run(kind.Kind, func(b *testing.B) {
			st := store.New()
			c := base.New(st, nil)
			parent := manifest.NamedResource{Group: kind.Group, Kind: kind.Kind, Namespace: "apps", Name: "parent"}
			child := manifesttest.Document(manifesttest.KustomizationFrom(
				"apps",
				"child",
				"./child",
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.GitRepositoryKind, Name: "repo"},
			))
			delete(child, "status")
			unstructured.RemoveNestedField(child, "spec", "interval")
			unstructured.RemoveNestedField(child, "spec", "prune")
			docs := []map[string]any{
				manifesttest.Document(manifesttest.ConfigMap("apps", "config", map[string]string{"key": "value"})),
				child,
			}
			outcomes := testutil.DocumentOccurrences(docs)
			b.ReportAllocs()
			for b.Loop() {
				owner := &manifest.RawObject{
					APIVersion: parent.KindInfo().APIVersion(),
					Kind:       parent.Kind,
					Namespace:  parent.Namespace,
					Name:       parent.Name,
				}
				c.Store.AddObject(owner)
				parseChildrenResult1 := (&base.Execution{Controller: c}).ParseChildren(
					owner,
					outcomes,
					manifest.ParseDocOptions{DefaultNamespace: parent.Namespace},
				)
				children, visible, failures := parseChildrenResult1.Children, parseChildrenResult1.Visible, parseChildrenResult1.Failures
				_, _, next := st.GetEmission(parent)
				next.Children, next.Manifests, next.Failures, next.Complete = children, visible, failures, true
				controllertest.Emit(b.Context(), c, parent, &next)
				next.Finish()
			}
		})
	}
}
