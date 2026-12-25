package kustomization

import (
	"slices"
	"testing"
	"time"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEmitRenderedChildrenBatchesLeafDispatch(t *testing.T) {
	t.Parallel()
	s := store.New()
	c := &Controller{Controller: base.New(s, task.NewBounded(0))}
	idA := testutil.KustomizationID("ns", "a")
	idB := testutil.KustomizationID("ns", "b")
	parent := testutil.KustomizationID("ns", "parent")

	rs := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "ns",
		Name:      "render-only",
	}
	var sawBOnA bool
	var sawRS bool
	s.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, _ any) {
		if id == rs {
			sawRS = true
			{
				owners := testutil.Owners(s.Productions(rs, nil))
				assert.FatalIf(t, !slices.Contains(owners, parent), "missing independent contributor: %v", owners)
			}
		}
		if id == idA {
			sawBOnA = s.GetObject(idB) != nil
		}
	}, false)

	publishDocuments(c, parent, []map[string]any{
		manifesttest.Document(
			&fluxopv1.ResourceSet{Name: rs.Name, Namespace: rs.Namespace, Spec: fluxopv1.ResourceSetSpec{}},
		),
		fluxKustomizationDoc("a", "b"),
		fluxKustomizationDoc("b", "a"),
	}, manifest.ParseDocOptions{DefaultNamespace: parent.Namespace})
	assert.FatalIf(t, !sawRS, "%v", "render-only ResourceSet was not published")
	assert.FatalIf(t, !sawBOnA, "%v", "first leaf dispatch did not see later emitted sibling")
}

// TestEmitRenderedChildren_DropsKustomizeBuildDirective regresses the phantom
// "Kustomization//" Store entry: a kustomization.yaml self-referenced in its
// own resources: makes `kustomize build` emit a kustomize.config.k8s.io
// Kustomization. That's a build input, not a cluster resource — it must never
// reach the Store (it arrives nameless and surfaces as "FAILED (no status
// reported)"). A real Flux Kustomization in the same batch is still emitted.
func TestEmitRenderedChildren_DropsKustomizeBuildDirective(t *testing.T) {
	t.Parallel()
	s := store.New()
	c := &Controller{Controller: base.New(s, task.NewBounded(0))}
	parent := testutil.KustomizationID("ns", "parent")

	var leaked bool
	s.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, _ any) {
		if id.Kind == manifest.KindKustomization && id.Name == "" {
			leaked = true
		}
	}, false)

	publishDocuments(c, parent, []map[string]any{
		kustomizeConfigDoc(),                 // build directive — must be dropped
		fluxKustomizationDoc("real", "real"), // real child — must be stored
	}, manifest.ParseDocOptions{DefaultNamespace: parent.Namespace})

	assert.ErrorIf(
		t,
		leaked,
		"%v",
		"kustomize.config build directive was emitted to the store (phantom Kustomization//)",
	)
	assert.ErrorIf(
		t,
		s.GetObject(testutil.KustomizationID("ns", "real")) == nil,
		"%v",
		"real Flux Kustomization child was not stored",
	)
}

func TestEmitRenderedChildren_EqualReplay(t *testing.T) {
	t.Parallel()

	s := store.New()
	c := New(s, nil, nil)
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	s.AddObject(parent)
	docs := []map[string]any{
		manifesttest.Document(manifesttest.Kustomization("apps", "child", "./child")),
	}
	parseChildrenForTestResult1 := parseChildrenForTest(parent.Named(), docs, manifest.ParseDocOptions{})
	children, retained := parseChildrenForTestResult1.Children, parseChildrenForTestResult1.Documents
	next := &store.Emission{Children: children, Manifests: testutil.DocumentOccurrences(retained), Complete: true}
	controllertest.Emit(t.Context(), c.Controller, parent.Named(), next)
	arrivals := 0
	s.AddListener(store.EventObjectAdded, func(manifest.NamedResource, any) { arrivals++ }, false)
	controllertest.Emit(t.Context(), c.Controller, parent.Named(), next)
	assert.FatalIf(t, arrivals != 0, "equal accepted replay fired %d arrivals", arrivals)
	assert.FatalIf(t, s.GetObject(children[0].Obj.Named()) == nil, "%v", "equal replay lost accepted child")
}

func kustomizeConfigDoc() map[string]any {
	declaration := manifesttest.Document(
		&metav1.PartialObjectMetadata{
			APIVersion: "kustomize.config.k8s.io/v1beta1",
			Kind:       kustomizev1.KustomizationKind,
			Name:       "helm-repos",
			Namespace:  "ns",
		},
	)
	declaration["resources"] = []any{"a.yaml", "kustomization.yaml"}
	return declaration
}

func fluxKustomizationDoc(name, dep string) map[string]any {
	owner := manifesttest.KustomizationFrom(
		"ns",
		name,
		"./"+name,
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.GitRepositoryKind, Name: "repo"},
	)
	owner.Spec.DependsOn = []fluxmeta.DependencyReference{{Name: dep}}
	owner.Spec.Interval.Duration = 10 * time.Minute
	return manifesttest.Document(owner)
}
