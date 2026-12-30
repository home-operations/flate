package orchestrator

import (
	"errors"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOrchestrator_Render_ResourceSetEffectiveOwnership(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		competitor bool
	}{
		{"both-producers", true}, {"sole-producer", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := func(namespace, marker string) *corev1.ConfigMap {
				return manifesttest.ConfigMap(namespace, "foo", map[string]string{"marker": marker})
			}
			omitted, explicit := input("", "aaa-omitted"), input("flux-system", "aaa-explicit")
			sets := []runtime.Object{&fluxopv1.ResourceSet{
				Name: "aaa", Namespace: "flux-system", Spec: fluxopv1.ResourceSetSpec{
					Resources: []*apix.JSON{manifesttest.JSON(omitted), manifesttest.JSON(explicit)},
				},
			}}
			expected := []*corev1.ConfigMap{omitted, explicit}
			owner := "aaa"
			if tc.competitor {
				owner = "zzz"
				winner := input("flux-system", "zzz-winner")
				sets = append(sets, &fluxopv1.ResourceSet{
					Name: owner, Namespace: "flux-system", Spec: fluxopv1.ResourceSetSpec{
						Resources: []*apix.JSON{manifesttest.JSON(winner)},
					},
				})
				expected = []*corev1.ConfigMap{winner}
			}
			want := make([]map[string]any, 0, len(expected))
			for _, cm := range expected {
				cm.Labels = map[string]string{
					fluxopv1.OwnerLabelResourceSetName:      owner,
					fluxopv1.OwnerLabelResourceSetNamespace: "flux-system",
				}
				want = append(want, manifesttest.Document(cm))
			}
			root := resourceSetPackage(t, sets...)
			assertSetPublication(t, root, want)
		})
	}
}

func resourceSetPackage(t *testing.T, sets ...runtime.Object) string {
	t.Helper()
	root := manifest.BootstrapSourceID
	owner := manifesttest.KustomizationFrom(root.Namespace, "apps", "./apps", manifesttest.GitSource("", root.Name))
	return testutil.WriteTree(t, map[string]string{
		"kustomization.yaml":      manifesttest.Resources("ks.yaml"),
		"ks.yaml":                 manifesttest.YAML(owner),
		"apps/kustomization.yaml": manifesttest.Resources("rs.yaml"),
		"apps/rs.yaml":            manifesttest.Manifests(sets...),
	})
}

func TestOrchestrator_Render_ResourceSetDocumentBoundary(t *testing.T) {
	t.Parallel()
	deployment := &appsv1.Deployment{Name: "raw"}
	root := resourceSetPackage(t, &fluxopv1.ResourceSet{
		Name: "documents", Namespace: "flux-system",
		Spec: fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.List(manifesttest.ConfigMap("", "nested", nil))),
			manifesttest.JSON(deployment),
		}},
	})
	trees, err := renderTreesForTest(
		t.Context(),
		t,
		[]Tree{{Path: root, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2},
	)
	assert.FatalIf(t, len(trees) != 1, "missing render: %v", err)
	result := trees[0].Result
	assert.FatalIf(
		t,
		!errors.Is(err, manifest.ErrFlux) || len(result.Failed) != 1,
		"partial admission = %v, failures=%v",
		err,
		result.Failed,
	)
	effective := manifest.NamedResource{
		Group:     appsv1.GroupName,
		Kind:      "Deployment",
		Namespace: "flux-system",
		Name:      deployment.Name,
	}
	assert.FatalIf(t, trees[0].Orchestrator.store.GetObject(effective) == nil, "missing effective child %s", effective)
	docs := outputByParent(result.Manifests)[testutil.KustomizationID("flux-system", "apps")]
	var found int
	for _, doc := range docs {
		if manifest.DocKind(doc) == effective.Kind {
			assert.Equal(t, manifest.DocMetadata(doc).Namespace, "")
			assert.Equal(t, manifest.DocMetadata(doc).Name, effective.Name)
			found++
		}
	}
	assert.Equal(t, found, 1)
}

func assertSetPublication(t *testing.T, root string, want []map[string]any) {
	t.Helper()
	var previous map[manifest.NamedResource][]map[string]any
	for range 2 {
		rendered, err := renderTreesForTest(
			t.Context(),
			t,
			[]Tree{{Path: root, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
			Config{Concurrency: 2},
		)
		assert.NoError(t, err)
		assert.Equal(t, len(rendered), 1)
		assert.Equal(t, len(rendered[0].Result.Failed), 0)
		batches := outputByParent(rendered[0].Result.Manifests)
		var got []map[string]any
		for parent, docs := range batches {
			for _, doc := range docs {
				if manifest.DocKind(doc) == manifest.KindConfigMap {
					assert.Equal(t, parent, testutil.KustomizationID("flux-system", "apps"))
					got = append(got, doc)
				}
			}
		}
		assert.Diff(t, got, want)
		if previous != nil {
			assert.Diff(t, batches, previous)
		}
		previous = batches
	}
}
