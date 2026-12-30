package manifest

import (
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func BenchmarkRenderDocument_Kustomization(b *testing.B) {
	k := &Kustomization{Name: "app", Namespace: "flux-system"}
	k.Path = "./apps"
	for b.Loop() {
		if _, err := k.RenderDocument(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkObjectDocument_DesiredSpec(b *testing.B) {
	owner := manifesttest.Kustomization("flux-system", "app", "./apps")
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"releaseVersion": "v1"}}
	release := &helmv2.HelmRelease{Name: "app", Namespace: "flux-system", Spec: helmv2.HelmReleaseSpec{
		ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
		Values:   manifesttest.JSON(map[string]any{"nested": map[string]any{"integer": 42, "releaseVersion": "v1"}}),
	}}
	for _, object := range []runtime.Object{owner, release} {
		doc := manifesttest.Document(object)
		b.Run(DocKind(doc), func(b *testing.B) {
			parsed, err := ParseDoc(doc, ParseDocOptions{})
			obj := parsed.Object
			if err != nil {
				b.Fatal(err)
			}
			id := obj.Named()
			for b.Loop() {
				if _, err := ObjectDocument(id, obj); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
