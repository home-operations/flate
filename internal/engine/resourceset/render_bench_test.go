package resourceset_test

import (
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkRender_Matrix(b *testing.B) {
	for _, strategy := range []string{fluxopv1.InputStrategyFlatten, fluxopv1.InputStrategyPermute} {
		b.Run(strategy, func(b *testing.B) {
			name := "<< inputs.name >>"
			if strategy == fluxopv1.InputStrategyPermute {
				name = "<< inputs.apps.name >>"
			}
			rs := &manifest.ResourceSet{
				Name:          "apps",
				Namespace:     "default",
				InputStrategy: &fluxopv1.InputStrategySpec{Name: strategy},
				Resources:     []*apix.JSON{manifesttest.JSON(manifesttest.ConfigMap("", name, nil))},
			}
			for i := range 10 {
				rs.Inputs = append(
					rs.Inputs,
					fluxopv1.ResourceSetInput{"name": manifesttest.JSON(fmt.Sprintf("app-%d", i))},
				)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := renderProviders(rs, nil, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	benchmarkRenderMatrixCompletion(b)
}

func BenchmarkStoreResolver_SelectorCandidates(b *testing.B) {
	for _, count := range []int{1, 1000} {
		b.Run(fmt.Sprintf("candidates=%d", count), func(b *testing.B) {
			benchmarkStoreResolverCandidates(b, count)
		})
	}
}

func benchmarkRenderMatrixCompletion(b *testing.B) {
	b.Helper()
	b.Run("resourcesTemplate", func(b *testing.B) {
		rs := &manifest.ResourceSet{
			Name:      "apps",
			Namespace: "default",
			ResourcesTemplate: manifesttest.Manifests(
				manifesttest.ConfigMap("", "<< inputs.name >>", nil),
				&metav1.PartialObjectMetadata{
					APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Service", Name: "<< inputs.name >>",
				},
				&metav1.PartialObjectMetadata{
					APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment", Name: "<< inputs.name >>",
				},
			),
		}
		for i := range 50 {
			rs.Inputs = append(
				rs.Inputs,
				fluxopv1.ResourceSetInput{"name": manifesttest.JSON(fmt.Sprintf("app-%d", i))},
			)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := renderProviders(rs, nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchmarkStoreResolverCandidates(b *testing.B, count int) {
	b.Helper()
	st := store.New()
	for i := range count {
		role := "db"
		if i%2 != 0 {
			role = "web"
		}
		st.AddObject(
			&manifest.ResourceSetInputProvider{
				Name:      fmt.Sprintf("provider-%04d", i),
				Namespace: "apps",
				Labels:    map[string]string{"role": role},
			},
		)
	}
	ref := fluxopv1.InputProviderReference{
		Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "db"}},
	}
	id := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSetInputProvider,
		Namespace: "apps",
	}
	b.ReportAllocs()
	for b.Loop() {
		resolve := resourceset.StoreResolver(st)
		for range 2 {
			got, err := resolve(ref, id)
			if err != nil || len(got) != (count+1)/2 {
				b.Fatalf("matches=%d error=%v, want %d", len(got), err, (count+1)/2)
			}
		}
	}
}
