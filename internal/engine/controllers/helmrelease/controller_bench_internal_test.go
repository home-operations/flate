package helmrelease

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkHelmReleaseFingerprint_SourceIdentity(b *testing.B) {
	hr := &manifest.HelmRelease{Name: "podinfo", Namespace: "apps", Values: map[string]any{"replicas": 2}}
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	for _, tc := range []struct {
		name   string
		source *store.SourceArtifact
	}{
		{"other sources", nil},
		{"direct OCI", &store.SourceArtifact{Digest: digest, Revision: "6.15.0@" + digest}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var identity any
			if tc.source != nil {
				identity = struct{ Digest, Revision string }{tc.source.Digest, tc.source.Revision}
			}
			c := controllertest.NewExecution(base.New(store.New(), nil), hr.Named())

			b.ReportAllocs()
			for b.Loop() {
				fingerprintDedupResult1, fingerprintDedupResult1Err := c.FingerprintDedup(
					b.Context(),
					hr.Named(),
					hr.Content(identity, nil),
					&store.Emission{},
				)
				if fp, _, _ := fingerprintDedupResult1.Fingerprint, fingerprintDedupResult1.Reused, fingerprintDedupResult1Err; fp == "" {
					b.Fatal("empty fingerprint")
				}
			}
		})
	}
}

func BenchmarkHelmReleaseFingerprint_SourceLookup(b *testing.B) {
	hr := &manifest.HelmRelease{
		Name:      "podinfo",
		Namespace: "apps",
		Values:    map[string]any{"replicas": 2},
		Chart: manifest.HelmChart{
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "apps",
				Name:      "podinfo",
			},
		},
	}
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	st := store.New()
	st.SetArtifact(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "apps",
			Name:      "podinfo",
		},
		&store.SourceArtifact{Digest: digest, Revision: "6.15.0@" + digest},
	)
	resolver := helm.NewSources(st, nil)
	c := controllertest.NewExecution(base.New(st, nil), hr.Named())

	b.ReportAllocs()
	for b.Loop() {
		source := resolver.LocalSourceArtifact(hr.ChartSource(), store.ArtifactContent)
		identity := struct{ Digest, Revision string }{source.Digest, source.Revision}
		fingerprintDedupResult2, fingerprintDedupResult2Err := c.FingerprintDedup(
			b.Context(),
			hr.Named(),
			hr.Content(identity, nil),
			&store.Emission{},
		)
		if fp, _, _ := fingerprintDedupResult2.Fingerprint, fingerprintDedupResult2.Reused, fingerprintDedupResult2Err; fp == "" {
			b.Fatal("empty fingerprint")
		}
	}
}

func BenchmarkHelmReleaseEmission_Children(b *testing.B) {
	repo := manifesttest.GitRepository("apps", "repo", "https://example.com/repo")
	repo.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: "main"}
	source := manifesttest.Document(repo)
	delete(source, "status")
	unstructured.RemoveNestedField(source, "spec", "interval")
	service := manifesttest.Document(&metav1.PartialObjectMetadata{
		APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Service", Name: "service", Namespace: "apps",
	})
	for _, tc := range []struct {
		name string
		doc  map[string]any
	}{
		{"source", source},
		{"raw", service},
		{"source_replay", runtime.DeepCopyJSON(source)},
		{"raw_replay", runtime.DeepCopyJSON(service)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			st := store.New()
			c := &Controller{Controller: base.New(st, nil)}
			parent := testutil.HelmReleaseID("apps", "parent")
			docs := testutil.DocumentOccurrences([]map[string]any{tc.doc})
			b.ReportAllocs()
			for b.Loop() {
				publishDocuments(
					c,
					parent,
					docs,
					manifest.ParseDocOptions{DefaultNamespace: ""},
				)
			}
		})
	}
}
