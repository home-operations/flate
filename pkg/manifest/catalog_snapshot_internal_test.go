package manifest

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	corev1 "k8s.io/api/core/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestCatalogCodec_RoundTrip(t *testing.T) {
	t.Parallel()
	for _, object := range []BaseManifest{
		&Kustomization{Name: "root", Namespace: "apps", Labels: map[string]string{"app": "test"}, Annotations: map[string]string{"flag": "value"}},
		&HelmRelease{Name: "app", Namespace: "apps"},
		&GitRepository{Name: "repo", Namespace: "apps", Labels: map[string]string{"app": "test"}, URL: "https://fixture.invalid/self", Reference: &sourcev1.GitRepositoryRef{Branch: "main"}, SparseCheckout: []string{"apps"}, Ignore: new("excluded/"), RecurseSubmodules: true},
		&OCIRepository{Name: "repo", Namespace: "apps"},
		&HelmRepository{Name: "repo", Namespace: "apps"},
		&HelmChartSource{Name: "chart", Namespace: "apps"},
		&ExternalArtifact{Name: "artifact", Namespace: "apps"},
		&Bucket{Name: "bucket", Namespace: "apps"},
		&ResourceSet{Name: "set", Namespace: "apps", Suspend: true},
		&ResourceSetInputProvider{Name: "provider", Namespace: "apps"},
		&ConfigMap{Name: "cm", Namespace: "apps"},
		&Secret{Name: "secret", Namespace: "apps"},
		&RawObject{Kind: namespaceKind, APIVersion: corev1.SchemeGroupVersion.String(), Name: "apps", labels: map[string]string{"env": "prod"}},
		&RawObject{Kind: "Widget", APIVersion: "example.org/v1", Name: "widget", Namespace: "apps"},
		&RawObject{
			Kind: fluxopv1.FluxInstanceKind, APIVersion: FluxOperatorDomain + "/v1", Name: "instance", Namespace: "apps",
			Spec: map[string]any{
				"sync": map[string]any{
					"kind": KindOCIRepository, "url": "oci://example.invalid/instance",
					"ref": "latest", "path": "./apps",
				},
				"distribution": map[string]any{"version": "2.5.x"},
				"cluster":      map[string]any{"multitenant": true},
				"kustomize": map[string]any{"patches": []any{
					map[string]any{"patch": "first"}, map[string]any{"patch": "second"},
				}},
			},
		},
	} {
		t.Run(object.Named().Kind, func(t *testing.T) {
			t.Parallel()
			catalog := CatalogObject(object, object.Named())
			snapshot, err := EncodeCatalog(catalog)
			assert.NoError(t, err)
			restored, err := DecodeCatalog(snapshot)
			assert.NoError(t, err)
			assert.Equal(t, Equal(catalog, restored), true)
			again, err := EncodeCatalog(restored)
			assert.NoError(t, err)
			assert.Diff(t, again, snapshot)
		})
	}
}

func TestCatalogCodec_AnnotationStorage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		object      BaseManifest
		annotations map[string]string
		supported   bool
		encoded     string
	}{
		{
			name:        "stored annotations",
			object:      &Kustomization{Name: "root", Annotations: map[string]string{"flag": "value"}},
			annotations: map[string]string{"flag": "value"},
			supported:   true,
			encoded:     `{"Identity":{"group":"kustomize.toolkit.fluxcd.io","kind":"Kustomization","name":"root"},"Annotations":{"flag":"value"},"Data":{"name":"root"}}`,
		},
		{
			name:        "empty annotations",
			object:      &Kustomization{Name: "root", Annotations: map[string]string{}},
			annotations: map[string]string{},
			supported:   true,
			encoded:     `{"Identity":{"group":"kustomize.toolkit.fluxcd.io","kind":"Kustomization","name":"root"},"Data":{"name":"root"}}`,
		},
		{
			name:    "unsupported annotations",
			object:  &ResourceSet{Name: "set", Labels: map[string]string{"app": "test"}, Suspend: true},
			encoded: `{"Identity":{"group":"fluxcd.controlplane.io","kind":"ResourceSet","name":"set"},"Labels":{"app":"test"},"Data":{"name":"set"},"Suspended":true}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			catalog := CatalogObject(tc.object, tc.object.Named())
			annotated, supported := catalog.(annotatedManifest)
			assert.Equal(t, supported, tc.supported)
			if supported {
				assert.Diff(t, annotated.GetAnnotations(), tc.annotations)
			}
			encoded, err := EncodeCatalog(catalog)
			assert.NoError(t, err)
			assert.Equal(t, string(encoded), tc.encoded)
		})
	}
}

func TestCatalogCodec_NonemptyHelmChart(t *testing.T) {
	t.Parallel()
	parsed, err := ParseDoc(
		manifesttest.Document(
			&helmv2.HelmRelease{
				Name:      "app",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart: "app",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind: sourcev1.HelmRepositoryKind,
								Name: "charts",
							},
							Version: "1.2.3",
						},
					},
				},
			},
		),
		ParseDocOptions{},
	)
	assert.NoError(t, err)
	catalog := CatalogObject(parsed.Object, parsed.Object.Named())
	encoded, err := EncodeCatalog(catalog)
	assert.NoError(t, err)
	restored, err := DecodeCatalog(encoded)
	assert.NoError(t, err)
	if !Equal(catalog, restored) {
		t.Errorf("catalog changed: before=%#v after=%#v encoded=%s", catalog, restored, encoded)
	}
}

func TestCatalogCodec_ChartForms(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		spec helmv2.HelmReleaseSpec
	}{
		{"inline-repository", helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "app", Version: "1.2.3", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "charts"}}}}},
		{"inline-git", helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "./charts/app", Version: "1.2.3", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: "charts"}}}}},
		{"referenced-chart", helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.HelmChartKind, Name: "chart", Namespace: "sources"}}},
		{"referenced-oci", helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parsed, err := ParseDoc(
				manifesttest.Document(&helmv2.HelmRelease{Name: "app", Namespace: "apps", Spec: tc.spec}),
				ParseDocOptions{},
			)
			assert.NoError(t, err)
			id := parsed.Object.Named()
			id.Namespace = "projected"
			catalog := CatalogObject(parsed.Object, id)
			encoded, err := EncodeCatalog(catalog)
			assert.NoError(t, err)
			restored, err := DecodeCatalog(encoded)
			assert.NoError(t, err)
			assert.Equal(t, Equal(catalog, restored), true)
			assert.Equal(t, restored.Named(), id)
			if diff := cmp.Diff(
				slices.Collect(References(catalog, ReferenceAll)),
				slices.Collect(References(restored, ReferenceAll)),
				cmp.AllowUnexported(Reference{}),
			); diff != "" {
				t.Errorf("catalog references (-want +got):\n%s", diff)
			}
			again, err := EncodeCatalog(restored)
			assert.NoError(t, err)
			assert.Diff(t, again, encoded)
		})
	}
}
