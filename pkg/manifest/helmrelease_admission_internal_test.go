package manifest

import (
	"errors"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseHelmRelease_ChartTemplateAdmission(t *testing.T) {
	t.Parallel()
	template := func(kind string, spec helmv2.HelmChartTemplateSpec) helmv2.HelmReleaseSpec {
		return helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Kind: kind, Spec: spec}}
	}
	charts := &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "charts"}
	ordinary := helmv2.HelmChartTemplateSpec{Chart: "app", SourceRef: charts}
	helm := template("", ordinary)
	git := template(
		sourcev1.HelmChartKind,
		helmv2.HelmChartTemplateSpec{
			Chart: "./app",
			SourceRef: &helmv2.CrossNamespaceObjectReference{
				Kind:      sourcev1.GitRepositoryKind,
				Name:      charts.Name,
				Namespace: "sources",
			},
		},
	)
	bucket := template(
		"",
		helmv2.HelmChartTemplateSpec{
			Chart:     ordinary.Chart,
			SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.BucketKind, Name: charts.Name},
		},
	)
	registry := sourcev1.OCIRepositorySpec{URL: "oci://registry.example/app"}
	oci := template(sourcev1.OCIRepositoryKind, helmv2.HelmChartTemplateSpec{OCIRepositorySpec: registry})
	wildcard := template(
		sourcev1.OCIRepositoryKind,
		helmv2.HelmChartTemplateSpec{
			OCIRepositorySpec: registry,
			Version:           "*",
			ReconcileStrategy: sourcev1.ReconcileStrategyChartVersion,
		},
	)
	ref := &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"}
	combined := helm
	combined.ChartRef = ref
	mixed := ordinary
	mixed.OCIRepositorySpec = sourcev1.OCIRepositorySpec{
		Provider:           "aws",
		LayerSelector:      &sourcev1.OCILayerSelector{},
		Reference:          &sourcev1.OCIRepositoryRef{Tag: "latest"},
		ServiceAccountName: "pull",
		Insecure:           true,
		Verify:             &sourcev1.OCIRepositoryVerification{Provider: "notation"},
	}
	emptyOCI := template(sourcev1.OCIRepositoryKind, helmv2.HelmChartTemplateSpec{})
	missingChart := template("", helmv2.HelmChartTemplateSpec{SourceRef: charts})
	missingSource := template("", helmv2.HelmChartTemplateSpec{Chart: ordinary.Chart})
	for _, tc := range []struct {
		name string
		spec helmv2.HelmReleaseSpec
		// The wire distinguishes explicit empty and null fields from omitted fields.
		fields map[string]any
		field  string
	}{
		{"default kind", helm, nil, ""},
		{"explicit HelmChart", git, nil, ""},
		{"OCI", oci, nil, ""},
		{"OCI star version", wildcard, nil, ""},
		{"OCI null fields", oci, map[string]any{"chart": nil, "sourceRef": nil, "version": nil, "reconcileStrategy": nil, "valuesFiles": nil, "ignoreMissingValuesFiles": nil}, ""},
		{"null kind", bucket, map[string]any{"kind": nil, "url": nil}, ""},
		{"null chart", helmv2.HelmReleaseSpec{ChartRef: ref}, nil, ""},
		{"null optional fields", oci, map[string]any{"interval": nil, "timeout": nil, "provider": nil, "layerSelector.operation": nil, "verify.provider": nil}, ""},
		{"HelmChart OCI fields", template("", mixed), nil, ""},
		{"HelmChart empty version", helm, map[string]any{"version": ""}, ""},
		{"no chart", helmv2.HelmReleaseSpec{}, nil, "chart"},
		{"both charts", combined, nil, "chartRef"},
		{"empty kind", helm, map[string]any{"kind": ""}, "kind"},
		{"unknown kind", template(sourcev1.BucketKind, ordinary), nil, "kind"},
		{"wrong kind type", template("", helmv2.HelmChartTemplateSpec{}), map[string]any{"kind": false}, "decode"},
		{"OCI missing URL", emptyOCI, nil, "url"},
		{"OCI empty URL", emptyOCI, map[string]any{"url": ""}, "url"},
		{"OCI URL scheme", oci, map[string]any{"url": "https://registry.example/app"}, "url"},
		{"OCI empty chart", oci, map[string]any{"chart": ""}, "chart"},
		{"OCI empty source", oci, map[string]any{"sourceRef": map[string]any{}}, "HelmChart-only"},
		{"OCI empty values files", oci, map[string]any{"valuesFiles": []any{}}, "valuesFiles"},
		{"OCI false ignore", oci, map[string]any{"ignoreMissingValuesFiles": false}, "ignoreMissingValuesFiles"},
		{"OCI empty version", oci, map[string]any{"version": ""}, "version"},
		{"OCI concrete version", oci, map[string]any{"version": "1.0.0"}, "HelmChart-only"},
		{"OCI empty strategy", oci, map[string]any{"reconcileStrategy": ""}, "reconcileStrategy"},
		{"OCI revision strategy", oci, map[string]any{"reconcileStrategy": sourcev1.ReconcileStrategyRevision}, "HelmChart-only"},
		{"HelmChart URL presence", helm, map[string]any{"url": ""}, "url"},
		{"HelmChart no chart", missingChart, nil, "chart"},
		{"HelmChart empty chart", missingChart, map[string]any{"chart": ""}, "chart"},
		{"HelmChart no source", missingSource, nil, "sourceRef"},
		{"HelmChart null source", missingSource, map[string]any{"sourceRef": nil}, "sourceRef"},
		{"HelmChart no source kind", missingSource, map[string]any{"sourceRef.name": charts.Name}, "sourceRef"},
		{"HelmChart bad source kind", helm, map[string]any{"sourceRef.kind": sourcev1.OCIRepositoryKind}, "sourceRef"},
		{"HelmChart empty source namespace", helm, map[string]any{"sourceRef.namespace": ""}, "namespace"},
		{"empty provider", oci, map[string]any{"provider": ""}, "provider"},
		{"unknown provider", oci, map[string]any{"provider": "other"}, "provider"},
		{"empty operation", oci, map[string]any{"layerSelector.operation": ""}, "operation"},
		{"unknown operation", oci, map[string]any{"layerSelector.operation": "other"}, "operation"},
		{"timeout hours", oci, map[string]any{"timeout": "1h"}, "timeout"},
		{"negative interval", oci, map[string]any{"interval": "-1m"}, "interval"},
		{"wrong field type", oci, map[string]any{"valuesFiles": false}, "decode"},
		{"missing credential name", oci, map[string]any{"secretRef": map[string]any{}}, "secretRef.name"},
		{"empty verification provider", oci, map[string]any{"verify.provider": ""}, "verify.provider"},
		{"unknown verification provider", oci, map[string]any{"verify.provider": "other"}, "verify.provider"},
		{"missing OIDC subject", oci, map[string]any{"verify.matchOIDCIdentity": []any{map[string]any{"issuer": "issuer"}}}, "matchOIDCIdentity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			doc := manifesttest.Document(&helmv2.HelmRelease{Name: "app", Namespace: "apps", Spec: tc.spec})
			if tc.spec.Chart == nil && tc.spec.ChartRef != nil {
				assert.NoError(t, unstructured.SetNestedField(doc, nil, "spec", "chart"))
			}
			for key, value := range tc.fields {
				fields := []string{"spec", "chart"}
				if key != "kind" {
					fields = append(fields, "spec")
				}
				assert.NoError(
					t,
					unstructured.SetNestedField(doc, value, append(fields, strings.Split(key, ".")...)...),
				)
			}
			before := DeepCopyMap(doc)
			parsed, err := ParseDoc(doc, ParseDocOptions{})
			obj := parsed.Object
			assert.Diff(t, doc, before)
			if tc.field == "" {
				assert.NoError(t, err)
				assert.FatalIf(t, obj == nil, "%s", "valid declaration was not admitted")
				assertGeneratedTargets(t, obj)
				return
			}
			assert.FatalIf(
				t,
				!errors.Is(err, ErrInput) || !errors.Is(err, ErrFlux) || !strings.Contains(err.Error(), tc.field),
				"error = %v, want classified input error identifying %s",
				err,
				tc.field,
			)
		})
	}
}
