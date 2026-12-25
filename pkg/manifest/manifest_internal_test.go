package manifest

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/testutil/assert"
)

// defaultParseDocOptions returns the standard ParseDoc options — secrets wiped.
// Test-only helper; production callers pass an explicit ParseDocOptions.
func defaultParseDocOptions() ParseDocOptions {
	return ParseDocOptions{DefaultNamespace: ""}
}

// mustYAML decodes a single YAML document literal into a generic map.
func mustYAML(t *testing.T, doc string) map[string]any {
	t.Helper()
	docs, err := splitDocMaps([]byte(doc))
	assert.FatalIf(t, err != nil, "SplitDocs: %v\n%s", err, doc)
	assert.FatalIf(t, len(docs) != 1, "expected single doc, got %d", len(docs))
	return docs[0]
}

func TestNamedResource(t *testing.T) {
	t.Parallel()
	n := NamedResource{
		Group:     FluxKustomizeDomain,
		Kind:      kustomizev1.KustomizationKind,
		Namespace: "flux-system",
		Name:      "apps",
	}
	{
		got, want := n.NamespacedName(), "flux-system/apps"
		assert.ErrorIf(t, got != want, "NamespacedName = %q, want %q", got, want)
	}
	{
		got, want := n.String(), "Kustomization.kustomize.toolkit.fluxcd.io/flux-system/apps"
		assert.ErrorIf(t, got != want, "String = %q, want %q", got, want)
	}

	cluster := NamedResource{Kind: "ClusterRole", Name: "view"}
	{
		got, want := cluster.NamespacedName(), "view"
		assert.ErrorIf(t, got != want, "cluster-scoped NamespacedName = %q, want %q", got, want)
	}

	for _, tc := range []struct {
		name string
		a, b NamedResource
	}{
		{"kind before group", NamedResource{Kind: "A", Group: "z"}, NamedResource{Kind: "B"}},
		{"core before group", NamedResource{Kind: "A", Namespace: "z"}, NamedResource{Kind: "A", Group: "a"}},
		{"group before namespace", NamedResource{Kind: "A", Group: "a", Namespace: "z"}, NamedResource{Kind: "A", Group: "b"}},
		{"namespace before name", NamedResource{Kind: "A", Namespace: "a", Name: "z"}, NamedResource{Kind: "A", Namespace: "b"}},
		{"name", NamedResource{Kind: "A", Name: "1"}, NamedResource{Kind: "A", Name: "2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.a.Compare(tc.b), -1)
			assert.Equal(t, tc.b.Compare(tc.a), 1)
			//nolint:gocritic // Comparing an identity with itself tests reflexivity.
			assert.Equal(t, tc.a.Compare(tc.a), 0)
		})
	}
	assert.Equal(t, cluster.String(), "ClusterRole/view")
	for _, tc := range []struct {
		obj   BaseManifest
		group string
	}{
		{&Kustomization{}, FluxKustomizeDomain},
		{&HelmRelease{}, HelmReleaseDomain},
		{&GitRepository{}, SourceDomain},
		{&OCIRepository{}, SourceDomain},
		{&HelmRepository{}, SourceDomain},
		{&HelmChartSource{}, SourceDomain},
		{&ExternalArtifact{}, SourceDomain},
		{&Bucket{}, SourceDomain},
		{&ResourceSet{}, FluxOperatorDomain},
		{&ResourceSetInputProvider{}, FluxOperatorDomain},
		{&ConfigMap{}, ""},
		{&Secret{}, ""},
		{&RawObject{Kind: KindKustomization, APIVersion: "foreign.example/v2"}, "foreign.example"},
	} {
		t.Run(tc.obj.Named().Kind, func(t *testing.T) {
			t.Parallel()
			id := tc.obj.Named()
			assert.Equal(t, id.Group, tc.group)
			id.Namespace = "effective"
			assert.Equal(t, tc.obj.WithNamespace("effective").Named(), id)
			assert.Equal(t, Resolve(tc.obj.Named(), "effective", "fallback"), id)
		})
	}
	assert.Equal(t, (&RawObject{Kind: KindKustomization, APIVersion: "foreign.example/v1"}).Named(),
		(&RawObject{Kind: KindKustomization, APIVersion: "foreign.example/v2"}).Named())
}

func TestProjectionCompatible_ContentBoundary(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                          string
		desiredTarget, previousTarget string
		path, namespace               string
		compatible                    bool
	}{
		{name: "equal target", desiredTarget: "apps", previousTarget: "apps", compatible: true},
		{name: "different target", desiredTarget: "apps", previousTarget: "media"},
		{name: "empty targets", compatible: true},
		{name: "empty desired target", previousTarget: "apps"},
		{name: "empty previous target", desiredTarget: "apps"},
		{name: "changed path", desiredTarget: "apps", previousTarget: "apps", path: "./other", compatible: true},
		{name: "different metadata namespace", desiredTarget: "apps", previousTarget: "apps", namespace: "projected", compatible: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			previous := &Kustomization{
				Name: "app", Namespace: "authored",
				Path: "./app", TargetNamespace: tc.previousTarget,
			}
			desired := previous.Clone()
			desired.TargetNamespace = tc.desiredTarget
			if tc.path != "" {
				desired.Path = tc.path
			}
			if tc.namespace != "" {
				desired.Namespace = tc.namespace
			}
			previousSnapshot, desiredSnapshot := previous.Clone(), desired.Clone()
			assert.Equal(t, desired.ProjectionCompatible(previous), tc.compatible)
			assert.Equal(t, Equal(previous, previousSnapshot), true)
			assert.Equal(t, Equal(desired, desiredSnapshot), true)
		})
	}
	t.Run("changed repository URL", func(t *testing.T) {
		t.Parallel()
		previous := &GitRepository{
			Name: "source", Namespace: "apps",
			URL: "https://fixture.invalid/previous",
		}
		desired := *previous
		desired.GitRepositorySpec = *previous.DeepCopy()
		desired.URL = "https://fixture.invalid/desired"
		previousSnapshot, desiredSnapshot := *previous, desired
		assert.Equal(t, desired.ProjectionCompatible(previous), true)
		assert.Equal(t, Equal(previous, &previousSnapshot), true)
		assert.Equal(t, Equal(&desired, &desiredSnapshot), true)
	})
}

func TestEqual_Operands(t *testing.T) {
	t.Parallel()
	ks := &Kustomization{Name: "app"}
	for _, tc := range []struct {
		name  string
		a, b  BaseManifest
		equal bool
	}{
		{"nil interfaces", nil, nil, true},
		{"nil and typed nil", nil, (*Kustomization)(nil), false},
		{"matching typed nil", (*Kustomization)(nil), (*Kustomization)(nil), true},
		{"different typed nil", (*Kustomization)(nil), (*GitRepository)(nil), false},
		{"nil and present", (*Kustomization)(nil), ks, false},
		{"same pointer", ks, ks, true},
		{"different concrete types", ks, &ConfigMap{Name: "app"}, false},
		{"equal typed content", &ConfigMap{Name: "app", Data: map[string]any{"key": "value"}}, &ConfigMap{Name: "app", Data: map[string]any{"key": "value"}}, true},
		{"changed typed content", &ConfigMap{Name: "app", Data: map[string]any{"key": "value"}}, &ConfigMap{Name: "app", Data: map[string]any{"key": "other"}}, false},
		{"typed nil and empty", &ConfigMap{Name: "app"}, &ConfigMap{Name: "app", Data: map[string]any{}}, false},
		{"repository nil and present", (*GitRepository)(nil), &GitRepository{Name: "app"}, false},
		{"repository nil and empty labels", &GitRepository{Name: "app"}, &GitRepository{Name: "app", Labels: map[string]string{}}, false},
		{"raw nil interface", nil, (*RawObject)(nil), false},
		{"raw matching typed nil", (*RawObject)(nil), (*RawObject)(nil), true},
		{"raw mismatched typed nil", (*RawObject)(nil), (*Kustomization)(nil), false},
		{"raw nil and present", (*RawObject)(nil), &RawObject{}, false},
		{"raw mismatched concrete type", &RawObject{Kind: KindConfigMap, Name: "app"}, &ConfigMap{Name: "app"}, false},
		{"equal raw content", &RawObject{Kind: "Widget", Spec: map[string]any{"items": []any{int64(1)}}}, &RawObject{Kind: "Widget", Spec: map[string]any{"items": []any{int64(1)}}}, true},
		{"raw nil and empty", &RawObject{Kind: "Widget"}, &RawObject{Kind: "Widget", Spec: map[string]any{}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, Equal(tc.a, tc.b), tc.equal)
			assert.Equal(t, Equal(tc.b, tc.a), tc.equal)
		})
	}
}

func TestEqual_KustomizationContent(t *testing.T) {
	t.Parallel()
	parse := func(t *testing.T) *Kustomization {
		t.Helper()
		app := manifesttest.KustomizationFrom("ns", "app", "./app", manifesttest.GitSource("", "repo"))
		app.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"KEY": "same"}}
		ks, err := parseKustomization(
			manifesttest.Document(app),
		)
		assert.NoError(t, err)
		return ks
	}
	for _, tc := range []struct {
		name     string
		populate bool
		change   func(*Kustomization)
		equal    bool
	}{
		{name: "cold cache", equal: true},
		{name: "populated cache", equal: true, populate: true},
		{name: "absent cache", equal: true, change: func(k *Kustomization) { k.projection = nil }},
		{name: "name", change: func(k *Kustomization) { k.Name = "other" }},
		{name: "namespace", change: func(k *Kustomization) { k.Namespace = "other" }},
		{name: "spec", change: func(k *Kustomization) { k.SourceRef.Name = "other" }},
		{name: "nested spec", change: func(k *Kustomization) { k.PostBuild.Substitute["KEY"] = "other" }},
		{name: "labels", change: func(k *Kustomization) { k.Labels = map[string]string{"app": "other"} }},
		{name: "annotations", change: func(k *Kustomization) { k.Annotations = map[string]string{"note": "other"} }},
		{name: "nil and empty labels", change: func(k *Kustomization) { k.Labels = map[string]string{} }},
		{name: "nil and empty annotations", change: func(k *Kustomization) { k.Annotations = map[string]string{} }},
		{name: "nil and empty spec slice", change: func(k *Kustomization) { k.Components = []string{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			first, second := parse(t), parse(t)
			if tc.populate {
				_, err := second.RenderDocument()
				assert.NoError(t, err)
			}
			if tc.change != nil {
				tc.change(second)
			}
			assert.Equal(t, Equal(first, second), tc.equal)
			assert.Equal(t, Equal(second, first), tc.equal)
		})
	}
}

func TestParseDoc_Suspended(t *testing.T) {
	t.Parallel()
	chart := &helmv2.HelmChartTemplate{
		Spec: helmv2.HelmChartTemplateSpec{
			Chart:     "c",
			SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: KindHelmRepository, Name: "r"},
		},
	}
	owner := manifesttest.KustomizationFrom("ns", "test", "./apps", manifesttest.GitSource("", "src"))
	interval := metav1.Duration{Duration: 5 * time.Minute}
	owner.Spec.Interval = interval
	for _, tc := range []struct {
		object      runtime.Object
		suspendable bool
	}{
		{&helmv2.HelmRelease{Name: "test", Namespace: "ns", Spec: helmv2.HelmReleaseSpec{Chart: chart}}, true},
		{owner, true},
		{manifesttest.GitRepository("ns", "test", "https://example.test/repo.git"), true},
		{&sourcev1.OCIRepository{Name: "test", Namespace: "ns", Spec: sourcev1.OCIRepositorySpec{URL: "oci://example.test/chart"}}, true},
		{&sourcev1.Bucket{Name: "test", Namespace: "ns", Spec: sourcev1.BucketSpec{BucketName: "x", Endpoint: "e", Interval: interval}}, true},
		{&sourcev1.HelmRepository{Name: "test", Namespace: "ns", Spec: sourcev1.HelmRepositorySpec{URL: "https://example.test/charts"}}, true},
		{&sourcev1.HelmChart{Name: "test", Namespace: "ns", Spec: sourcev1.HelmChartSpec{Chart: "c", SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: KindHelmRepository, Name: "r"}}}, true},
		{&fluxopv1.ResourceSet{Name: "test", Namespace: "ns"}, true},
		{&sourcev1.ExternalArtifact{Name: "test", Namespace: "ns"}, false},
		{&fluxopv1.ResourceSetInputProvider{Name: "test", Namespace: "ns"}, false},
		{manifesttest.ConfigMap("ns", "test", nil), false},
		{&corev1.Secret{Name: "test", Namespace: "ns"}, false},
		{&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Widget", Name: "test", Namespace: "ns"}, false},
	} {
		for _, suspend := range []bool{false, true} {
			doc := manifesttest.Document(tc.object)
			t.Run(fmt.Sprintf("%s/suspend=%t", DocKind(doc), suspend), func(t *testing.T) {
				t.Parallel()
				assert.NoError(t, unstructured.SetNestedField(doc, suspend, "spec", "suspend"))
				if DocKind(doc) == KindResourceSet && suspend {
					doc["metadata"].(map[string]any)["annotations"] = map[string]any{
						FluxOperatorDomain + "/reconcile": "disabled",
					}
				}
				parsed, err := ParseDoc(doc, defaultParseDocOptions())
				obj := parsed.Object
				assert.FatalIf(t, err != nil, "parse: %v", err)
				assert.Equal(t, obj.Suspended(), tc.suspendable && suspend)
			})
		}
	}
}

func TestNamedResource_IsCRD(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		id   NamedResource
		want bool
	}{
		{"canonical", NamedResource{Group: apix.GroupName, Kind: KindCustomResourceDefinition, Name: "widgets.example.test"}, true},
		{"explicit namespace", NamedResource{Group: apix.GroupName, Kind: KindCustomResourceDefinition, Namespace: "ns"}, true},
		{"foreign group", NamedResource{Group: "example.test", Kind: KindCustomResourceDefinition}, false},
		{"core group", NamedResource{Kind: KindCustomResourceDefinition}, false},
		{"different kind", NamedResource{Group: apix.GroupName, Kind: "CustomResourceDefinitionList"}, false},
		{"zero identity", NamedResource{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.id.IsCRD(), tc.want)
		})
	}
}

func helmReleaseDoc(spec *helmv2.HelmReleaseSpec) map[string]any {
	release := &helmv2.HelmRelease{Name: "hr", Namespace: "ns", Spec: *spec}
	release.Spec.Chart = &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
		Chart:     "c",
		SourceRef: &helmv2.CrossNamespaceObjectReference{Name: "r", Namespace: "ns", Kind: sourcev1.HelmRepositoryKind},
	}}
	return manifesttest.Document(release)
}

func TestParseHelmRelease_CRDsPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		install, upgrade helmv2.CRDsPolicy
		emptyUpgrade     bool
	}{
		{name: "install only", install: helmv2.Create},
		{name: "empty upgrade", install: helmv2.Skip, emptyUpgrade: true},
		{name: "opposite", install: helmv2.Create, upgrade: helmv2.Skip},
		{name: "upgrade only", upgrade: helmv2.CreateReplace},
		{name: "neither"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var spec helmv2.HelmReleaseSpec
			if tc.install != "" {
				spec.Install = &helmv2.Install{CRDs: tc.install}
			}
			if tc.upgrade != "" || tc.emptyUpgrade {
				spec.Upgrade = &helmv2.Upgrade{CRDs: tc.upgrade}
			}
			hr, err := parseHelmRelease(helmReleaseDoc(&spec))
			assert.NoError(t, err)
			release := helmv2.HelmRelease{Spec: hr.HelmReleaseSpec}
			assert.Equal(t, release.GetInstall().CRDs, tc.install)
			assert.Equal(t, release.GetUpgrade().CRDs, tc.upgrade)
		})
	}
}

func TestParseHelmChartSource_DefaultsAndReconcileStrategy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, strategy, source string
	}{
		{"explicit", "ns", "Revision", sourcev1.HelmRepositoryKind},
		{"default", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			chart := &sourcev1.HelmChart{
				Name:      "c",
				Namespace: tc.namespace,
				Spec: sourcev1.HelmChartSpec{
					Chart:             "nginx",
					ReconcileStrategy: tc.strategy,
					SourceRef:         sourcev1.LocalHelmChartSourceReference{Name: "r", Kind: tc.source},
				},
			}
			hc, err := parseHelmChartSource(manifesttest.Document(chart))
			assert.NoError(t, err)
			assert.Equal(t, hc.Namespace, tc.namespace)
			assert.Equal(t, hc.SourceRef.Kind, KindHelmRepository)
			assert.Equal(t, hc.ReconcileStrategy, tc.strategy)
		})
	}
}

func TestParseDoc_PreservesEnvsubstFields(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, value string }{
		{"equals default", "${ENV:=prod}"},
		{"dash default", "${ENV:-prod}"},
		{"empty equals default", "${ENV:=}"},
		{"empty dash default", "${ENV:-}"},
		{"nested default", "${ENV:=${OTHER:=prod}}"},
		{"bare", "${ENV}"},
		{"escaped", "$${ENV:=prod}"},
		{"literal", "prod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testParseDocPreservesEnvsubstFieldsCase(t, &tc)
		},
		)
	}
}

// TestParseKustomization_SourceRefMissingNameRejected locks the
// truncated-YAML guard: a Kustomization with sourceRef.kind set but
// sourceRef.name empty (common shape for files that end mid-mapping)
// must fail at parse time with a clear "check for truncated YAML"
// hint, not 30 lines later as a misleading "path does not exist".
func TestParseKustomization_SourceRefMissingNameRejected(t *testing.T) {
	t.Parallel()
	ks := manifesttest.KustomizationFrom("ns", "ks", "./apps", manifesttest.GitSource("", ""))
	ks.Spec.Interval.Duration = 5 * time.Minute
	doc := manifesttest.Document(ks)
	_, err := parseKustomization(doc)
	assert.FatalIf(t, err == nil, "%s", "expected parse error for empty sourceRef.name with kind set")
	assert.ErrorIf(
		t,
		!strings.Contains(err.Error(), "sourceRef.name is empty"),
		"error should mention sourceRef.name being empty; got %v",
		err,
	)
}

func TestParseBucket_GenericWithSecret(t *testing.T) {
	t.Parallel()
	b, err := parseBucket(
		manifesttest.Document(
			&sourcev1.Bucket{
				Name:      "assets",
				Namespace: "apps",
				Spec: sourcev1.BucketSpec{
					BucketName: "my-bucket",
					Endpoint:   "minio.minio.svc:9000",
					SecretRef:  &fluxmeta.LocalObjectReference{Name: "minio-creds"},
				},
			},
		),
	)
	assert.FatalIf(t, err != nil, "parseBucket: %v", err)
	assert.ErrorIf(t, b.Provider != "generic",
		"default Provider should be 'generic', got %q", b.Provider)
}

// TestParse_EmptySecretRefNameRejected pins the schema check that
// turns a typo'd `secretRef: {}` into a hard parse error. Without
// it, the empty name would fall through to a runtime lookup of
// "<ns>/" → "secret not found" → with --allow-missing-secrets on,
// silent soft-skip — masking the typo entirely.
func TestParse_EmptySecretRefNameRejected(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		yaml  string
		want  string
		parse func(map[string]any) error
	}{
		{
			name: "OCIRepository spec.secretRef.name empty",
			yaml: manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "x",
					Namespace: "ns",
					Spec: sourcev1.OCIRepositorySpec{
						URL:       "oci://example/x",
						SecretRef: &fluxmeta.LocalObjectReference{Name: ""},
					},
				},
			),
			want: "spec.secretRef.name is empty",
			parse: func(d map[string]any) error {
				_, err := ParseDoc(d, ParseDocOptions{DefaultNamespace: ""})
				return err
			},
		},
		{
			name: "GitRepository spec.secretRef.name empty",
			yaml: manifesttest.YAML(
				&sourcev1.GitRepository{
					Name:      "x",
					Namespace: "ns",
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example/x.git",
						SecretRef: &fluxmeta.LocalObjectReference{Name: ""},
					},
				},
			),
			want:  "spec.secretRef.name is empty",
			parse: func(d map[string]any) error { _, err := parseGitRepository(d); return err },
		},
		{
			name: "HelmRepository spec.secretRef.name empty",
			yaml: manifesttest.YAML(
				&sourcev1.HelmRepository{
					Name:      "x",
					Namespace: "ns",
					Spec: sourcev1.HelmRepositorySpec{
						URL:       "https://example.com/charts",
						SecretRef: &fluxmeta.LocalObjectReference{Name: ""},
					},
				},
			),
			want:  "spec.secretRef.name is empty",
			parse: func(d map[string]any) error { _, err := parseHelmRepository(d); return err },
		},
		{
			name: "Bucket spec.secretRef.name empty",
			yaml: manifesttest.YAML(
				&sourcev1.Bucket{
					Name:      "x",
					Namespace: "ns",
					Spec: sourcev1.BucketSpec{
						BucketName: "b",
						Endpoint:   "e",
						SecretRef:  &fluxmeta.LocalObjectReference{Name: ""},
					},
				},
			),
			want:  "spec.secretRef.name is empty",
			parse: func(d map[string]any) error { _, err := parseBucket(d); return err },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			doc := mustYAML(t, tc.yaml)
			err := tc.parse(doc)
			assert.FatalIf(t, err == nil, "expected error, got nil")
			assert.ErrorIf(t, !strings.Contains(err.Error(), tc.want),
				"expected error containing %q, got %q", tc.want, err.Error())
		})
	}
}

func TestParseResourceSet(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(
		&fluxopv1.ResourceSet{
			Name:      "apps",
			Namespace: "flux-system",
			Spec: fluxopv1.ResourceSetSpec{
				Inputs: []fluxopv1.ResourceSetInput{
					{"tenant": manifesttest.JSON("frontend")},
					{"tenant": manifesttest.JSON("backend")},
				},
				Resources: []*apix.JSON{manifesttest.JSON(manifesttest.ConfigMap("", "<< inputs.tenant >>-cm", nil))},
			},
		},
	)
	rs, err := parseResourceSet(doc)
	assert.FatalIf(t, err != nil, "parseResourceSet: %v", err)
	assert.ErrorIf(t, rs.Name != "apps" || rs.Namespace != "flux-system",
		"unexpected name/ns: %s/%s", rs.Namespace, rs.Name)
	assert.ErrorIf(t, len(rs.Inputs) != 2,
		"expected 2 inputs, got %d", len(rs.Inputs))
	assert.ErrorIf(t, len(rs.Resources) != 1,
		"expected 1 templated resource, got %d", len(rs.Resources))

	for _, tc := range []struct {
		name, field string
		ref         map[string]any
		valid       bool
	}{
		{"required missing", "dependsOn", map[string]any{}, false},
		{"required empty", "dependsOn", map[string]any{"apiVersion": ""}, false},
		{"required slash", "dependsOn", map[string]any{"apiVersion": "/"}, false},
		{"required no version", "dependsOn", map[string]any{"apiVersion": "example.test/"}, false},
		{"required multi slash", "dependsOn", map[string]any{"apiVersion": "example.test/v1/extra"}, false},
		{"required core", "dependsOn", map[string]any{"apiVersion": corev1.SchemeGroupVersion.String()}, true},
		{"optional omitted", "inputsFrom", map[string]any{}, true},
		{"optional core", "inputsFrom", map[string]any{"apiVersion": corev1.SchemeGroupVersion.String()}, true},
		{"optional empty", "inputsFrom", map[string]any{"apiVersion": ""}, false},
		{"optional slash", "inputsFrom", map[string]any{"apiVersion": "/"}, false},
		{"optional no version", "inputsFrom", map[string]any{"apiVersion": "example.test/"}, false},
		{"optional multi slash", "inputsFrom", map[string]any{"apiVersion": "example.test/v1/extra"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testParseResourceSetCase(t, &testParseResourceSetCaseInputs{doc: &doc, tc: &tc})
		},
		)
	}
}

func TestParseResourceSet_PreservesEmptyNamespace(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(&fluxopv1.ResourceSet{Name: "apps", Spec: fluxopv1.ResourceSetSpec{}})
	rs, err := parseResourceSet(doc)
	assert.FatalIf(t, err != nil, "parseResourceSet: %v", err)
	assert.ErrorIf(t, rs.Namespace != "",
		"namespace=%q want empty before loader inheritance/defaulting", rs.Namespace)
}

func testParseDocPreservesEnvsubstFieldsCase(
	t *testing.T,
	testCaseInput *struct {
		name  string
		value string
	},
) {
	t.Helper()

	for _, kind := range []string{KindKustomization, KindGitRepository, KindOCIRepository, KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			value := testCaseInput.value
			var doc map[string]any
			switch kind {
			case KindKustomization:
				child := manifesttest.KustomizationFrom("apps", "child", value, manifesttest.GitSource(value, value))
				child.Spec.DependsOn = []fluxmeta.DependencyReference{{Name: "sibling", Namespace: value}}
				child.Spec.PostBuild = &kustomizev1.PostBuild{
					SubstituteFrom: []kustomizev1.SubstituteReference{
						{Kind: "ConfigMap", Name: "optional", Optional: true},
					},
				}
				doc = manifesttest.Document(child)
			case KindGitRepository:
				source := manifesttest.GitRepository("apps", "child", value)
				source.Spec.Reference = &sourcev1.GitRepositoryRef{
					Branch: value,
					Tag:    value,
					SemVer: value,
					Commit: value,
					Name:   value,
				}
				doc = manifesttest.Document(source)
			case KindOCIRepository:
				doc = manifesttest.Document(
					&sourcev1.OCIRepository{
						Name:      "child",
						Namespace: "apps",
						Spec: sourcev1.OCIRepositorySpec{
							URL:       value,
							Reference: &sourcev1.OCIRepositoryRef{Tag: value, SemVer: value, Digest: value},
						},
					},
				)
			case KindHelmRelease:
				doc = helmReleaseDoc(
					&helmv2.HelmReleaseSpec{
						ValuesFrom: []helmv2.ValuesReference{
							{Kind: KindConfigMap, Name: value, ValuesKey: value, Optional: true},
						},
					},
				)
			}
			before := DeepCopyMap(doc)
			parsed3, err := ParseDoc(doc, ParseDocOptions{})
			obj, authoritative, changed := parsed3.Object, parsed3.Document, parsed3.Changed
			assert.NoError(t, err)
			assert.Equal(t, changed, false)
			assert.Diff(t, doc, before)
			assert.Diff(t, authoritative, before)
			var fields map[string]string
			switch obj := obj.(type) {
			case *Kustomization:
				fields = map[string]string{
					"path":                obj.Path,
					"sourceRef.name":      obj.SourceRef.Name,
					"sourceRef.namespace": obj.SourceRef.Namespace,
					"dependsOn.namespace": obj.DependsOn[0].Namespace,
				}
				assert.Equal(t, obj.PostBuild.SubstituteFrom[0].Optional, true)
			case *GitRepository:
				ref := obj.Reference
				fields = map[string]string{
					"url":        obj.URL,
					"ref.branch": ref.Branch,
					"ref.tag":    ref.Tag,
					"ref.semver": ref.SemVer,
					"ref.commit": ref.Commit,
					"ref.name":   ref.Name,
				}
			case *OCIRepository:
				ref := obj.Reference
				fields = map[string]string{
					"url":        obj.URL,
					"ref.tag":    ref.Tag,
					"ref.semver": ref.SemVer,
					"ref.digest": ref.Digest,
				}
			case *HelmRelease:
				fields = map[string]string{
					"valuesFrom.name":      obj.ValuesFrom[0].Name,
					"valuesFrom.valuesKey": obj.ValuesFrom[0].ValuesKey,
				}
				assert.Equal(t, obj.ValuesFrom[0].Optional, true)
			default:
				t.Fatalf("unexpected child %T", obj)
			}
			for field, got := range fields {
				assert.ErrorIf(t, got != value, "%s = %q, want %q", field, got, value)
			}
		})
	}
}

type testParseResourceSetCaseInputs struct {
	doc *map[string]any
	tc  *struct {
		name  string
		field string
		ref   map[string]any
		valid bool
	}
}

func testParseResourceSetCase(t *testing.T, testCaseInput *testParseResourceSetCaseInputs) {
	t.Helper()

	input := DeepCopyMap((*testCaseInput.doc))
	testCaseInput.tc.ref["kind"], testCaseInput.tc.ref["name"] = KindResourceSetInputProvider, "inputs"
	input["spec"].(map[string]any)[testCaseInput.tc.field] = []any{testCaseInput.tc.ref}
	before := DeepCopyMap(input)
	_, err := ParseDoc(input, defaultParseDocOptions())
	if testCaseInput.tc.valid {
		assert.NoError(t, err)
	} else {
		assert.FatalIf(
			t,
			!errors.Is(err, ErrInput) || !errors.Is(err, ErrFlux) ||
				!strings.Contains(err.Error(), "spec."+testCaseInput.tc.field+"[0].apiVersion"),
			"invalid reference error = %v",
			err,
		)
	}
	assert.Diff(t, input, before)
}
