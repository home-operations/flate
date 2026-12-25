package manifest

import (
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseDoc_Dispatch(t *testing.T) {
	t.Parallel()
	type dispatchCase = struct {
		name    string
		yaml    string
		kind    string
		cluster bool
	}
	cases := make([]dispatchCase, 0, 21)
	cases = append(cases, []dispatchCase{
		{
			"kustomization",
			manifesttest.YAML(manifesttest.KustomizationFrom("ns", "x", "./a", manifesttest.GitSource("", "r"))),
			KindKustomization,
			false,
		},
		{
			"helmrelease",
			manifesttest.YAML(
				&helmv2.HelmRelease{
					Name:      "r",
					Namespace: "ns",
					Spec: helmv2.HelmReleaseSpec{
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart: "c",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind: sourcev1.HelmRepositoryKind,
									Name: "rr",
								},
							},
						},
					},
				},
			),
			KindHelmRelease,
			false,
		},
		{
			"helmrepository",
			manifesttest.YAML(
				&sourcev1.HelmRepository{
					Name:      "r",
					Namespace: "ns",
					Spec:      sourcev1.HelmRepositorySpec{URL: "https://example"},
				},
			),
			KindHelmRepository,
			false,
		},
		{
			"helmchart",
			manifesttest.YAML(
				&sourcev1.HelmChart{
					Name:      "hc",
					Namespace: "ns",
					Spec: sourcev1.HelmChartSpec{
						Chart:     "c",
						SourceRef: sourcev1.LocalHelmChartSourceReference{Name: "rr"},
					},
				},
			),
			KindHelmChart,
			false,
		},
		{
			"gitrepository",
			manifesttest.YAML(manifesttest.GitRepository("ns", "r", "https://example.git")),
			KindGitRepository,
			false,
		},
		{
			"ocirepository",
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "r",
					Namespace: "ns",
					Spec:      sourcev1.OCIRepositorySpec{URL: "oci://example"},
				},
			),
			KindOCIRepository,
			false,
		},
		{"configmap", manifesttest.YAML(manifesttest.ConfigMap("ns", "c", nil)), KindConfigMap, false},
		{"secret", manifesttest.YAML(&corev1.Secret{Name: "s", Namespace: "ns"}), KindSecret, false},
		{
			"externalartifact",
			manifesttest.YAML(&sourcev1.ExternalArtifact{Name: "a"}),
			KindExternalArtifact,
			false,
		},
		{
			"bucket",
			manifesttest.YAML(
				&sourcev1.Bucket{Name: "b", Spec: sourcev1.BucketSpec{BucketName: "b", Endpoint: "example.test"}},
			),
			KindBucket,
			false,
		},
		{
			"resourceset",
			manifesttest.YAML(&fluxopv1.ResourceSet{Name: "s"}),
			KindResourceSet,
			false,
		},
		{
			"resourcesetinputprovider",
			manifesttest.YAML(&fluxopv1.ResourceSetInputProvider{Name: "p"}),
			KindResourceSetInputProvider,
			false,
		},
		{
			"unknown",
			manifesttest.YAML(&metav1.PartialObjectMetadata{APIVersion: "example.com/v1", Kind: "Foo", Name: "x"}),
			"Foo",
			false,
		},
	}...)
	for _, raw := range []struct {
		apiVersion, kind string
		cluster          bool
	}{
		{appsv1.SchemeGroupVersion.String(), "Deployment", false},
		{rbacv1.SchemeGroupVersion.String(), "ClusterRole", true},
		{"foreign.example/v1", "ClusterRole", false},
		{"rbac.authorization.k8s.io/v999", "ClusterRole", false},
		{"gateway.networking.k8s.io/v1", "GatewayClass", false},
		{"kyverno.io/v1", "ClusterPolicy", false},
		{"nvidia.com/v1", "ClusterPolicy", false},
		{"cert-manager.io/v1", "ClusterIssuer", false},
	} {
		obj := &unstructured.Unstructured{
			Object: manifesttest.Document(
				&metav1.PartialObjectMetadata{APIVersion: raw.apiVersion, Kind: raw.kind, Name: "raw"},
			),
		}
		assert.NoError(t, unstructured.SetNestedField(obj.Object, "keep", "spec", "value"))
		cases = append(cases, struct {
			name, yaml, kind string
			cluster          bool
		}{
			raw.kind + "/" + raw.apiVersion,
			manifesttest.YAML(obj),
			raw.kind,
			raw.cluster,
		})
	}
	for _, tc := range cases {
		for _, ns := range []struct{ authored, fallback string }{{"", ""}, {"", "apps"}, {"explicit", "apps"}} {
			t.Run(tc.name+"/authored="+ns.authored+"/default="+ns.fallback, func(t *testing.T) {
				t.Parallel()
				testParseDocDispatchCase(t, &testParseDocDispatchCaseInputs{tc: &tc, ns: &ns})
			},
			)
		}
	}
}

// Typed decoding requires the exact API group and the supported core version.
func TestParseDoc_ForeignAPIGroup(t *testing.T) {
	t.Parallel()
	type foreignGroupCase = struct {
		name string
		yaml string
	}
	cases := make([]foreignGroupCase, 0, 19)
	for _, foreign := range []struct {
		name, version, kind, resource, namespace string
		spec                                     map[string]any
	}{
		{"seaweedfs bucket", "seaweed.seaweedfs.com/v1", KindBucket, "greptimedb", "observability", map[string]any{"name": "greptimedb", "reclaimPolicy": "Retain"}},
		{"ack s3 bucket", "s3.services.k8s.aws/v1alpha1", KindBucket, "assets", "default", map[string]any{"name": "assets"}},
		{"helm.fluxcd.io helmrelease", "helm.fluxcd.io/v1", KindHelmRelease, "app", "default", map[string]any{"chart": map[string]any{"repository": "https://example", "name": "c", "version": "1.0.0"}}},
		{"foreign gitrepository", "example.com/v1", KindGitRepository, "r", "default", map[string]any{"url": "https://example.git"}},
		{"foreign ocirepository", "example.com/v1", KindOCIRepository, "r", "default", map[string]any{"url": "oci://example"}},
		{"foreign helmrepository", "example.com/v1", KindHelmRepository, "r", "default", map[string]any{"url": "https://example"}},
		{"group with kustomize prefix", "kustomize.config.k8s.io.example.com/v1", KindKustomization, "custom", "default", map[string]any{"value": "keep"}},
		{"component with kustomize prefix", "kustomize.config.k8s.io.example.com/v1", "Component", "custom", "default", map[string]any{"value": "keep"}},
	} {
		raw := &unstructured.Unstructured{Object: manifesttest.Document(&metav1.PartialObjectMetadata{
			APIVersion: foreign.version, Kind: foreign.kind, Name: foreign.resource, Namespace: foreign.namespace,
		})}
		assert.NoError(t, unstructured.SetNestedMap(raw.Object, foreign.spec, "spec"))
		cases = append(cases, foreignGroupCase{foreign.name, manifesttest.YAML(raw)})
	}
	cases = append(cases, []foreignGroupCase{
		{
			"slash-less flux version",
			manifesttest.YAML(
				&kustomizev1.Kustomization{
					Kind:       kustomizev1.KustomizationKind,
					APIVersion: kustomizev1.GroupVersion.Group,
					Name:       "raw",
					Namespace:  "default",
					Spec:       kustomizev1.KustomizationSpec{Path: "./apps"},
				},
			),
		},
		{
			"foreign configmap",
			manifesttest.Manifests(
				&metav1.PartialObjectMetadata{
					APIVersion: "example.com/v1",
					Kind:       "ConfigMap",
					Name:       "c",
					Namespace:  "default",
				},
			),
		},
		{
			"unsupported core version",
			manifesttest.YAML(
				&corev1.ConfigMap{APIVersion: "v2", Kind: KindConfigMap, Name: "c", Namespace: "default"},
			),
		},
		// Group prefixes cannot select typed decoders.
		{
			"group with flux prefix",
			manifesttest.YAML(
				&sourcev1.Bucket{
					APIVersion: sourcev1.GroupVersion.Group + ".example.com/v1",
					Kind:       sourcev1.BucketKind,
					Name:       "b",
					Namespace:  "default",
					Spec:       sourcev1.BucketSpec{BucketName: "b"},
				},
			),
		},
	}...)
	for _, kind := range []string{KindKustomization, KindHelmChart, KindExternalArtifact, KindResourceSet, KindResourceSetInputProvider, KindSecret} {
		cases = append(
			cases,
			struct{ name, yaml string }{
				kind,
				manifesttest.Manifests(
					&metav1.PartialObjectMetadata{APIVersion: "foreign.example/v1", Kind: kind, Name: "raw"},
				),
			},
		)
	}
	cases = append(
		cases,
		struct{ name, yaml string }{
			"explicit core flux kind",
			manifesttest.YAML(
				&metav1.PartialObjectMetadata{
					APIVersion: corev1.SchemeGroupVersion.String(),
					Kind:       kustomizev1.KustomizationKind,
					Name:       "raw",
				},
			),
		},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			doc := mustYAML(t, tc.yaml)
			delete(doc["metadata"].(map[string]any), "namespace")
			before := DeepCopyMap(doc)
			parsed, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: "apps"})
			obj, authoritative, changed := parsed.Object, parsed.Document, parsed.Changed
			assert.FatalIf(t, err != nil, "ParseDoc: %v", err)
			info := KindOf(obj)
			assert.FatalIf(
				t,
				info.Tracked || info.Runnable || info.Status || info.Discovery || info.Test,
				"got %T, want *RawObject",
				obj,
			)
			assert.Equal(t, obj.Named().Namespace, "apps")
			assert.Equal(t, obj.Named().Group, apiGroup(DocAPIVersion(doc)))
			assert.Equal(t, changed, true)
			assert.Diff(t, doc, before)
			before["metadata"].(map[string]any)["namespace"] = "apps"
			assert.Diff(t, authoritative, before)
			raw := obj.(*RawObject)
			assert.ErrorIf(
				t,
				raw.Kind != DocKind(mustYAML(t, tc.yaml)) || raw.Name == "",
				"RawObject lost identity: %+v",
				raw,
			)
		})
	}
}

type testParseDocDispatchCaseInputs struct {
	tc *struct {
		name    string
		yaml    string
		kind    string
		cluster bool
	}
	ns *struct {
		authored string
		fallback string
	}
}

func testParseDocDispatchCase(t *testing.T, testCaseInput *testParseDocDispatchCaseInputs) {
	t.Helper()

	doc := mustYAML(t, testCaseInput.tc.yaml)
	md := doc["metadata"].(map[string]any)
	delete(md, "namespace")
	if testCaseInput.ns.authored != "" {
		md["namespace"] = testCaseInput.ns.authored
	}
	before := DeepCopyMap(doc)
	parsed2, err := ParseDoc(
		doc,
		ParseDocOptions{DefaultNamespace: testCaseInput.ns.fallback},
	)
	obj, authoritative, changed := parsed2.Object, parsed2.Document, parsed2.Changed
	assert.NoError(t, err)
	want := testCaseInput.ns.authored
	if want == "" && !testCaseInput.tc.cluster {
		want = testCaseInput.ns.fallback
	}
	assert.Equal(t, obj.Named().Kind, testCaseInput.tc.kind)
	assert.Equal(t, obj.Named().Group, apiGroup(DocAPIVersion(doc)))
	assert.Equal(t, obj.Named().Namespace, want)
	defaulted := testCaseInput.ns.authored == "" && want != ""
	assert.Equal(t, changed, defaulted)
	assert.Diff(t, doc, before)
	if defaulted {
		before["metadata"].(map[string]any)["namespace"] = want
	}
	assert.Diff(t, authoritative, before)
	parsed3, err := ParseDoc(
		authoritative,
		ParseDocOptions{DefaultNamespace: testCaseInput.ns.fallback},
	)
	replayed, replayDoc, replayChanged := parsed3.Object, parsed3.Document, parsed3.Changed
	assert.NoError(t, err)
	assert.Equal(t, replayed.Named(), obj.Named())
	assert.Equal(t, replayChanged, false)
	assert.Diff(t, replayDoc, authoritative)
	if raw, ok := obj.(*RawObject); ok {
		info := KindOf(raw)
		assert.Equal(t, info.Group, apiGroup(DocAPIVersion(doc)))
		assert.Equal(t, info.Tracked || info.Runnable || info.Status || info.Discovery || info.Test, false)
		spec, _ := doc["spec"].(map[string]any)
		assert.Diff(t, raw.Spec, spec)
	}
}
