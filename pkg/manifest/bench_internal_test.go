package manifest

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"k8s.io/apimachinery/pkg/runtime"

	appsv1 "k8s.io/api/apps/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"
)

// BenchmarkDecodeDocs_LargeFile measures DecodeDocs against a 50-doc
// multi-document YAML stream — the typical size of a chart-rendered
// or List-bundled file the loader hands to the manifest parser. Each
// iteration releases the docs back to the internal pool to model the
// loader's parseFile → ReleaseDoc lifecycle.
func BenchmarkDecodeDocs_LargeFile(b *testing.B) {
	var buf bytes.Buffer
	for i := range 50 {
		if i > 0 {
			buf.WriteString("---\n")
		}
		fmt.Fprint(
			&buf,
			manifesttest.YAML(
				manifesttest.ConfigMap(
					"ns",
					"cm-"+strconv.Itoa(i),
					map[string]string{
						"key-" + strconv.Itoa(i): "value-" + strconv.Itoa(i),
						"count":                  strconv.Itoa(i),
						"enabled":                "true",
					},
				),
			),
		)
	}
	data := buf.Bytes()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		docs, err := DecodeDocs(bytes.NewReader(data), IncidentalDocuments)
		if err != nil {
			b.Fatalf("DecodeDocs: %v", err)
		}
		if len(docs) != 50 {
			b.Fatalf("expected 50 docs, got %d", len(docs))
		}
		for _, d := range docs {
			ReleaseDoc(d.Document)
		}
	}
}

// renderDocsBlob builds a 50-doc multi-document YAML stream resembling
// a chart render that a controller retains on its artifact.
func renderDocsBlob() []byte {
	var buf bytes.Buffer
	for i := range 50 {
		if i > 0 {
			buf.WriteString("---\n")
		}
		deployment := manifesttest.Document(&appsv1.Deployment{
			Name:      "app-" + strconv.Itoa(i),
			Namespace: "ns",
			Labels:    map[string]string{"app.kubernetes.io/name": "app-" + strconv.Itoa(i)},
			Spec: appsv1.DeploymentSpec{
				Replicas: new(int32(i)),
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app.kubernetes.io/name": "app-" + strconv.Itoa(i)},
				},
				Template: corev1.PodTemplateSpec{
					Labels: map[string]string{"app.kubernetes.io/name": "app-" + strconv.Itoa(i)},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name:  "main",
								Image: "registry.example.com/app:" + strconv.Itoa(i),
								Env:   []corev1.EnvVar{{Name: "FOO", Value: "bar-" + strconv.Itoa(i)}},
							},
						},
					},
				},
			},
		})
		delete(deployment, "status")
		unstructured.RemoveNestedField(deployment, "spec", "strategy")
		containers, _, _ := unstructured.NestedFieldNoCopy(deployment, "spec", "template", "spec", "containers")
		delete(containers.([]any)[0].(map[string]any), "resources")
		buf.WriteString(manifesttest.YAML(deployment))
	}
	return buf.Bytes()
}

// BenchmarkArtifactRetain_Current models the production controller path:
// SplitDocs then retain the slice on the artifact WITHOUT releasing the
// pooled maps (they are owned by the artifact for the run's lifetime).
//
// BenchmarkArtifactRetain_DeepCopyRelease models the audit's proposed
// "fix" — deep-copy each retained doc into a fresh non-pooled map, then
// release the pooled originals so the pool can reuse them. The pair
// proves the fix is net-NEGATIVE: returning the pooled map for reuse
// can at best save one 16-bucket alloc per doc, while the deep copy
// allocates the entire nested tree per doc. So flate keeps the docs
// straight off the pool (drawing from it still skips the initial map
// alloc; retaining them is correct, not a leak). See io.go.
func BenchmarkArtifactRetain_Current(b *testing.B) {
	data := renderDocsBlob()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		docs, err := DecodeDocs(bytes.NewReader(data), RequiredDocuments)
		if err != nil {
			b.Fatalf("SplitDocs: %v", err)
		}
		_ = docs // retained on the artifact; not released
	}
}

func BenchmarkArtifactRetain_DeepCopyRelease(b *testing.B) {
	data := renderDocsBlob()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		docs, err := DecodeDocs(bytes.NewReader(data), RequiredDocuments)
		if err != nil {
			b.Fatalf("SplitDocs: %v", err)
		}
		retained := make([]map[string]any, len(docs))
		for i, d := range docs {
			retained[i] = DeepCopyMap(d.Document) // break the pool alias
			ReleaseDoc(d.Document)                // return the original for reuse
		}
		_ = retained
	}
}

// BenchmarkParseDoc_Kustomization measures ParseDoc dispatch + the
// kustomize-controller typed decode for a Flux Kustomization document.
func BenchmarkParseDoc_Kustomization(b *testing.B) {
	apps := manifesttest.KustomizationFrom(
		"flux-system",
		"apps",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	apps.Spec.DependsOn = []fluxmeta.DependencyReference{{Name: "cluster-config", Namespace: "flux-system"}}
	apps.Spec.Interval.Duration = 10 * time.Minute
	apps.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"CLUSTER_NAME": "home"},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "cluster-settings"}},
	}
	apps.Spec.Prune = true
	doc := manifesttest.Document(apps)
	delete(doc, "status")
	opts := defaultParseDocOptions()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ParseDoc(doc, opts); err != nil {
			b.Fatalf("ParseDoc: %v", err)
		}
	}
}

// BenchmarkParseDoc_HelmRelease measures the HelmRelease typed-decode
// path. Includes spec.chart, spec.install, spec.upgrade, and spec.values.
func BenchmarkParseDoc_HelmRelease(b *testing.B) {
	doc := mustDecodeSingle(
		b,
		manifesttest.YAML(
			&helmv2.HelmRelease{
				Name:      "app-template",
				Namespace: "default",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: 15 * time.Minute},
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart:   "app-template",
							Version: "3.5.1",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind:      sourcev1.HelmRepositoryKind,
								Name:      "bjw-s",
								Namespace: "flux-system",
							},
						},
					},
					Install: &helmv2.Install{
						CRDs:        "CreateReplace",
						Remediation: &helmv2.InstallRemediation{Retries: 3},
					},
					Upgrade: &helmv2.Upgrade{
						CleanupOnFail: true,
						Remediation: &helmv2.UpgradeRemediation{
							Strategy: new(helmv2.RollbackRemediationStrategy),
							Retries:  3,
						},
					},
					Values: manifesttest.JSON(
						map[string]any{
							"controllers": map[string]any{
								"main": map[string]any{
									"replicas": 2,
									"containers": map[string]any{
										"main": map[string]any{
											"image": map[string]any{"repository": "nginx", "tag": "latest"},
											"env":   map[string]any{"TZ": "UTC"},
											"resources": map[string]any{
												"requests": map[string]any{"cpu": "10m", "memory": "64Mi"},
												"limits":   map[string]any{"memory": "256Mi"},
											},
										},
									},
								},
							},
						},
					),
				},
			},
		),
	)
	opts := defaultParseDocOptions()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ParseDoc(doc, opts); err != nil {
			b.Fatalf("ParseDoc: %v", err)
		}
	}
}

// BenchmarkParseDoc_GitRepository measures the source-controller
// typed-decode path for a GitRepository CR.
func BenchmarkParseDoc_GitRepository(b *testing.B) {
	doc := manifesttest.Document(&sourcev1.GitRepository{
		Name:      "flux-system",
		Namespace: "flux-system",
		Spec: sourcev1.GitRepositorySpec{
			Interval:  metav1.Duration{Duration: 10 * time.Minute},
			URL:       "https://github.com/example/k8s-gitops",
			Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
			Ignore:    new("/*\n!/apps\n!/clusters\n"),
			SecretRef: &fluxmeta.LocalObjectReference{Name: "flux-system"},
		},
	})
	delete(doc, "status")
	opts := defaultParseDocOptions()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ParseDoc(doc, opts); err != nil {
			b.Fatalf("ParseDoc: %v", err)
		}
	}
}

// BenchmarkParseDoc_ConfigMap measures the core/v1 ConfigMap fast path.
// The bag of `data` entries dominates the parse cost.
func BenchmarkParseDoc_ConfigMap(b *testing.B) {
	data := map[string]string{}
	for i := range 20 {
		data[fmt.Sprintf("key-%d", i)] = fmt.Sprintf("value-%d", i)
	}
	doc := manifesttest.Document(manifesttest.ConfigMap("flux-system", "cluster-settings", data))
	opts := defaultParseDocOptions()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ParseDoc(doc, opts); err != nil {
			b.Fatalf("ParseDoc: %v", err)
		}
	}
}

// BenchmarkParseDoc_Secret measures the core/v1 Secret parse — the
// `data` + `stringData` walk plus the wipe-cleartext placeholder
// pass.
func BenchmarkParseDoc_Secret(b *testing.B) {
	data := map[string][]byte{}
	for i := range 8 {
		data[fmt.Sprintf("key-%d", i)] = []byte("test")
	}
	doc := manifesttest.Document(
		&corev1.Secret{Name: "app-secrets", Namespace: "default", Type: corev1.SecretTypeOpaque, Data: data},
	)
	opts := defaultParseDocOptions()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := ParseDoc(doc, opts); err != nil {
			b.Fatalf("ParseDoc: %v", err)
		}
	}
}

func BenchmarkParseDoc_ConfigMapAndStringData(b *testing.B) {
	for _, kind := range []string{KindConfigMap, KindSecret} {
		b.Run(kind, func(b *testing.B) {
			values := map[string]string{
				"HOST": "service.cluster.example.com",
				"URL":  "https://service.cluster.example.com/path?key=value",
				"HEX":  strings.Repeat("0123456789abcdef", 4),
				"TEXT": strings.Repeat("line of text\n", 30),
				"PEM": "-----BEGIN CERTIFICATE-----\n" + strings.Repeat(
					"abcdefgh",
					200,
				) + "\n-----END CERTIFICATE-----",
			}
			var object runtime.Object = manifesttest.ConfigMap("ns", "vars", values)
			if kind == KindSecret {
				object = &corev1.Secret{Namespace: "ns", Name: "vars", StringData: values}
			}
			doc := manifesttest.Document(object)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: ""}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// mustDecodeSingle parses a single-document YAML literal into a map.
// Lives in the bench file so the production parse path uses the same
// DecodeDocs entry the loader does — only the per-iteration cost in
// the benchmark loop is measured.
func mustDecodeSingle(b *testing.B, body string) map[string]any {
	b.Helper()
	docs, err := splitDocMaps([]byte(body))
	if err != nil {
		b.Fatalf("SplitDocs: %v\n%s", err, body)
	}
	if len(docs) != 1 {
		b.Fatalf("expected 1 doc, got %d", len(docs))
	}
	return docs[0]
}
