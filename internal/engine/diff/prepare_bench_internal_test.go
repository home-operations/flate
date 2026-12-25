package diff

import (
	"fmt"
	"strconv"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/testutil"
)

// BenchmarkNormalizeDocs measures normalizeDocs against a 100-doc set
// with 5 strip attrs — the pre-diff sanitization pass that pulls
// chart-bump noise (helm.sh/chart, checksum/config, …) out of every
// resource's metadata and redacts ConfigMap.binaryData before dyff
// sees them. The corpus carries no binaryData, so this exercises the
// strip path plus the docsContainBinaryData short-circuit walk.
func BenchmarkNormalizeDocs(b *testing.B) {
	const n = 100
	docs := make([]Doc, 0, n)
	for i := range n {
		deployment := manifesttest.Document(&appsv1.Deployment{
			Annotations: map[string]string{
				"checksum/config":                   strconv.Itoa(i * 31),
				"deployment.kubernetes.io/revision": "1",
			},
			Labels: map[string]string{
				"app":                    fmt.Sprintf("app-%d", i),
				"app.kubernetes.io/name": fmt.Sprintf("app-%d", i),
				"helm.sh/chart":          fmt.Sprintf("chart-%d", i),
			},
			Name:      fmt.Sprintf("app-%d", i),
			Namespace: "default",
			Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{
					Annotations: map[string]string{"checksum/config": strconv.Itoa(i * 31)},
					Labels: map[string]string{
						"app":           fmt.Sprintf("app-%d", i),
						"helm.sh/chart": fmt.Sprintf("chart-%d", i),
					},
				},
			},
		})
		delete(deployment, "status")
		unstructured.RemoveNestedField(deployment, "spec", "selector")
		unstructured.RemoveNestedField(deployment, "spec", "strategy")
		unstructured.RemoveNestedField(deployment, "spec", "template", "spec")
		docs = append(docs, Doc{
			Manifest: deployment,
			Parent:   Parent{NamedResource: testutil.HelmReleaseID("default", fmt.Sprintf("hr-%d", i))},
		})
	}
	attrs := []string{
		"helm.sh/chart",
		"checksum/config",
		"deployment.kubernetes.io/revision",
		"control-plane.alpha.kubernetes.io/leader",
		"meta.helm.sh/release-name",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = normalizeDocs(docs, attrs, nil, nil)
	}
}
