package image

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"
)

func BenchmarkExtract_MixedFields(b *testing.B) {
	pod := corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "app", Image: "ghcr.io/demo/app:v1", Env: []corev1.EnvVar{
				{Name: "ADDRESS", Value: "127.0.0.1:9234"},
				{Name: "TAG", Value: "0.10.12@sha256:5338b99662e2e15048b4e14b49e17279d384970fdcb3c29169f509f806f49cbe"},
			}},
			{Name: "sidecar", Image: "nginx"},
			{Name: "duplicate", Image: "ghcr.io/demo/app:v1"},
		},
		InitContainers: []corev1.Container{{Name: "init", Image: "ghcr.io/demo/init:v1"}},
		EphemeralContainers: []corev1.EphemeralContainer{
			{Name: "debug", Image: "busybox:1.36"},
		},
	}
	doc := manifesttest.Document(&appsv1.Deployment{
		Name:      "app",
		Namespace: "apps",
		Annotations: map[string]string{
			"record":  "apiserver_request:burnrate1d",
			"address": "0.0.0.0:80",
			"other":   "ghcr.io/demo/config:v1",
		},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: pod}},
	})
	spec := doc["spec"].(map[string]any)
	spec["sidecarImage"] = "busybox"
	spec["imageName"] = "ghcr.io/demo/declared:v1"
	b.ReportAllocs()
	for b.Loop() {
		Extract(doc)
	}
}
