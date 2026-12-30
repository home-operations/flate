package application_test

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/core/application"
)

func BenchmarkContains_Workload(b *testing.B) {
	content := []byte(
		manifesttest.Manifests(
			&appsv1.Deployment{
				Name:      "web",
				Namespace: "apps",
				Labels:    map[string]string{"app.kubernetes.io/name": "web"},
				Spec: appsv1.DeploymentSpec{
					Replicas: new(int32(2)),
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "web"}},
					Template: corev1.PodTemplateSpec{
						Labels: map[string]string{"app.kubernetes.io/name": "web"},
						Spec: corev1.PodSpec{
							ServiceAccountName: "web",
							SecurityContext: &corev1.PodSecurityContext{
								RunAsNonRoot: new(true),
								RunAsUser:    new(int64(1000)),
								RunAsGroup:   new(int64(1000)),
								FSGroup:      new(int64(1000)),
							},
							Containers: []corev1.Container{
								{
									Name:  "web",
									Image: "ghcr.io/example/web:1.0.0",
									Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
									EnvFrom: []corev1.EnvFromSource{
										{ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "web-config"}},
										{SecretRef: &corev1.SecretEnvSource{Name: "web-secrets"}},
									},
									ReadinessProbe: &corev1.Probe{
										HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromString("http")},
									},
									LivenessProbe: &corev1.Probe{
										HTTPGet: &corev1.HTTPGetAction{
											Path: "/health",
											Port: intstr.FromString("http"),
										},
									},
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{ //nolint:exhaustive // This workload requests CPU and memory.
											corev1.ResourceCPU:    resource.MustParse("100m"),
											corev1.ResourceMemory: resource.MustParse("128Mi"),
										},
										Limits: corev1.ResourceList{ //nolint:exhaustive // Only memory is capped.
											corev1.ResourceMemory: resource.MustParse("256Mi"),
										},
									},
									SecurityContext: &corev1.SecurityContext{
										AllowPrivilegeEscalation: new(false),
										ReadOnlyRootFilesystem:   new(true),
										Capabilities: &corev1.Capabilities{
											Drop: []corev1.Capability{"ALL"},
										},
									},
									VolumeMounts: []corev1.VolumeMount{{Name: "tmp", MountPath: "/tmp"}},
								},
							},
							Volumes: []corev1.Volume{
								{Name: "tmp", EmptyDir: &corev1.EmptyDirVolumeSource{}},
							},
						},
					},
				},
			},
		),
	)
	b.ReportAllocs()
	b.SetBytes(int64(len(content)))
	for b.Loop() {
		if application.Contains(content) {
			b.Fatal("workload cannot produce an entry application")
		}
	}
}
