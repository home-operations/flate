package resourceset_test

import (
	"testing"

	appsv1beta2 "k8s.io/api/apps/v1beta2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_GroupDedup(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name:      "group",
		Namespace: "default",
		Inputs:    []fluxopv1.ResourceSetInput{{}},
		Resources: []*apix.JSON{
			manifesttest.JSON(&appsv1.Deployment{Name: "shared"}),
			manifesttest.JSON(&appsv1.StatefulSet{Name: "shared"}),
			manifesttest.JSON(&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Widget"}),
			manifesttest.JSON(&metav1.PartialObjectMetadata{APIVersion: "other.test/v1", Kind: "Widget"}),
			manifesttest.JSON(
				&metav1.PartialObjectMetadata{APIVersion: corev1.SchemeGroupVersion.String(), Name: "kindless"},
			),
			manifesttest.JSON(&appsv1.Deployment{Name: "shared", Namespace: "a"}),
			manifesttest.JSON(&appsv1.Deployment{Name: "shared", Namespace: "b"}),
			manifesttest.JSON(&appsv1.Deployment{Name: "other"}),
			manifesttest.JSON(map[string]map[string]string{"data": {"value": "zero"}}),
			manifesttest.JSON(map[string]string{}),
		},
		ResourcesTemplate: manifesttest.Manifests(
			&appsv1beta2.Deployment{Name: "shared"},
			&metav1.PartialObjectMetadata{APIVersion: "other.example/v1", Kind: "Deployment", Name: "shared"},
			&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Deployment"},
			&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Name: "incomplete"},
		),
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.NoError(t, err)
	assert.FatalIf(t, len(docs) != 10, "docs = %d, want 10", len(docs))
	assert.Diff(
		t,
		[]string{manifest.DocAPIVersion(docs[0].Document), manifest.DocAPIVersion(docs[len(docs)-1].Document)},
		[]string{appsv1.SchemeGroupVersion.String(), "other.example/v1"},
	)
	malformed := manifesttest.Document(
		&metav1.PartialObjectMetadata{
			APIVersion: "example.io/v1/extra",
			Kind:       "Deployment",
			Name:       "shared",
			Namespace:  "default",
		},
	)
	assert.Equal(t, manifest.DocIdentity(malformed).Group, "example.io")
	assert.Equal(
		t,
		resourcesetinput.Key(malformed),
		resourcesetinput.ResourceKey{Kind: "Deployment", Namespace: "default", Name: "shared"},
	)
}

func TestRender_NoInputJSONBypassesExclusionAndDedup(t *testing.T) {
	t.Parallel()
	raw := manifesttest.JSON(
		&corev1.ConfigMap{
			Name:        "static",
			Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": "disabled"},
		},
	)
	rs := &manifest.ResourceSet{
		Name:      "static",
		Namespace: "default",
		Resources: []*apix.JSON{raw, raw},
		ResourcesTemplate: manifesttest.Manifests(
			manifesttest.ConfigMap("", "static", nil),
			&corev1.ConfigMap{
				Name:        "excluded",
				Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": "disabled"},
			},
		),
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.NoError(t, err)
	assert.FatalIf(t, len(docs) != 2, "docs = %d, want 2 JSON duplicates", len(docs))
	for _, doc := range docs {
		assert.FatalIf(
			t,
			doc.Document["metadata"].(map[string]any)["annotations"].(map[string]any)[fluxopv1.ReconcileAnnotation] != fluxopv1.DisabledValue,
			"wrong resource: %v",
			doc,
		)
	}
}
