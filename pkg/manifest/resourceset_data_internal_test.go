package manifest

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestResourceSet_DataAnnotationMetadata(t *testing.T) {
	t.Parallel()
	const finalizer = "source.extensions.fluxcd.io/externalFinalizer"
	delegated := &corev1.Namespace{
		Name:        "delegated",
		Annotations: map[string]string{finalizer: "keep", fluxopv1.ChecksumFromAnnotation: "Secret/sources/authored"},
	}
	without := &corev1.Namespace{Name: "delegated-no-checksum", Annotations: map[string]string{finalizer: "keep"}}
	ordinary := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&corev1.Namespace{
				Name:        "ordinary",
				Annotations: map[string]string{fluxopv1.ChecksumFromAnnotation: "Secret/sources/replaced"},
			},
		),
	}
	assert.NoError(
		t,
		unstructured.SetNestedStringSlice(ordinary.Object, []string{"value"}, "metadata", "annotations", "malformed"),
	)
	template := manifesttest.Manifests(delegated, without, ordinary)
	rs := &ResourceSet{
		Name: "consumer", Namespace: "apps",
		ResourcesTemplate: template,
		CommonMetadata: &fluxopv1.CommonMetadata{
			Annotations: map[string]string{fluxopv1.ChecksumFromAnnotation: "ConfigMap/sources/common"},
		},
	}
	projection, _ := ProjectProducer(rs, nil)
	var inputs []NamedResource
	for _, input := range projection.Inputs {
		if input.Reference.Use == resourcesetinput.DataUse {
			inputs = append(inputs, input.Reference.NamedResource)
		}
	}
	assert.Diff(t, inputs, []NamedResource{
		{Kind: KindSecret, Namespace: "sources", Name: "authored"},
		{Kind: KindConfigMap, Namespace: "sources", Name: "common"},
	})
	docs, err := resourcesetinput.Build(&rs.ResourceSetSpec, nil, false)
	assert.NoError(t, err)
	occurrences := make([]DocOccurrence, len(docs))
	for i, doc := range docs {
		occurrences[i] = DocOccurrence{Document: doc, Ordinal: i}
	}
	rs.EmissionPolicy().Stamp(occurrences)
	for i, want := range []string{"Secret/sources/authored", "", "ConfigMap/sources/common"} {
		object := unstructured.Unstructured{Object: docs[i]}
		assert.Equal(t, object.GetAnnotations()[fluxopv1.ChecksumFromAnnotation], want)
	}
}

func TestConfigMap_BinaryDataSnapshotAndSupply(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	repository, err := parseConfigMap(map[string]any{
		"metadata":   map[string]any{"name": "input"},
		"binaryData": map[string]any{"encrypted": cipher, "kept": "AA=="},
		"data":       map[string]any{"encrypted": "text"},
	})
	assert.NoError(t, err)
	textOnly := &ConfigMap{Name: "input", Data: map[string]any{"encrypted": "replacement"}}
	result := repository.WithSupplied(textOnly)
	assert.Diff(t, result.Data.Snapshot()["binaryData"], map[string]any{"encrypted": cipher, "kept": "AA=="})
	supplied, err := parseConfigMap(map[string]any{
		"metadata":   map[string]any{"name": "input"},
		"binaryData": map[string]any{"encrypted": "AQI=", "kept": "AwQ=", "extra": "BQY="},
	})
	assert.NoError(t, err)
	result = repository.WithSupplied(supplied)
	doc := result.Data.Snapshot()
	assert.Diff(t, doc["binaryData"], map[string]any{"encrypted": "AQI=", "kept": "AA==", "extra": "BQY="})
	assert.Diff(t, result.Overridden, []string{"kept"})
	text, err := result.Data.Value("encrypted")
	assert.NoError(t, err)
	assert.Equal(t, text.Value, "text")
	binaryOnly, err := result.Data.Value("extra")
	assert.NoError(t, err)
	assert.Equal(t, binaryOnly.Found, false)
	doc["binaryData"].(map[string]any)["encrypted"] = "AA=="
	assert.Diff(
		t,
		result.Data.Snapshot()["binaryData"],
		map[string]any{"encrypted": "AQI=", "kept": "AA==", "extra": "BQY="},
	)
}

func TestResourceSet_DataAnnotationDraft(t *testing.T) {
	t.Parallel()
	rs := &ResourceSet{
		Name:       "consumer",
		Namespace:  "apps",
		InputsFrom: []fluxopv1.InputProviderReference{{Name: "provider"}},
		ResourcesTemplate: manifesttest.Manifests(
			&corev1.ConfigMap{
				Name: "output",
				Annotations: map[string]string{
					"fluxcd.controlplane.io/copyFrom": "sources/<< inputs.name >>",
					"<< inputs.annotation >>":         "value",
				},
			},
			&appsv1.Deployment{
				Name: "workload",
				Spec: appsv1.DeploymentSpec{
					Template: corev1.PodTemplateSpec{
						Annotations: map[string]string{"fluxcd.controlplane.io/checksumFrom": "Secret/sources/shared"},
					},
				},
			},
		),
	}
	projection, _ := ProjectProducer(rs, nil)
	var found []TemplateInput
	for _, input := range projection.Inputs {
		if input.Reference.Use == resourcesetinput.DataUse {
			found = append(found, input)
		}
	}
	assert.FatalIf(t, len(found) != 3, "data annotation inputs = %+v", found)
	assert.Equal(t, found[0].Reader, rs.Named())
	assert.Equal(t, found[0].Reference.Kind, KindConfigMap)
	assert.Equal(t, found[0].Reference.Namespace, "sources")
	assert.Equal(t, found[0].UnresolvedPath, true)
	assert.Equal(
		t,
		found[1].Reference.NamedResource,
		NamedResource{Kind: KindSecret, Namespace: "sources", Name: "shared"},
	)
	assert.Equal(t, found[1].UnresolvedPath, false)
	assert.Equal(t, found[2].Reference.NamedResource, NamedResource{})
	assert.Equal(t, found[2].UnresolvedPath, true)
}
