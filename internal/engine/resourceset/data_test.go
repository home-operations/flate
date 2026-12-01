package resourceset_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestApplyDataOperations_CopyAndChecksum(t *testing.T) {
	t.Parallel()
	shared := map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "shared", "namespace": "sources"},
		"data":       map[string]any{"bin": "shadowed", "text": "value"},
		"binaryData": map[string]any{"bin": "AQI="},
	}
	sourceSecret := map[string]any{
		"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "shared", "namespace": "sources"},
		"data":       map[string]any{"KEY": "YmFzZQ==", "OTHER": "w6k=", "key": "/w=="},
		"stringData": map[string]any{"KEY": "overlay"},
		"type":       "example.test/custom",
	}
	deferred := map[string]any{fluxopv1.ConvertKubeConfigFromAnnotation: "sources/managed"}
	mixed := map[string]any{
		fluxopv1.ChecksumFromAnnotation: " ConfigMap/apps/copied , Secret/apps/late, ,ConfigMap/apps/copied ",
	}
	reversed := map[string]any{
		fluxopv1.ChecksumFromAnnotation: "Secret/apps/late,ConfigMap/apps/copied,ConfigMap/apps/copied",
	}
	readable := map[string]any{fluxopv1.ChecksumFromAnnotation: "ConfigMap/apps/copied"}
	unavailable := map[string]any{
		fluxopv1.ChecksumFromAnnotation: "ConfigMap/apps/deferred,ConfigMap/apps/copied,ConfigMap/apps/deferred",
		fluxopv1.ChecksumAnnotation:     "stale",
	}
	empty := map[string]any{fluxopv1.ChecksumFromAnnotation: " , , "}
	unrelated := map[string]any{fluxopv1.ChecksumFromAnnotation: "bad input"}
	copyAnnotation := map[string]any{fluxopv1.CopyFromAnnotation: "sources/shared", "keep": "annotation"}
	copiedConfigMap := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"namespace":   "apps",
			"name":        "copied",
			"annotations": copyAnnotation,
			"labels":      map[string]any{"keep": "label"},
		},
		"data":       map[string]any{"stale": "text"},
		"binaryData": map[string]any{"stale": "AA=="},
	}
	copiedSecret := map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":   map[string]any{"namespace": "apps", "name": "copied-secret", "annotations": copyAnnotation},
		"data":       map[string]any{"keep": "AA==", "key": "AA=="},
		"stringData": map[string]any{"key": "stale"},
	}
	docs := []map[string]any{
		{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   map[string]any{"annotations": mixed},
			"spec": map[string]any{
				"template": map[string]any{"metadata": map[string]any{"annotations": reversed}},
			},
			"list":        []any{map[string]any{"metadata": map[string]any{"annotations": readable}}},
			"annotations": unrelated,
		},
		{"metadata": map[string]any{"annotations": unavailable}},
		{"metadata": map[string]any{"annotations": empty}},
		{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]any{"namespace": "apps", "name": "deferred", "annotations": deferred},
		},
		copiedConfigMap,
		copiedSecret,
		{
			"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"namespace": "apps", "name": "late"},
			"stringData": map[string]any{"key": "first"},
		},
		{
			"apiVersion": "example.test/v1",
			"kind":       "Secret",
			"metadata":   map[string]any{"namespace": "apps", "name": "late"},
			"data": map[string]any{
				"key": "YmFzZQ==",
			},
			"stringData": map[string]any{"key": "overlaid"},
			"type":       []any{"ignored"},
		},
	}
	operations, err := resourcesetinput.CollectDataOperations(
		len(docs),
		func(i int) map[string]any { return docs[i] },
		false,
	)
	assert.NoError(t, err)
	external := make(map[resourcesetinput.ResourceKey]*values.SourceData)
	for _, doc := range []map[string]any{shared, sourceSecret} {
		id := resourcesetinput.Key(doc)
		parsed, parseErr := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
		assert.NoError(t, parseErr)
		data, readErr := values.ReadSourceData(id, parsed.Object.(manifest.Data))
		assert.NoError(t, readErr)
		external[id] = data
	}
	omitted, err := resourceset.ApplyDataOperations(docs, &operations, external)
	assert.NoError(t, err)
	assert.Diff(t, slices.Collect(operations.External()), []resourcesetinput.ResourceKey{
		{Kind: "ConfigMap", Namespace: "sources", Name: "shared"},
		{Kind: "Secret", Namespace: "sources", Name: "shared"},
	})
	assert.Diff(t, omitted, []resourcesetinput.ResourceKey{{Kind: "ConfigMap", Namespace: "apps", Name: "deferred"}})
	assert.Diff(t, copiedConfigMap["data"], shared["data"])
	assert.Diff(t, copiedConfigMap["binaryData"], shared["binaryData"])
	assert.Diff(
		t,
		copiedSecret["data"],
		map[string]any{"KEY": "YmFzZQ==", "OTHER": "w6k=", "keep": "AA==", "key": "/w=="},
	)
	assert.Diff(t, copiedSecret["stringData"], map[string]any{"KEY": "overlay"})
	assert.Diff(t, copiedSecret["type"], sourceSecret["type"])
	object := unstructured.Unstructured{Object: copiedConfigMap}
	assert.Equal(t, object.GetLabels()["keep"], "label")
	assert.Equal(t, object.GetAnnotations()["keep"], "annotation")
	assert.Equal(t, object.GetAnnotations()[fluxopv1.CopyFromAnnotation], "sources/shared")
	assert.Equal(
		t,
		mixed[fluxopv1.ChecksumAnnotation],
		"sha256:a68f6bc268d0b89a0112b0894b4225552444dc21cc2374a1d52975cee03fe412",
	)
	assert.Equal(
		t,
		reversed[fluxopv1.ChecksumAnnotation],
		"sha256:46ce6accc3e524a53567e48112d14cb0a8345985681c9a4aee11ed6cc313a113",
	)
	assert.Equal(
		t,
		readable[fluxopv1.ChecksumAnnotation],
		"sha256:f33753b59e741f11b8340365df780c9373eb13cb8d696f52a50edb418bb87951",
	)
	assert.Equal(
		t,
		empty[fluxopv1.ChecksumAnnotation],
		"sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	)
	assert.Equal(t, unavailable[fluxopv1.ChecksumAnnotation], nil)
	assert.Equal(t, unrelated[fluxopv1.ChecksumAnnotation], nil)

	t.Run("malformed destination data", func(t *testing.T) {
		t.Parallel()
		target := map[string]any{
			"apiVersion": "v1", "kind": "Secret",
			"metadata": map[string]any{"namespace": "apps", "name": "malformed", "annotations": copyAnnotation},
			"data":     "scalar",
		}
		operations, err := resourcesetinput.CollectDataOperations(
			1,
			func(int) map[string]any { return target },
			false,
		)
		assert.NoError(t, err)
		_, err = resourceset.ApplyDataOperations([]map[string]any{target}, &operations, external)
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	})
}

func TestApplyDataOperations_SecretType(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		target any
		want   string
	}{
		{name: "default", want: "Opaque"},
		{name: "explicit", target: "example.test/explicit", want: "example.test/explicit"},
		{name: "invalid", target: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &manifest.Secret{Name: "empty", Namespace: "sources"}
			id := resourcesetinput.ResourceKey{Kind: "Secret", Namespace: input.Namespace, Name: input.Name}
			target := map[string]any{
				"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"annotations": map[string]any{
					fluxopv1.CopyFromAnnotation: "sources/empty",
				}},
			}
			if tc.target != nil {
				target["type"] = tc.target
			}
			docs := []map[string]any{target}
			operations, err := resourcesetinput.CollectDataOperations(
				len(docs),
				func(i int) map[string]any { return docs[i] },
				false,
			)
			assert.NoError(t, err)
			source, err := values.ReadSourceData(id, input)
			assert.NoError(t, err)
			_, err = resourceset.ApplyDataOperations(
				docs,
				&operations,
				map[resourcesetinput.ResourceKey]*values.SourceData{id: source},
			)
			if tc.want == "" {
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, target["type"], tc.want)
			assert.Diff(t, target["stringData"], map[string]any{})
		})
	}
}

func TestApplyDataOperations_InvalidBase64UnderOverlay(t *testing.T) {
	t.Parallel()
	docs := []map[string]any{
		{
			"metadata": map[string]any{
				"annotations": map[string]any{fluxopv1.ChecksumFromAnnotation: "Secret/apps/broken"},
			},
		},
		{
			"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "broken", "namespace": "apps"},
			"data": map[string]any{"key": "!"}, "stringData": map[string]any{"key": "clear"},
		},
	}
	operations, err := resourcesetinput.CollectDataOperations(
		len(docs),
		func(i int) map[string]any { return docs[i] },
		false,
	)
	assert.NoError(t, err)
	_, err = resourceset.ApplyDataOperations(docs, &operations, nil)
	assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "got %v, want classified input error", err)
	assert.Equal(t, strings.Contains(err.Error(), `failed to decode base64 in Secret/apps/broken data["key"]`), true)
}
