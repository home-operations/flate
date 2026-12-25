package manifest

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestRenderDocument_SequentialClone(t *testing.T) {
	t.Parallel()
	ks, err := parseKustomization(manifesttest.Document(manifesttest.Kustomization("", "apps", "./p0")))
	assert.NoError(t, err)
	first, err := ks.RenderDocument()
	assert.NoError(t, err)
	snapshot := DeepCopyMap(first)
	clone := ks.Clone()
	clone.Path = "./p1"
	second, err := clone.RenderDocument()
	assert.NoError(t, err)
	assert.Equal(t, second["spec"].(map[string]any)["path"], any("./p1"))
	assert.Diff(t, first, snapshot)
	repeated, err := ks.RenderDocument()
	assert.NoError(t, err)
	assert.Diff(t, repeated, snapshot)
}

//nolint:paralleltest // This test replaces the process-wide kustomizationEncoders pool.
func TestRenderDocument_BufferOwnership(t *testing.T) {
	factory := kustomizationEncoders.New
	t.Cleanup(func() { kustomizationEncoders = sync.Pool{New: factory} })
	var encoder *kustomizationEncoder
	kustomizationEncoders = sync.Pool{New: func() any {
		encoder = factory().(*kustomizationEncoder)
		return encoder
	}}
	ks, err := parseKustomization(manifesttest.Document(manifesttest.Kustomization("", "apps", "./p0")))
	assert.NoError(t, err)
	_, err = ks.RenderDocument()
	assert.NoError(t, err)
	assert.FatalIf(t, encoder == nil || encoder.buffer.Len() == 0, "%s", "render did not use an encoder buffer")
	published := ks.projection.Load().raw
	snapshot := bytes.Clone(published)
	encoder.buffer.Bytes()[0] ^= 1
	assert.Diff(t, published, snapshot)
}

func TestRenderDocument_TypedSpec(t *testing.T) {
	t.Parallel()
	scalars := []string{"targetNamespace", "namePrefix", "nameSuffix"}
	lists := []string{"patches", "images", "components", "buildMetadata"}
	nulls, empty, zero := map[string]any{}, map[string]any{}, map[string]any{}
	for _, key := range scalars {
		nulls[key] = nil
		empty[key] = ""
	}
	for _, key := range lists {
		nulls[key] = nil
		empty[key] = []any{}
		zero[key] = []any{nil}
	}
	for _, tc := range []struct {
		name   string
		fields map[string]any
	}{
		{"absent", map[string]any{}},
		{"null fields", nulls},
		{"empty fields", empty},
		{"zero elements", zero},
		{"metadata values", map[string]any{"commonMetadata": map[string]any{
			"labels":      map[string]any{"app": nil, "team": "typed"},
			"annotations": map[string]any{"note": nil, "owner": "typed"},
		}}},
		{"generator-only fields", map[string]any{
			"patchesStrategicMerge": []any{map[string]any{"metadata": map[string]any{"name": "ignored"}}},
			"patchesJson6902":       "not-a-list",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			doc := manifesttest.Document(manifesttest.Kustomization("", "apps", ""))
			doc["spec"] = tc.fields
			raw, err := json.Marshal(doc)
			assert.NoError(t, err)
			var cr kustomizev1.Kustomization
			assert.NoError(t, json.Unmarshal(raw, &cr))
			want, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&cr)
			assert.NoError(t, err)
			ks, err := parseKustomization(doc)
			assert.NoError(t, err)
			for range 2 {
				got, err := ks.RenderDocument()
				assert.NoError(t, err)
				assert.Diff(t, got["spec"], want["spec"])
			}
		})
	}
}
