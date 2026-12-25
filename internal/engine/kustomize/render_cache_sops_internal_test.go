package kustomize

import (
	"bytes"
	"testing"

	corev1 "k8s.io/api/core/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_SOPSDiagnosticsOnReplay(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	root := testutil.WriteTree(t, map[string]string{
		"kustomization.yaml": manifesttest.Resources("secret.yaml"),
		"secret.yaml": manifesttest.YAML(
			manifesttest.WithSOPS(
				&corev1.Secret{
					Name:       "input",
					Namespace:  "apps",
					StringData: map[string]string{"VALUE": cipher, "PLAIN": "readable"},
				},
				map[string]any{"mac": "encrypted"},
			),
		),
	})
	storage := t.TempDir()
	cache := newTestTreeCache(t, storage)
	spec := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "."}
	req := RenderRequest{Source: localSource(t, root), Spec: spec, SubPath: "."}
	var previous []byte
	for i := range 3 {
		if i == 2 {
			cache = newTestTreeCache(t, storage)
		}
		docs, receipt, err := Render(t.Context(), cache, req, sourcecache.RetryConfig{})
		assert.NoError(t, err)
		assert.NoError(t, recordPendingRender(t.Context(), cache.owner, receipt))
		_, raw, hit := readTestRenderFrame(t, cache, receipt.Value().(renderFrame).Key)
		assert.FatalIf(
			t,
			!hit || len(raw) != 1 || raw[0]["stringData"].(map[string]any)["VALUE"] != cipher,
			"%s",
			"raw replay frame lost admission input",
		)

		assert.NoError(t, PrepareShape(&RenderRequest{Spec: spec}, docs).Apply(t.Context(), ShapeOptions{}))
		assert.Equal(t, len(docs[0].Warnings), 0)
		assert.Diff(t, docs[0].Document["stringData"], map[string]any{"PLAIN": "readable", "VALUE": cipher})
		encoded, err := manifest.EncodeRender(docs)
		assert.NoError(t, err)
		if i != 0 {
			assert.Equal(t, bytes.Equal(previous, encoded), true)
		}
		previous = encoded
	}
}
