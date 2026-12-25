package kustomize

import (
	"bytes"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	"sigs.k8s.io/kustomize/api/types"

	corev1 "k8s.io/api/core/v1"

	fluxkustomize "github.com/fluxcd/pkg/kustomize"

	"github.com/home-operations/flate/internal/engine/kustomize/krusty"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_AnnotationPatchesMatchFlux(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		metadata []string
	}{
		{name: "without annotations"},
		{name: "with annotations", metadata: []string{types.OriginAnnotations}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(t, map[string]string{
				"kustomization.yaml": manifesttest.YAML(types.Kustomization{
					BuildMetadata: tc.metadata,
					Resources: []string{
						"media",
						"copy.yaml",
					},
					ConfigMapGenerator: []types.ConfigMapArgs{
						{Name: "settings", Behavior: "merge", LiteralSources: []string{"FROM_ROOT=on"}},
					},
					GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
					Patches: []types.Patch{
						{
							Target: &types.Selector{
								Kind:               manifest.KindConfigMap,
								Name:               "copy",
								AnnotationSelector: "!config.kubernetes.io/origin",
							},
							Patch: manifesttest.JSONPatch("add", "/data/selector", "matched"),
						},
						{
							Target: &types.Selector{Kind: manifest.KindConfigMap, Name: "copy"},
							Patch: manifesttest.YAML(
								[]fluxpatch.JSON6902{{Op: "copy", From: "/metadata/annotations", Path: "/data/copied"}},
							),
						},
					},
				}),
				"media/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						ConfigMapGenerator: []types.ConfigMapArgs{
							{Name: "settings", LiteralSources: []string{"FROM_MEDIA=on"}},
						},
						GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
					},
				),
				"copy.yaml": manifesttest.YAML(
					&corev1.ConfigMap{
						Name:        "copy",
						Data:        map[string]string{"existing": "kept"},
						Annotations: map[string]string{"example.com/kept": "true"},
					},
				),
			})
			krusty.BuildMutex.Lock()
			upstream, err := fluxkustomize.SecureBuild(root, root, false)
			krusty.BuildMutex.Unlock()
			assert.NoError(t, err)
			data, err := upstream.AsYaml()
			assert.NoError(t, err)
			want, err := manifest.DecodeDocs(bytes.NewReader(data), manifest.RequiredDocuments)
			assert.NoError(t, err)

			cacheDir := t.TempDir()
			renderer := newTestTreeCache(t, cacheDir)
			req := RenderRequest{
				Source: localSource(t, root), Spec: &manifest.Kustomization{Name: "emitter", Path: "."},
				SubPath: ".",
			}
			docs, receipt, err := Render(t.Context(), renderer, req, sourcecache.RetryConfig{})
			assert.NoError(t, err)
			assert.Diff(t, docs, want)
			for i := range docs {
				if manifest.DocIdentity(docs[i].Document).Name == "settings" {
					assert.Diff(t, docs[i].Document["data"], map[string]any{"FROM_MEDIA": "on", "FROM_ROOT": "on"})
				}
			}
			shaping := PrepareShape(&req, docs)
			defer shaping.Retire()
			content := shaping.Content()
			owner := req.Spec.Named()
			e := acceptedEmission(t, owner, receipt, content)
			assert.NoError(t, renderer.owner.RecordRender(t.Context(), acceptanceForEmission(owner, e, content)))
			closeTestTreeCache(t, renderer)
			reopened := newTestTreeCache(t, cacheDir)
			previous, _, found := reopened.PreviousRender(t.Context(), req)
			if sourcecache.RenderPersistenceDisabledReason() == "" {
				assert.FatalIf(t, !found, "%s", "accepted render was not read from disk")
				assert.Diff(t, previous, want)
			}
		})
	}
}
