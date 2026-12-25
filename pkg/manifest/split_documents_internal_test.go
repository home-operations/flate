package manifest

import (
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestSplitDocs(t *testing.T) {
	t.Parallel()
	data := []byte(
		manifesttest.Manifests(manifesttest.ConfigMap("ns", "a", nil), manifesttest.ConfigMap("ns", "b", nil)),
	)
	docs, err := splitDocMaps(data)
	assert.FatalIf(t, err != nil, "SplitDocs: %v", err)
	assert.FatalIf(t, len(docs) != 2, "expected 2 docs, got %d", len(docs))
	names := []string{
		docs[0]["metadata"].(map[string]any)["name"].(string),
		docs[1]["metadata"].(map[string]any)["name"].(string),
	}
	assert.Diff(t, names, []string{"a", "b"})
}

// TestSplitDocs_AliasAsMapKey pins the home-ops pattern of using a
// YAML anchor as a mapping key (e.g. `&app sonarr` in metadata.name,
// referenced later as `*app :` to share the literal across the doc).
// Sigs/Flux YAML parsers resolve the alias to its underlying scalar
// before assigning into the map; flate's manual node walk used to
// reject any non-scalar key kind. See m00nwtchr/homelab-cluster
// apps/media/sonarr/app/helmrelease.yaml.
func TestSplitDocs_AliasAsMapKey(t *testing.T) {
	t.Parallel()
	data := []byte(
		manifesttest.YAML(
			&helmv2.HelmRelease{
				Name: "sonarr",
				Spec: helmv2.HelmReleaseSpec{
					Values: manifesttest.JSON(
						map[string]any{"controllers": map[string]any{"sonarr": map[string]any{"replicas": 2}}},
					),
				},
			},
		),
	)
	docs, err := splitDocMaps(data)
	assert.FatalIf(t, err != nil, "SplitDocs: %v", err)
	assert.FatalIf(t, len(docs) != 1, "expected 1 doc, got %d", len(docs))
	controllers, _ := docs[0]["spec"].(map[string]any)["values"].(map[string]any)["controllers"].(map[string]any)
	{
		_, ok := controllers["sonarr"]
		assert.ErrorIf(t, !ok, "alias key not resolved to scalar; controllers=%v", controllers)
	}
}
