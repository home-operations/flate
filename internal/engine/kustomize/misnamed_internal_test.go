package kustomize

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/assert"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

// TestRender_MisnamedKustomization confirms a misspelled kustomization file
// (a kustomize config the auto-generate scan would otherwise try to decode as a
// resource and fail on "missing metadata.name") yields an actionable error
// naming the file and the rename, instead of the cryptic decode error.
func TestRender_MisnamedKustomization(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"app/kustomzation.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"cm.yaml"},
			},
		),
	)
	testutil.WriteManifests(t, root, "app/cm.yaml", manifesttest.ConfigMap("", "x", map[string]string{"k": "v"}))

	_, _, err := testutil.RenderMaps(
		Render(
			context.Background(),
			newTestTreeCache(t, ""),
			RenderRequest{
				Source: localSource(t, root),
				Label:  root,

				SubPath: "app",
				Spec:    fluxKS(),
			},
			sourcecache.RetryConfig{},
		),
	)
	assert.FatalIf(t, err == nil, "%s", "expected an error for the misnamed kustomization file")
	s := err.Error()
	assert.ErrorIf(
		t,
		!strings.Contains(s, "misnamed kustomization") || !strings.Contains(s, "kustomzation.yaml"),
		"want an actionable misnamed-kustomization hint naming the file, got: %v",
		err,
	)
	assert.ErrorIf(
		t,
		!strings.Contains(s, "kustomization.yaml"),
		"error should point at the correct filename: %v",
		err,
	)
}
