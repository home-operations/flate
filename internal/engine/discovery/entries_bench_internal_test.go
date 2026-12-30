package discovery

import (
	"path/filepath"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func BenchmarkPlan_RepeatedIdentity(b *testing.B) {
	for _, tc := range []struct {
		name       string
		projection *types.Kustomization
	}{
		{name: "untransformed", projection: &types.Kustomization{}},
		{name: "transformed", projection: &types.Kustomization{Namespace: "apps", NamePrefix: "pre-", NameSuffix: "-post"}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			root := b.TempDir()
			tc.projection.Resources = []string{"objects.yaml", "root.yaml"}
			for _, dir := range []string{"alpha", "omega"} {
				testutil.WriteFile(
					b,
					root,
					dir+"/kustomization.yaml",
					manifesttest.YAML(tc.projection),
				)
				testutil.WriteManifests(b, root, dir+"/root.yaml", manifesttest.Kustomization("apps", "root", "./"+dir))
				testutil.WriteFile(
					b,
					root,
					dir+"/objects.yaml",
					manifesttest.Manifests(
						manifesttest.ConfigMap("", "same", map[string]string{"key": "equal"}),
						&sourcev1.OCIRepository{
							Name: dir,
							Spec: sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
						},
					),
				)
			}
			b.ReportAllocs()
			for b.Loop() {
				entries, err := Plan(b.Context(), Config{Path: root})
				assert.NoError(b, err)
				assert.FatalIf(b, len(entries) != 2, "entries: got %d, want 2", len(entries))
				for i, dir := range []string{"alpha", "omega"} {
					assert.Equal(b, entries[i].Path, filepath.Join(root, dir))
				}
			}
		})
	}
}
