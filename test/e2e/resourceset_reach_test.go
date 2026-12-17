package e2e_test

import (
	"maps"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_ResourceSetChildReach(t *testing.T) {
	open := harness.Prepare(t, "external-artifact-reach")
	for _, tc := range []struct {
		name    string
		readers [][2]string
	}{
		{
			name: "resourceset-reach",
			readers: [][2]string{
				{"Kustomization.kustomize.toolkit.fluxcd.io/default/alpha", "kustomize"},
				{"Kustomization.kustomize.toolkit.fluxcd.io/flux-system/default-apps", "kustomize"},
				{"ResourceSet.fluxcd.controlplane.io/flux-system/cluster-apps", "evaluation"},
			},
		},
		{
			name: "resourceset-provider-reach",
			readers: [][2]string{
				{"Kustomization.kustomize.toolkit.fluxcd.io/default/child", "kustomize"},
				{"ResourceSet.fluxcd.controlplane.io/flux-system/factory", "evaluation"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := open(t, tc.name)
			work := fixture.RunWithWork(t)[0].ReconcileWork(t).ByOwner()
			maps.DeleteFunc(work, func(key [3]string, _ [2]uint64) bool {
				return key[2] != "kustomize" && key[2] != "evaluation"
			})
			want := make(map[[3]string][2]uint64)
			for _, side := range []string{"0", "1"} {
				for _, reader := range tc.readers {
					want[[3]string{side, reader[0], reader[1]}] = [2]uint64{1, 0}
				}
			}
			if !maps.Equal(work, want) {
				t.Errorf("work got %v, want %v", work, want)
			}
		})
	}
}
