package e2e_test

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_DiffRemovedKustomization(t *testing.T) {
	for _, direction := range []string{"remove", "restore"} {
		t.Run(direction, func(t *testing.T) {
			fixture := harness.Open(t, "diff-removed-kustomization", direction)
			want := fixture.Want(t)
			for run := range 2 {
				if got := fixture.Run(t); !slices.Equal(got, want) {
					t.Fatalf("run %d: want %#v, got %#v", run+1, want, got)
				}
			}
		})
	}
}
