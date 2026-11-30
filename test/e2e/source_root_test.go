package e2e_test

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_SourceRoot(t *testing.T) {
	fixture := harness.Open(t, "source-root", "oci-tag")
	want := fixture.Want(t)
	for run := range 2 {
		if got := fixture.Run(t); !slices.Equal(got, want) {
			t.Fatalf("run %d: want %#v, got %#v", run+1, want, got)
		}
	}
}

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_UndeclaredEntrySource(t *testing.T) {
	for _, name := range []string{"implicit", "explicit", "implicit-no-sync", "explicit-no-sync"} {
		t.Run(name, func(t *testing.T) {
			harness.Open(t, "undeclared-entry-source", name).Check(t)
		})
	}
}
