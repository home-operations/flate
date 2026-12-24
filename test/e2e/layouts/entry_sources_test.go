package layouts_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_DeclaredEntrySource(t *testing.T) {
	open := harness.Prepare(t, "declared-entry-source")
	for _, name := range []string{"matching-origin", "nested-declaration"} {
		t.Run(name, func(t *testing.T) {
			fixture := open(t, name)
			fixture.ForbidGit(t)
			fixture.Check(t)
		})
	}
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_ReadyEntrySource(t *testing.T) {
	testLayoutCase(t, "ready-entry-source", "ancestor")
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_ProducedEntrySource(t *testing.T) {
	testLayoutCases(t, "produced-entry-source", []string{"direct", "template", "chart"})
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_OCIBootstrapSourceIgnore(t *testing.T) {
	testLayoutCase(t, "oci-bootstrap-ignore", "spec-ignore")
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_ReferenceRoots(t *testing.T) {
	testLayoutCase(t, "reference-roots", "relative-grants")
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_PatchedSelfSyncEntry(t *testing.T) {
	testLayoutCases(t, "patched-self-sync-entry", []string{"source-reference", "application-label"})
}
