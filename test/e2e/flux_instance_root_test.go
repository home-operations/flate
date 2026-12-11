package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceRootDiff(t *testing.T) {
	fixture := harness.Open(t, "flux-instance-root", "patch-chain")
	fixture.Check(t)

	t.Run("descendant", func(t *testing.T) {
		fixture := harness.Open(t, "flux-instance-root", "descendant")
		fixture.Check(t)
	})
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceChangedOnlyPatchAndInterval(t *testing.T) {
	for _, name := range []string{
		"changed-only-authored-crds",
		"changed-only-interval",
		"changed-only-self-synced",
		"changed-only-self-synced-release",
		"changed-only-self-synced-installer",
		"changed-only-self-synced-spec-ignore",
	} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "flux-instance-root", name)
			fixture.Check(t)
		})
	}
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceAuthoredParent(t *testing.T) {
	fixture := harness.Open(t, "flux-instance-authored-parent", "authored-parent")
	fixture.Check(t)

	t.Run("sync-overlap", func(t *testing.T) {
		fixture := harness.Open(t, "flux-instance-authored-parent", "sync-overlap")
		fixture.Check(t)
	})
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceSyncOverlap(t *testing.T) {
	harness.Open(t, "multi-cluster", "chart-sync-overlap").Check(t)
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceAggregateValues(t *testing.T) {
	fixture := harness.Open(t, "flux-instance-aggregate-values", "generator-values")
	fixture.Check(t)
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceSyncRootWorkloads(t *testing.T) {
	for _, tc := range []struct{ scenario, name string }{
		{"flux-instance-ancestor", "ancestor"},
		{"flux-instance-ancestor", "separate"},
		{"flux-instance-scoped-workloads", "workloads"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := harness.Open(t, tc.scenario, tc.name)
			fixture.Check(t)
		})
	}
}
