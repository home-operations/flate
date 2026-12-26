package layouts_test

import "testing"

//nolint:paralleltest // CLI execution changes process-wide logging.
func TestE2E_RepositoryRootMultiCluster_IsolatesCollidingIdentities(t *testing.T) {
	testLayoutCases(t, "multi-cluster", []string{
		"root-partition", "one-sided-diff", "shared-instance", "shared-instance-refs", "shared-classic",
		"classic-native", "classic-generated-values", "instance-subpackage", "instance-subpackage-values",
		"authored-parent", "shared-member", "chart-sync", "filtered-bootstrap",
		"filtered-workload-only", "filtered-sync-builder", "filtered-sync-builder-reverse",
	})
}

//nolint:paralleltest // CLI execution changes process-wide logging and environment.
func TestE2E_ClusterPartitionRoot(t *testing.T) {
	testLayoutCases(t, "cluster-partition", []string{"root", "explicit", "singleton", "renamed"})
}

//nolint:paralleltest // CLI execution changes process-wide logging.
func TestE2E_RepositoryRootMultiCluster_SelfSyncedFluxInstance(t *testing.T) {
	testLayoutCases(t, "self-synced-flux-instance", []string{
		"sync-folder", "detached-root", "authored-entry", "authored-entry-diff", "unlisted-declaration",
		"nested-installer", "shared-component", "generated-installer",
	})
}
