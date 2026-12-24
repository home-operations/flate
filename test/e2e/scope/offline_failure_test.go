package scope_test

import "testing"

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_OfflineRenderFailure(t *testing.T) {
	testScopeCases(t, "offline-render-failure", []string{"substitution", "helm"})
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_OfflineFluxInstanceGenerationFailure(t *testing.T) {
	testScopeCases(t, "offline-instance-generation", []string{"private-probe", "requested-producer"})
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_OfflineSkipSurvivesSyncSource(t *testing.T) {
	testScopeCase(t, "offline-skip-sync-source", "source-refilter")
}
