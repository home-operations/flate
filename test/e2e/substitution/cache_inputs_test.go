package substitution_test

import "testing"

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_SubstitutionCacheInputs(t *testing.T) {
	runSubstitutionCases(
		t,
		"substitution-cache-inputs",
		"strict-warm",
		"configmap-warm",
		"secret-warm",
		"missing-chart-value",
	)
}
