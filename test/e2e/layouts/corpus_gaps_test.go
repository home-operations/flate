package layouts_test

import "testing"

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_CorpusLayoutGaps(t *testing.T) {
	for _, fixture := range []struct{ scenario, name string }{
		{"resourceset-transitive-reach", "unchanged-external-secret"},
		{"shared-dependency-chain", "shared-dependency-chain"},
		{"helm-schema-failure", "helm-schema-failure"},
		{"helm-oci", "inline-oci-chart"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			testLayoutCase(t, fixture.scenario, fixture.name)
		})
	}
}
