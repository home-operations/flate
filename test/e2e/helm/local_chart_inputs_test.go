package helm_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The shared CLI harness changes process-wide state.
func TestE2E_DiffLocalChartInputs(t *testing.T) {
	for _, name := range []string{
		"chart-input-template-committed",
		"chart-input-template-directories",
		"chart-input-template-added-directories",
		"chart-input-template-added-committed",
		"chart-input-template-deleted-directories",
		"chart-input-template-deleted-committed",
		"chart-input-default-values",
		"chart-input-packaged-subchart",
		"chart-input-root-chart",
		"chart-input-policy-admits-template",
		"chart-input-policy-removes-template",
		"chart-input-policy-created",
		"chart-input-policy-deleted",
		"chart-input-excluded-payload",
		"chart-input-unchanged",
		"chart-input-remote-chart-excludes-local-payload",
	} {
		t.Run(name, func(t *testing.T) {
			harness.Open(t, "scope-inputs-"+name, name).Check(t)
		})
	}
}

//nolint:paralleltest // The shared CLI harness changes process-wide state.
func TestE2E_ChangedOnlyLocalChartInputs(t *testing.T) {
	for _, name := range []string{
		"chart-changed-directories",
		"chart-changed-directories-invalid",
		"chart-changed-committed",
		"chart-changed-committed-invalid",
	} {
		t.Run(name, func(t *testing.T) {
			harness.Open(t, "scope-inputs-"+name, name).Check(t)
		})
	}
}
