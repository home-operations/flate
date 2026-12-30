package crds_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_DefinitionAdmission(t *testing.T) {
	harness.RunRepositories(t, fluxgen.DefinitionLayouts, fluxgen.GenerateDefinitionAdmission)
}
