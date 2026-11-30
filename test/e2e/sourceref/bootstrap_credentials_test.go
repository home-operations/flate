package sourceref_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI invocations change process logging, environment, directories and transports.
func TestE2E_SourceRef_BootstrapCredentials(t *testing.T) {
	fixture := harness.Open(t, "bootstrap-credentials", "build-and-diff")
	fixture.Check(t)
}
