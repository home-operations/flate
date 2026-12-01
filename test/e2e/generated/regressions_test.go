package generated_test

import (
	"encoding/json"
	"strconv"
	"testing"

	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_GeneratedRegressions(t *testing.T) {
	cutoff := generatedCutoff(t)
	// To freeze a failure, add its issue number and the compact Spec JSON from the test log.
	for _, regression := range []struct {
		issue int
		spec  string
	}{} {
		//nolint:thelper // runGeneratedCase passes the callback to t.Run.
		runGeneratedCase(t, cutoff, strconv.Itoa(regression.issue), func(t *testing.T) {
			var spec fluxgen.Spec
			if err := json.Unmarshal([]byte(regression.spec), &spec); err != nil {
				t.Fatal(err)
			}
			harness.CheckGenerated(t, &spec, cutoff)
		})
	}
}
