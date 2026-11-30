package e2e_test

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The harness changes process-wide logging and environment.
func TestE2E_BootstrapDiff(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		cases []string
	}{
		{name: "bootstrap-namespace-patch", cases: []string{
			"patched",
			"unpatched",
			"parent-patched",
			"parent-unpatched",
			"no-parent-cluster",
			"ionfury-integration",
		}},
		{name: "bootstrap-local-artifact", cases: []string{"local-generator"}},
		{name: "bootstrap-source-declaration", cases: []string{"mirror-url"}},
		{name: "bootstrap-sibling-sources", cases: []string{"ssh-origin"}},
		{name: "diff-root-runaway", cases: []string{"diff-root-runaway"}},
		{name: "namespace-patch-cross-namespace", cases: []string{"namespace-patch-cross-namespace", "namespace-patch-cross-namespace-image"}},
		{name: "sibling-secret-producer", cases: []string{"sibling-secret-producer", "sibling-secret-producer-image"}},
	} {
		open := harness.Prepare(t, scenario.name)
		for _, name := range scenario.cases {
			t.Run(name, func(t *testing.T) {
				fixture := open(t, name)
				want := fixture.Want(t)
				for range 2 {
					if got := fixture.Run(t); !slices.Equal(got, want) {
						t.Fatalf("want %#v\ngot  %#v", want, got)
					}
				}
			})
		}
	}
}
