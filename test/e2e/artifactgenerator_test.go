package e2e_test

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ArtifactGenerator(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		cases []string
	}{
		{name: "artifact-copy", cases: []string{
			"artifact-generator--all-strategies",
			"artifact-generator--partial-failure",
		}},
		{name: "artifact-generator-fields", cases: []string{
			"artifact-generator--output-fields",
			"artifact-generator--required-copy",
			"artifact-generator--inputs-forward",
			"artifact-generator--inputs-reverse",
		}},
		{name: "artifact-convergence", cases: []string{"artifact-generator--consumed-input-convergence"}},
		{name: "artifact-redispatch", cases: []string{"artifact-generator--publication-converges"}},
		{name: "artifact-managed-namespaces", cases: []string{
			"artifact-generator--managed-render",
			"artifact-generator--managed-namespace-target",
			"artifact-generator--managed-metadata-forward",
			"artifact-generator--managed-metadata-reverse",
			"artifact-generator--managed-rejected-metadata",
			"artifact-generator--managed-removal-prune-false",
			"artifact-generator--managed-removal-prune-true",
		}},
	} {
		open := harness.Prepare(t, scenario.name)
		for _, name := range scenario.cases {
			t.Run(name, func(t *testing.T) {
				fixture := open(t, name)
				want := fixture.Want(t)
				first, second := fixture.Run(t), fixture.Run(t)
				if !slices.Equal(first, want) {
					t.Fatalf("first sequence:\nwant %#v\ngot %#v", want, first)
				}
				if !slices.Equal(second, want) {
					t.Fatalf("second sequence:\nwant %#v\ngot %#v", want, second)
				}
				if !slices.Equal(first, second) {
					t.Fatalf("sequences differ:\nfirst %#v\nsecond %#v", first, second)
				}
			})
		}
	}
}
