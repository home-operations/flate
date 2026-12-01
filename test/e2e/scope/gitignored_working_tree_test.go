package scope_test

import "testing"

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_GitIgnoredWorkingTree(t *testing.T) {
	testScopeCases(t, "gitignored-working-tree", []string{
		"ignored-working-tree",
		"tracked-executable-mode",
		"tracked-generator-dotfile",
	})
}
