package scope_test

import "testing"

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_NamespaceDiff(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		testScopeCase(t, "namespace-scope", "namespace-diff-empty")
	})
}
