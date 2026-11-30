package scope_test

import "testing"

//nolint:paralleltest // CLI invocations replace process-wide state.
func TestE2E_BootstrapSiblingNamespaceProjection(t *testing.T) {
	testScopeCases(t, "scope-namespaces", []string{"bootstrap-sibling-projection", "self-produced-transformer"})
}
