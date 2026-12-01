package e2e_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_ResourceSetExternalBaseReach(t *testing.T) {
	for _, name := range []string{"generated-base", "plain-base", "top-base", "in-path", "selector-sibling"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "resourceset-transitive-reach", name)
			fixture.Check(t)
		})
	}
}

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_ResourceSetHelmReleaseReach(t *testing.T) {
	for _, name := range []string{"generated-helm", "plain-helm", "top-helm"} {
		t.Run(name, func(t *testing.T) {
			fixture := harness.Open(t, "resourceset-transitive-reach", name)
			fixture.Check(t)
		})
	}
}

//nolint:paralleltest // The CLI fixture changes process-wide state.
func TestE2E_ResourceSetDeepProviderChain(t *testing.T) {
	harness.Open(t, "resourceset-transitive-reach", "deep-provider-chain").Check(t)
}
