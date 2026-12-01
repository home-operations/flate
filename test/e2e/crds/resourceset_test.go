package crds_test

import (
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

func runCRDScenario(t *testing.T, scenario, name string) {
	t.Helper()
	fixture := harness.Open(t, scenario, name)
	fixture.Check(t)
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ResourceSetExpandsIntoChildKustomizations(t *testing.T) {
	t.Run("static", func(t *testing.T) {
		runCRDScenario(t, "resourceset", "resource-set-expands-into-child-kustomizations")
	})
	t.Run("tenants", func(t *testing.T) {
		runCRDScenario(t, "resourceset-tenants", "tenant-declarations")
	})
	for _, name := range []string{
		"provider-warnings", "static-provider", "selector-provider", "flatten-provider", "permute-provider",
		"supplied-provider", "oci-tags", "invalid-template", "invalid-selector",
	} {
		t.Run(name, func(t *testing.T) {
			runCRDScenario(t, "resourceset-provider", name)
		})
	}
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ResourceSetGeneratedData(t *testing.T) {
	for _, name := range []string{"all", "only-explicit-skips", "only-implicit-skips", "defaults", "skip-data", "encrypted"} {
		t.Run(name, func(t *testing.T) {
			runCRDScenario(t, "resourceset", "resource-set-generated-data-"+name)
		})
	}
	for _, name := range []string{"copy-and-checksum", "source-edit", "source-removed", "named-missing-copy"} {
		t.Run(name, func(t *testing.T) {
			runCRDScenario(t, "resourceset-copyfrom", name)
		})
	}
	t.Run("billimek-scalers", func(t *testing.T) {
		runCRDScenario(t, "resourceset-documents", "billimek-scalers")
	})
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_ResourceSetDocumentBoundary(t *testing.T) {
	runCRDScenario(t, "resourceset-documents", "resource-set-document-boundary")
}
