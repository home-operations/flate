package orchestrator

import (
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testSuppliedApplierReadiness(t *testing.T) {
	t.Helper()
	t.Parallel()
	root := t.TempDir()
	consumer := manifesttest.Kustomization("apps", "consumer", "./app")
	consumer.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "supplied"}}
	testutil.WriteManifests(t, root, "consumer.yaml", consumer)
	for _, path := range []string{"app", "supplied"} {
		testutil.WriteFile(t, root, path+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(t, root, path+"/cm.yaml", manifesttest.ConfigMap("apps", path+"-output", nil))
	}
	owner := manifesttest.Kustomization("apps", "supplied", "./supplied")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "consumer"}}
	inputs, err := loader.LoadDocuments(
		t.Context(),
		strings.NewReader(
			manifesttest.YAML(owner),
		),
		"supply.yaml",
	)
	if err != nil {
		t.Fatal(err)
	}
	o, err := newTestOrchestrator(t, Tree{Path: root, RepoRoot: root}, Config{Concurrency: 2, Supply: inputs})
	if err != nil {
		t.Fatal(err)
	}
	if bootstrapErr := o.bootstrap(t.Context()); bootstrapErr != nil {
		t.Fatal(bootstrapErr)
	}
	supplied := inputs[0].Obj.Named()
	if _, exists := o.depGraph.outEdges[supplied]; exists {
		t.Fatal("supplied applier entered initial producer graph")
	}
	assert.NoError(t, o.updateDependencyGraphFor(t.Context(), supplied))
	if _, exists := o.depGraph.outEdges[supplied]; exists {
		t.Fatal("supplied applier entered event-driven producer graph")
	}
	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(result.Close)
	if err == nil {
		t.Fatal("supplied declaration manufactured readiness")
	}
	if _, exists := o.depGraph.outEdges[supplied]; exists {
		t.Fatal("supplied applier acquired dependency graph ownership")
	}
	for i := range result.Warnings {
		if result.Warnings[i].Category == manifest.WarnDependencyCycle {
			t.Fatal("supplied applier created a producer cycle")
		}
	}
	if o.store.HasInventory(supplied) {
		t.Fatal("supplied applier executed to satisfy readiness")
	}
	if _, known := o.store.GetStatus(supplied); known {
		t.Fatal("supplied applier acquired readiness status")
	}
	if len(result.Blocked[testutil.KustomizationID("apps", "consumer")]) == 0 {
		t.Fatal("consumer lost its readiness failure")
	}
}
