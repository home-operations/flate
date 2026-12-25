package orchestrator

import (
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOrchestrator_UnreferencedBaseKSNotAdmitted(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("cluster/flux-system.yaml"))

	testutil.WriteManifests(
		t,
		dir,
		"cluster/flux-system.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"cluster-apps",
			"./apps/test",
			manifesttest.GitSource("", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "apps/test/kustomization.yaml", manifesttest.Resources("./app-a", "./app-b"))
	testutil.WriteFile(t, dir, "apps/test/app-a/kustomization.yaml", manifesttest.Resources("../../base/app-a"))
	testutil.WriteFile(t, dir, "apps/test/app-b/kustomization.yaml", manifesttest.Resources("../../base/app-b"))

	for _, app := range []string{"app-a", "app-b"} {
		testutil.WriteFile(t, dir, "apps/base/"+app+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			dir,
			"apps/base/"+app+"/cm.yaml",
			manifesttest.ConfigMap("flux-system", app+"-cm", nil),
		)
	}
	testutil.WriteManifests(
		t,
		dir,
		"apps/base/app-a/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"app-a",
			"./apps/${CLUSTER_ENV}/app-a",
			manifesttest.GitSource("", "flux-system"),
		),
	)
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"app-b",
		"./apps/${CLUSTER_ENV}/app-b",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "app-a"}}
	testutil.WriteManifests(t, dir, "apps/base/app-b/ks.yaml", owner)

	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	res := renderedSingleton1[0].Result
	assert.FatalIf(t, err != nil, "Render returned a failure error for unreferenced base KSes: %v", err)

	for _, name := range []string{"app-a", "app-b"} {
		id := testutil.KustomizationID("flux-system", name)
		if info, failed := res.Failed[id]; failed {
			t.Errorf("%s failed: %s", name, info.String())
		}
		{
			_, orphaned := res.Orphans[id]
			assert.ErrorIf(t, orphaned || o.store.GetObject(id) != nil, "disabled Kustomization admitted: %s", id)
		}
	}
	assert.ErrorIf(t, len(res.Warnings) != 0,
		"disabled Kustomizations produced warnings: %+v", res.Warnings)

	assert.ErrorIf(t, o.store.GetObject(
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "app-a-cm"},
	) == nil, "%v", "app-a-cm ConfigMap missing; the referenced base resource should still render")
}
