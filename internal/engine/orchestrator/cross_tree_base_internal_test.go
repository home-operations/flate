package orchestrator

import (
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// TestOrchestrator_CrossTreeBaseSubstitution reproduces issue #777: Flux
// Kustomization manifests stored as kustomize bases (apps/base/app-X/ks.yaml,
// spec.path ./apps/${CLUSTER_ENV}/app-X) that a parent KS (cluster-apps,
// spec.path ./apps/test) pulls in cross-tree via overlays and applies with
// postBuild.substituteFrom + a patch injecting substituteFrom into every child
// KS. Real Flux only ever applies cluster-apps's substituted emission of each
// app KS; the raw base file is never reconciled directly.
//
// Pre-fix, flate's file walk loaded each base KS as a standalone object whose
// source file sits under no KS spec.path — so it had no parent gate and a root
// (no-dependsOn) app KS reconciled the raw, UNSUBSTITUTED copy immediately,
// failing "path is not a directory: ./apps/${CLUSTER_ENV}/app-a" before
// cluster-apps emitted the substituted version. The app KS spec.path also
// re-includes its own base, so its self-emission stripped the parent-injected
// postBuild and flip-flopped back to the unsubstituted path.
//
// Post-fix: discovery gates each base KS on its emitting parent (cluster-apps),
// so it reconciles only after the substituted emission lands instead of racing
// it; and emit no longer lets a KS's self-emission clobber its own store object
// (which would strip the postBuild). Every app KS resolves ${CLUSTER_ENV} →
// test deterministically, for both the no-dependsOn root and the dependent.
func TestOrchestrator_CrossTreeBaseSubstitution(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("cluster/flux-system.yaml"))

	source := manifesttest.GitSource("", "flux-system")
	settings := manifesttest.KustomizationFrom("flux-system", "cluster-settings", "./settings", source)
	apps := manifesttest.KustomizationFrom(settings.Namespace, "cluster-apps", "./apps/test", source)
	apps.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: settings.Name}}
	apps.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: settings.Name}},
	}
	child := &kustomizev1.Kustomization{
		Name: "not-used",
		Spec: kustomizev1.KustomizationSpec{PostBuild: apps.Spec.PostBuild},
	}
	apps.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Group: kustomizev1.GroupVersion.Group, Kind: kustomizev1.KustomizationKind},
		Patch:  manifesttest.MergePatch(child),
	}}
	testutil.WriteManifests(t, dir, "cluster/flux-system.yaml", settings, apps)
	testutil.WriteFile(t, dir, "settings/kustomization.yaml", manifesttest.Resources("./cluster-settings.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"settings/cluster-settings.yaml",
		manifesttest.ConfigMap("flux-system", "cluster-settings", map[string]string{"CLUSTER_ENV": "test"}),
	)

	// Overlay: each app pulls its cross-tree base. The base's kustomization
	// references ks.yaml (the Flux KS) AND cm.yaml (the workload), so
	// cluster-apps's render emits the app KSes and app-X's own render
	// re-includes its base (the self-reference that drove the flip-flop).
	testutil.WriteFile(t, dir, "apps/test/kustomization.yaml", manifesttest.Resources("./app-a", "./app-b"))
	testutil.WriteFile(t, dir, "apps/test/app-a/kustomization.yaml", manifesttest.Resources("../../base/app-a"))
	testutil.WriteFile(t, dir, "apps/test/app-b/kustomization.yaml", manifesttest.Resources("../../base/app-b"))

	testutil.WriteFile(t, dir, "apps/base/app-a/kustomization.yaml", manifesttest.Resources("ks.yaml", "cm.yaml"))
	// app-a is a ROOT — no dependsOn — so it fires as soon as its source is
	// ready, the case that consistently lost the race pre-fix.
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
	testutil.WriteManifests(t, dir, "apps/base/app-a/cm.yaml", manifesttest.ConfigMap("flux-system", "app-a-cm", nil))

	testutil.WriteFile(t, dir, "apps/base/app-b/kustomization.yaml", manifesttest.Resources("ks.yaml", "cm.yaml"))
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"app-b",
		"./apps/${CLUSTER_ENV}/app-b",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "app-a"}}
	testutil.WriteManifests(t, dir, "apps/base/app-b/ks.yaml", owner)
	testutil.WriteManifests(t, dir, "apps/base/app-b/cm.yaml", manifesttest.ConfigMap("flux-system", "app-b-cm", nil))

	renderedSingleton1, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2},
	)
	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)
	o := renderedSingleton1[0].Orchestrator
	res := renderedSingleton1[0].Result
	assert.FatalIf(t, err != nil, "Render: %v", err)

	for _, name := range []string{"app-a", "app-b"} {
		id := testutil.KustomizationID("flux-system", name)
		ks, ok := o.store.GetObject(id).(*manifest.Kustomization)
		assert.FatalIf(t, !ok, "%s missing from store", name)
		if want := "./apps/test/" + name; ks.Path != want {
			t.Errorf("%s spec.path = %q, want %q (${CLUSTER_ENV} should resolve to test)", name, ks.Path, want)
		}
		if info, failed := res.Failed[id]; failed {
			t.Errorf("%s failed: %s", name, info.String())
		}
	}
}
