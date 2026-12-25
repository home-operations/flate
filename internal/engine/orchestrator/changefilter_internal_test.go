package orchestrator

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBuildChangeFilter_FluxExcludedWarning(t *testing.T) {
	t.Setenv("PATH", "")
	before, after := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, before, ".sops.yaml", "old")
	testutil.WriteFile(t, after, ".sops.yaml", "new")
	rendered, err := renderTreesForTest(t.Context(), t, []Tree{
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}, Path: before, RepoRoot: before},
		{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: after, RepoRoot: after},
	}, Config{Concurrency: 2})
	assert.NoError(t, err)
	for _, tree := range rendered {
		warnings := slices.DeleteFunc(slices.Clone(tree.Result.Warnings), func(w manifest.Warning) bool {
			return w.Category != manifest.WarnPathConfig
		})
		assert.FatalIf(t, len(warnings) != 1, "warnings = %v, want one", warnings)
		assert.ErrorIf(t, !strings.Contains(warnings[0].Message, "Flux-excluded files do not count"),
			"warning does not explain Flux exclusions: %q", warnings[0].Message)
	}
}

func TestIntegration_DiffWidensToRepoRootForSiblingCheckouts(t *testing.T) {
	t.Parallel()
	origRoot := t.TempDir()
	currRoot := t.TempDir()
	for _, root := range []string{origRoot, currRoot} {
		testutil.GitInit(t, root)
	}

	// Identical Flux bootstrap on both sides — the cluster subdir
	// content is byte-identical, so a literal subdir-vs-subdir diff
	// would return zero.
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps/foo",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	owner.Spec.Prune = true
	bootstrap := "---\n" + manifesttest.Manifests(
		manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
		owner,
	)
	testutil.WriteFile(t, origRoot, "kubernetes/flux/cluster.yaml", bootstrap)
	testutil.WriteFile(t, currRoot, "kubernetes/flux/cluster.yaml", bootstrap)

	// The Kustomization spec.path tree lives under apps/foo — outside
	// the flux/ subdir, exactly where real-world repos put their app
	// manifests. The change is in this tree.
	appKust := manifesttest.Resources("./cm.yaml")
	testutil.WriteFile(t, origRoot, "kubernetes/apps/foo/kustomization.yaml", appKust)
	testutil.WriteFile(t, currRoot, "kubernetes/apps/foo/kustomization.yaml", appKust)
	testutil.WriteFile(
		t,
		origRoot,
		"kubernetes/apps/foo/cm.yaml",
		"---\n"+manifesttest.YAML(
			manifesttest.ConfigMap("flux-system", "foo-config", map[string]string{"value": "original"}),
		),
	)
	testutil.WriteFile(
		t,
		currRoot,
		"kubernetes/apps/foo/cm.yaml",
		"---\n"+manifesttest.YAML(
			manifesttest.ConfigMap("flux-system", "foo-config", map[string]string{"value": "changed"}),
		),
	)

	// Point --path / --path-orig at the cluster subdir, NOT the repo
	// root — this is the user-facing convention and the case the fix
	// targets. The flux/cluster directory is byte-identical between
	// the two checkouts; only kubernetes/apps/foo/cm.yaml differs.
	currCluster := filepath.Join(currRoot, "kubernetes", "flux")

	// The CLI lifts a subdir --path / --path-orig to its repo root before
	// reaching the orchestrator; here we pass the explicit
	// roots directly. change.Detect runs root-to-root, so an edit in
	// kubernetes/apps/foo — outside the scanned flux/ subdir — still
	// enters the keep set, without any .git-ancestor "widen" heuristic.
	o, err := newTestOrchestrator(t, Tree{
		Path:     currCluster,
		RepoRoot: currRoot, BaseInput: testDirectoryInput(t, origRoot),
	}, Config{},
	)

	assert.FatalIf(t, err != nil, "%v", err)

	defer func() {
		o.stop()
	}()

	{
		err := o.bootstrap(t.Context())
		assert.FatalIf(t, err != nil, "Bootstrap: %v", err)
	}

	f := o.selection

	assert.FatalIf(
		t,
		f == nil,
		"%v",
		"expected selection session when PathOrig is set",
	)

	clusterApps := testutil.KustomizationID("flux-system", "cluster-apps")

	assert.ErrorIf(
		t,
		!f.Snapshot().Reconcile(clusterApps),
		"cluster-apps owns the changed file (apps/foo/cm.yaml) but was filtered out of the keep set; diff did not widen to repo root",
	)
}

func TestBuildChangeFilter_HistoryWorkOwners(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	for _, name := range []string{"a", "b"} {
		nameOwner := manifesttest.Kustomization("apps", name, "./producers/"+name)
		nameOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ROOT": "apps/" + name}}
		testutil.WriteManifests(t, root, "flux/"+name+".yaml", nameOwner)
		testutil.WriteFile(t, root, "producers/"+name+"/kustomization.yaml", manifesttest.Resources("child.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"producers/"+name+"/child.yaml",
			manifesttest.Kustomization("apps", "child-"+name, "./${ROOT}"),
		)
		testutil.WriteFile(t, root, "apps/"+name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/"+name+"/cm.yaml",
			manifesttest.ConfigMap("apps", name, map[string]string{"value": "before"}),
		)
	}
	tree := Tree{
		ID:       manifest.TreeID{Cluster: "history", Side: manifest.TreeHead},
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
	}
	cfg := Config{CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true}
	warm, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	assert.NoError(t, warm.bootstrap(t.Context()))
	assert.NoError(t, warm.run(t.Context()))
	warm.stop()
	for _, name := range []string{"a", "b"} {
		testutil.WriteManifests(
			t,
			root,
			"apps/"+name+"/cm.yaml",
			manifesttest.ConfigMap("apps", name, map[string]string{"value": "after"}),
		)
	}
	tree.ExternalChanges = detectChanges(
		t,
		[]string{"apps/a/cm.yaml", "apps/b/cm.yaml"},
		[]string{"apps/a/cm.yaml", "apps/b/cm.yaml"},
	)
	fresh, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	t.Cleanup(fresh.stop)
	assert.NoError(t, fresh.prepareBootstrap(t.Context()))
	fresh.cfg.Input = warm.cfg.Input
	assert.NoError(t, fresh.completeBootstrap(t.Context()))
	assert.NoError(t, fresh.prepareInvocation(t.Context()))
	work := fresh.freezeWork()
	for _, name := range []string{"a", "b"} {
		owner := testutil.KustomizationID("apps", name)
		assert.Equal(t, fresh.history[owner].Complete, persistent)
		wantCache := manifest.WorkCounts{Attempts: 4, Completed: 4, CacheService: 3}
		if !persistent {
			wantCache = manifest.WorkCounts{Attempts: 1, Completed: 1, CacheService: 1}
		}
		assert.Equal(t, workCounts(work, owner, manifest.WorkCache), wantCache)
		assert.Equal(t, workCounts(work, owner, manifest.WorkPreparation).OwnerPrepares, uint64(1))
		for _, record := range work {
			if record.Key.Owner == owner {
				assert.Equal(t, record.Key.Tree, tree.ID)
				assert.Equal(t, record.Key.Source, manifest.BootstrapSourceID)
			}
		}
	}
}
