package change_test

import (
	"path/filepath"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestIntegration_KeepCascadeIsBlockedByAncestorOnlyEmitter(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/kustomization.yaml",
		manifesttest.Resources("media/ks.yaml", "db/ks.yaml"),
	)
	testutil.WriteFile(t, dir, "kubernetes/apps/media/kustomization.yaml", manifesttest.Resources("plex/ks.yaml"))
	testutil.WriteFile(t, dir, "kubernetes/apps/db/kustomization.yaml", manifesttest.Resources("postgres/ks.yaml"))

	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	owner.Spec.Prune = true
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "flux", "cluster.yaml"),
		"---\n"+manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
			owner,
		),
	)

	ownerOwner := manifesttest.KustomizationFrom(
		"flux-system",
		"media-apps",
		"./kubernetes/apps/media",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	ownerOwner.Spec.Interval.Duration = 10 * time.Minute
	ownerOwner.Spec.Prune = true
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "media", "ks.yaml"),
		manifesttest.YAML(ownerOwner),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "db", "ks.yaml"),
		manifesttest.YAML(
			&kustomizev1.Kustomization{
				Name:      "db-apps",
				Namespace: "flux-system",
				Spec: kustomizev1.KustomizationSpec{
					Interval:  metav1.Duration{Duration: 10 * time.Minute},
					Path:      "./kubernetes/apps/db",
					Prune:     true,
					SourceRef: manifesttest.GitSource("flux-system", "flux-system"),
				},
			},
		),
	)

	plexOwner := manifesttest.KustomizationFrom(
		"media",
		"plex",
		"./kubernetes/apps/media/plex/app",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	plexOwner.Spec.Interval.Duration = 10 * time.Minute
	plexOwner.Spec.Prune = true
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "media", "plex", "ks.yaml"),
		manifesttest.YAML(plexOwner),
	)
	postgresOwner := manifesttest.KustomizationFrom(
		"db",
		"postgres",
		"./kubernetes/apps/db/postgres/app",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	postgresOwner.Spec.Interval.Duration = 10 * time.Minute
	postgresOwner.Spec.Prune = true
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "db", "postgres", "ks.yaml"),
		manifesttest.YAML(postgresOwner),
	)

	testutil.WriteFileAt(t, filepath.Join(dir, "kubernetes", "apps", "media", "plex", "app", "kustomization.yaml"),
		manifesttest.Resources("./cm.yaml"))
	testutil.WriteFileAt(t, filepath.Join(dir, "kubernetes", "apps", "db", "postgres", "app", "kustomization.yaml"),
		manifesttest.Resources("./cm.yaml"))

	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "media", "plex", "app", "cm.yaml"),
		"---\n"+manifesttest.YAML(manifesttest.ConfigMap("media", "plex-config", map[string]string{"changed": "yes"})),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "db", "postgres", "app", "cm.yaml"),
		"---\n"+manifesttest.YAML(
			manifesttest.ConfigMap("db", "postgres-config", map[string]string{"unchanged": "true"}),
		),
	)

	invocation, err := orchestrator.RenderTrees(t.Context(), []orchestrator.Tree{
		{
			ID: manifest.TreeID{
				Cluster: ".",
				Side:    manifest.TreeHead,
			},
			Path:     filepath.Join(dir, "kubernetes", "flux"),
			RepoRoot: dir,
			SelfURLs: []string{"https://example.test/cluster.git"},
			ExternalChanges: detectChanges(
				t,
				[]string{"kubernetes/apps/media/plex/app/cm.yaml"},
				[]string{"kubernetes/apps/media/plex/app/cm.yaml"},
			),
		},
	}, orchestrator.Config{Concurrency: 2})
	assert.FatalIf(t, invocation == nil, "missing invocation: %v", err)
	t.Cleanup(func() { assert.NoError(t, invocation.Close()) })
	runs := invocation.Results
	assert.FatalIf(t, err != nil, "%v", err)
	assert.FatalIf(t, len(runs) != 1 || runs[0].Orchestrator == nil, "%v", "missing completed tree")
	o := runs[0].Orchestrator

	plex := testutil.KustomizationID("media", "plex")
	postgres := testutil.KustomizationID("db", "postgres")
	dbApps := testutil.KustomizationID("flux-system", "db-apps")

	requireReconciled := func(id manifest.NamedResource) {
		t.Helper()
		info, ok := o.Store().GetStatus(id)
		if !ok {
			t.Errorf("%s: no status reported (expected reconciled)", id)
			return
		}
		assert.ErrorIf(
			t,
			info.Outcome() == store.OutcomeUnchanged,
			"%s: expected reconciled, got OutcomeUnchanged — keep-cascade fix did not pull this into keep",
			id,
		)
	}
	requireUnadmitted := func(id manifest.NamedResource) {
		t.Helper()
		{
			info, exists := o.Store().GetStatus(id)
			assert.ErrorIf(t, exists, "%s: unselected sibling received a scheduler status: %+v", id, info)
		}
	}

	requireReconciled(plex)
	requireUnadmitted(dbApps)
	requireUnadmitted(postgres)
}

// The depwait long-wait + render-budget-cap behavior (#310/#313/#311)
// is covered at the Waiter level by internal/engine/depwait's
// TestWaiter_RenderOnlyDepWaitsBeyondGrace and friends — the unit
// suite exercises every code path the orchestrator wiring reaches
// via depwait.Waiter.Existence. An orchestrator-level duplicate
// would require a slow fake fetcher to recreate the timing window
// in real-time, slowing CI without catching new bugs.
