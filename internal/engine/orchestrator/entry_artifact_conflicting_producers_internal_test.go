package orchestrator

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_EntryArtifactConflictingProducers(t *testing.T) {
	t.Parallel()
	trees := []Tree{
		entryArtifactConflictTree(t, manifest.TreeBase, "old"),
		entryArtifactConflictTree(t, manifest.TreeHead, "new"),
	}
	for _, tc := range []struct {
		name  string
		order [2]string
	}{
		{name: "a first", order: [2]string{"a", "z"}},
		{name: "z first", order: [2]string{"z", "a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var full [2]Rendered
			for side, tree := range trees {
				full[side] = renderEntryArtifactConflict(t, []Tree{tree}, tc.order)[0]
			}
			changed := renderEntryArtifactConflict(t, trees, tc.order)
			for _, run := range changed {
				baseline := full[run.ID.Side]
				assert.Equal(t, run.cfg.Selection.Changed, true)
				assert.Equal(t, baseline.cfg.Selection.Changed, false)
				assert.Diff(t, entryArtifactWorkload(t, run), entryArtifactWorkload(t, baseline))
			}
		})
	}
}

func entryArtifactConflictTree(t *testing.T, side manifest.TreeSide, value string) Tree {
	t.Helper()
	const url = "https://fixture.invalid/entry-artifact-conflict"
	instance := "apiVersion: fluxcd.controlplane.io/v1\nkind: FluxInstance\n" +
		"metadata: {name: flux, namespace: apps, labels: {revision: " + value + "}}\nspec:\n" +
		"  sync: {name: self, kind: GitRepository, url: " + url + ", ref: refs/heads/main, path: "
	revision := "  commonMetadata: {labels: {revision: " + value + "}}\n"
	root := writeWitness(t, map[string]string{
		"entry/source.yaml": "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\n" +
			"metadata: {name: self, namespace: apps}\nspec: {url: " + url + "}\n",
		"entry/a.yaml": testutil.KustomizationYAML("a", "apps",
			"  path: ./a\n  sourceRef: {kind: ExternalArtifact, name: instance}\n"+
				revision),
		"entry/z.yaml": testutil.KustomizationYAML("z", "apps",
			"  path: ./z\n  sourceRef: {kind: ExternalArtifact, name: instance}\n"+
				revision),
		"entry/generator.yaml": "apiVersion: source.extensions.fluxcd.io/v1beta1\nkind: ArtifactGenerator\n" +
			"metadata: {name: generator, namespace: apps}\nspec:\n" +
			"  sources: [{alias: repo, kind: GitRepository, name: self}]\n" +
			"  artifacts:\n    - name: instance\n" +
			"      copy:\n" +
			"        - {from: '@repo/instances/a/', to: '@artifact/a/'}\n" +
			"        - {from: '@repo/instances/z/', to: '@artifact/z/'}\n",
		"instances/a/instance.yaml": instance + "./losing}\n",
		"instances/z/instance.yaml": instance + "./entry}\n",
		"losing/kustomization.yaml": "resources: []\n",
		"entry/workload.yaml":       testutil.KustomizationYAML("workload", "apps", "  path: ./workload\n"+revision),
		"workload/config.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: output, namespace: apps}\n" +
			"data: {value: " + value + "}\n",
	})
	return Tree{
		ID:       manifest.TreeID{Cluster: ".", Side: side},
		RepoRoot: root,
		Path:     filepath.Join(root, "entry"),
		SelfURLs: []string{url},
	}
}

func renderEntryArtifactConflict(t *testing.T, trees []Tree, order [2]string) []Rendered {
	t.Helper()
	invocation := prepareOrderingTrees(t, trees, &Config{CacheDir: t.TempDir(), Concurrency: 2})
	runs := invocation.results
	assert.FatalIf(t, len(runs) != len(trees), "got %d trees, want %d", len(runs), len(trees))
	producers := [2]manifest.NamedResource{
		testutil.KustomizationID("apps", order[0]),
		testutil.KustomizationID("apps", order[1]),
	}
	published := make([][2]chan struct{}, len(runs))
	for i, run := range runs {
		o := run.Orchestrator
		for position, id := range producers {
			assert.Equal(t, o.store.HasInventory(id), false)
			published[i][position] = make(chan struct{})
			t.Cleanup(o.store.AddListener(
				store.EventArtifactUpdated, completedInventorySignal(id, published[i][position]), false,
			))
		}
		o.controllers.Kustomization = &entryPublicationController{
			reconcileController: o.ksc,
			target:              producers[1],
			before: func(ctx context.Context) bool {
				waitForPublication(ctx, o.tasks, published[i][0])
				return ctx.Err() == nil
			},
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	invocation.renderTrees(ctx)
	for i, run := range runs {
		t.Cleanup(run.Result.Close)
		for position, id := range producers {
			select {
			case <-published[i][position]:
			default:
				t.Errorf("%v: publication gate still pending: completed inventory for %s", run.ID, id)
			}
		}
	}
	for _, run := range runs {
		assert.NoError(t, run.Err)
	}
	return runs
}

func entryArtifactWorkload(t *testing.T, run Rendered) map[string]any {
	t.Helper()
	instance := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain, Kind: "FluxInstance", Namespace: "apps", Name: "flux",
	}
	winner := testutil.KustomizationID("apps", "z")
	syncID := testutil.KustomizationID("apps", "self")
	workload := testutil.KustomizationID("apps", "workload")
	assert.Equal(t, run.store.EmissionOwner(instance), winner)
	application, valid := manifest.ApplicationFor(run.store.GetObject(instance))
	assert.Equal(t, valid, true)
	assert.Equal(t, application.Path, "./entry")
	assert.Equal(t, run.store.EmissionOwner(workload), syncID)
	var parents []manifest.NamedResource
	var declaration map[string]any
	for parent, docs := range outputByParent(run.Result.Manifests) {
		for _, doc := range docs {
			metadata := manifest.DocMetadata(doc)
			if manifest.DocKind(doc) == workload.Kind && metadata.Name == workload.Name &&
				metadata.Namespace == workload.Namespace {
				parents = append(parents, parent)
				declaration = doc
			}
		}
	}
	assert.Diff(t, parents, []manifest.NamedResource{syncID})
	return declaration
}
