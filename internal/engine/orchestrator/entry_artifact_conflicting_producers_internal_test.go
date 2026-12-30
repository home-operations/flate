package orchestrator

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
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
	metadata := &kustomizev1.CommonMetadata{Labels: map[string]string{"revision": value}}
	instance := func(path string) string {
		return manifesttest.YAML(
			&fluxopv1.FluxInstance{
				Name:      "flux",
				Namespace: "apps",
				Labels:    metadata.Labels,
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Name: "self",
						Kind: sourcev1.GitRepositoryKind,
						URL:  url,
						Ref:  "refs/heads/main",
						Path: path,
					},
				},
			},
		)
	}
	ownerInput := func(name string) string {
		owner := manifesttest.Kustomization("apps", name, "./"+name)
		owner.Spec.CommonMetadata = metadata
		if name != "workload" {
			owner.Spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{
				Kind: sourcev1.ExternalArtifactKind,
				Name: "instance",
			}
		}
		return manifesttest.YAML(owner)
	}
	root := testutil.WriteTree(t, map[string]string{
		"entry/source.yaml": manifesttest.YAML(manifesttest.GitRepository("apps", "self", url)),
		"entry/a.yaml":      ownerInput("a"),
		"entry/z.yaml":      ownerInput("z"),

		"entry/generator.yaml": manifesttest.YAML(
			&watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec: watcherv1.ArtifactGeneratorSpec{
					Sources: []watcherv1.SourceReference{
						{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "self"},
					},
					OutputArtifacts: []watcherv1.OutputArtifact{
						{
							Name: "instance",
							Copy: []watcherv1.CopyOperation{
								{From: "@repo/instances/a/", To: "@artifact/a/"},
								{From: "@repo/instances/z/", To: "@artifact/z/"},
							},
						},
					},
				},
			},
		),
		"instances/a/instance.yaml": instance("./losing"),
		"instances/z/instance.yaml": instance("./entry"),
		"losing/kustomization.yaml": manifesttest.Resources(),
		"entry/workload.yaml":       ownerInput("workload"),
		"workload/config.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "output", map[string]string{"value": value}),
		),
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
		Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: "flux",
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
