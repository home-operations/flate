package orchestrator

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestQualifyReaders_StandaloneCommitSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		failedPeer bool
	}{
		{name: "standalone"},
		{name: "failed opposite tree", failedPeer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			before := &store.SourceArtifact{LocalPath: root, Revision: "base", FS: fstest.MapFS{
				"values.yaml": {Data: []byte("before")},
			}}
			after := &store.SourceArtifact{LocalPath: root, Revision: "head", FS: fstest.MapFS{
				"values.yaml": {Data: []byte("after")},
			}}
			changes, err := change.Detect(t.Context(), before, after, change.DetectConfig{})
			assert.NoError(t, err)
			id := manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}
			o := &Orchestrator{
				cfg:   treeConfig{Tree: Tree{ID: id, ExternalChanges: changes}},
				store: store.New(),
				index: &manifest.DiscoveryIndex{},
			}
			sourceID := (&manifest.GitRepository{Name: "pinned", Namespace: "apps"}).Named()
			pinned := &store.SourceArtifact{
				Provider: store.ProviderCommit, LocalPath: t.TempDir(), LocalRoot: root, Revision: after.Revision,
				FS: after.FS,
			}
			o.store.SetArtifact(sourceID, pinned)
			invocation := Invocation{
				byID:    map[manifest.TreeID]int{id: 0},
				results: []Rendered{{ID: id, Orchestrator: o}},
			}
			if tc.failedPeer {
				opposite := manifest.TreeID{Cluster: id.Cluster, Side: manifest.TreeBase}
				invocation.byID[opposite] = 1
				invocation.results = append(invocation.results, Rendered{ID: opposite})
			}
			assert.NoError(t, invocation.qualifyReaders(t.Context(), 0))
			delta, artifacts, _ := o.cfg.ExternalChanges.ForSource(sourceID)
			assert.FatalIf(t, (delta != nil) == tc.failedPeer,
				"pinned commit comparison present = %t, want %t", delta != nil, !tc.failedPeer)
			if delta != nil {
				assert.Equal(t, artifacts[manifest.TreeHead], pinned)
			}
		})
	}
}

func TestRenderTrees_ArtifactInputCurrentSelection(t *testing.T) {
	t.Parallel()
	generator := artifactWorkGeneratorID()
	artifact := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "generated",
	}
	consumer := testutil.KustomizationID("apps", "consumer")
	trees := make([]Tree, 0, 2)
	var full [2]*Result
	for side, value := range []string{"old", "new"} {
		tree := artifactWorkTree(t, value, manifest.TreeSide(side))
		trees = append(trees, tree)
		runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		full[side] = runs[0].Result
		assert.Equal(
			t,
			workCounts(full[side].Work, consumer, manifest.WorkKustomize),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
		assert.Equal(
			t,
			workCounts(full[side].Work, generator, manifest.WorkEvaluation),
			manifest.WorkCounts{Attempts: 1, Completed: 1},
		)
		assert.Equal(
			t,
			workCounts(
				full[side].Work,
				generator,
				manifest.WorkAcquisition,
			),
			manifest.WorkCounts{
				Attempts:          1,
				Completed:         1,
				LocalAcquisitions: 1,
			},
		)
		assert.Equal(t, runs[0].store.EmissionOwner(artifact), generator)
		payload, ok := runs[0].store.GetArtifact(artifact, store.ArtifactContent).(*store.SourceArtifact)
		if !ok {
			t.Fatal("full render did not publish generated content")
		}
		assert.Equal(t, payload.Key != "", true)
		for recordIndex := range full[side].Work {
			record := full[side].Work[recordIndex]
			assert.Equal(t, record.Key.Tree, tree.ID)
			assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
			if record.Key.Owner == consumer && record.Key.Phase == manifest.WorkKustomize {
				assert.Equal(t, record.Key.Source, artifact)
			}
			if record.Key.Owner == generator &&
				(record.Key.Phase == manifest.WorkEvaluation || record.Key.Phase == manifest.WorkAcquisition) {
				assert.Equal(t, record.Key.Source, manifest.NamedResource{
					Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "missing",
				})
			}
			if record.Key.Owner == generator && record.Key.Phase == manifest.WorkAcquisition {
				assert.Equal(t, record.Key.Input != "" && record.Key.Input != payload.Key, true)
			}
		}
		docs := outputByParent(full[side].Manifests)[consumer]
		assert.Equal(t, len(docs), 1)
		assert.Diff(t, docs[0]["data"], map[string]any{"value": value})
	}
	assertArtifactSelection(t, trees, full)
	for _, tc := range []struct {
		name    string
		missing manifest.TreeSide
	}{
		{name: "removal", missing: manifest.TreeHead},
		{name: "reverse removal", missing: manifest.TreeBase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assertArtifactRemoval(t, tc.missing, generator, artifact)
		})
	}
}

type generatedReaderCase struct {
	name                                              string
	siblingOutput, providerNamespace, targetNamespace string
	sole                                              bool
}

func TestRenderTrees_NamedGeneratedSourceReader(t *testing.T) {
	t.Parallel()
	consumer := testutil.KustomizationID("apps", "consumer")
	for _, tc := range []generatedReaderCase{
		{name: "direct"},
		{name: "generated input", siblingOutput: "relay", providerNamespace: "infra"},
		{name: "competing generator", siblingOutput: "generated", providerNamespace: "apps"},
		{name: "provider in another namespace", siblingOutput: "generated", providerNamespace: "infra"},
		{
			name: "generator targeting another namespace", siblingOutput: "generated",
			providerNamespace: "infra", targetNamespace: "infra",
		},
		{name: "patched generator", siblingOutput: "unpatched", providerNamespace: "apps"},
		{name: "competing template", siblingOutput: "{workload}", providerNamespace: "infra", targetNamespace: "infra"},
		{name: "sole template", siblingOutput: "{workload}", providerNamespace: "infra", targetNamespace: "infra", sole: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			values := []string{"old", "new"}
			trees := make([]Tree, len(values))
			for side, value := range values {
				direct := value
				if tc.siblingOutput != "" {
					direct = "unchanged"
				}
				tree := artifactWorkTree(t, direct, manifest.TreeSide(side))
				bootstrap := manifesttest.KustomizationFrom(
					"apps", "bootstrap", "./flux", manifesttest.GitSource("", "missing"),
				)
				testutil.WriteManifests(t, tree.RepoRoot, "flux/bootstrap.yaml", bootstrap)
				resources := []string{"bootstrap.yaml", "generator.yaml", "consumer.yaml"}
				if tc.siblingOutput != "" {
					tc.writeCompetingGenerator(t, tree.RepoRoot, value)
					resources = append(resources, "sibling.yaml")
				}
				testutil.WriteFile(t, tree.RepoRoot, "flux/kustomization.yaml", manifesttest.Resources(resources...))
				trees[side] = tree
			}
			for _, inputs := range [][]Tree{trees[1:], trees} {
				runs, err := renderTreesForTest(t.Context(), t, inputs, Config{
					Concurrency: 2,
					Selection: selection.Request{
						Changed: len(inputs) == 2,
						Roots:   []manifest.NamedResource{consumer},
					},
				})
				assert.NoError(t, err)
				assert.Equal(t, len(runs), len(inputs))
				for _, run := range runs {
					assert.NoError(t, run.Err)
					docs := outputByParent(run.Result.Manifests)[consumer]
					assert.FatalIf(t, len(docs) != 1, "got %d generated documents, want one", len(docs))
					assert.Diff(t, docs[0]["data"], map[string]any{"value": values[run.ID.Side]})
				}
			}
		})
	}
}

func (tc *generatedReaderCase) writeCompetingGenerator(t *testing.T, root, value string) {
	t.Helper()
	sibling := artifactWorkGenerator("sibling")
	sibling.Name = "sibling"
	if tc.sole {
		testutil.WriteManifests(t, root, "flux/generator.yaml", artifactWorkGenerator("unrelated"))
	}
	if tc.siblingOutput == "relay" {
		generator := artifactWorkGenerator("generated")
		generator.Spec.Sources[0].Name = tc.siblingOutput
		generator.Spec.Sources[0].Kind = sourcev1.ExternalArtifactKind
		generator.Spec.OutputArtifacts[0].Copy = []watcherv1.CopyOperation{{From: "@repo/**", To: "@artifact/"}}
		first := generator.DeepCopy()
		first.Name = "bridge"
		first.Spec.OutputArtifacts[0].Name = "middle"
		generator.Spec.Sources[0].Name = "middle"
		testutil.WriteManifests(t, root, "flux/generator.yaml", first, generator)
	}
	if tc.siblingOutput == "{workload}" {
		sibling.Spec.PathPattern = "@repo/parents/{sibling}"
		sibling.Spec.OutputArtifacts[0].Name = "{sibling}"
		testutil.WriteFile(t, root, "parents/sibling/marker", "sibling")
	}
	sibling.Spec.OutputArtifacts[0].Copy = []watcherv1.CopyOperation{
		{From: "@repo/sibling/**", To: "@artifact/"},
	}
	owner := manifesttest.KustomizationFrom(
		tc.providerNamespace, "provider", "./producer", kustomizev1.CrossNamespaceSourceReference{
			Kind: sourcev1.ExternalArtifactKind, Name: sibling.Name, Namespace: sibling.Namespace,
		},
	)
	owner.Spec.TargetNamespace = tc.targetNamespace
	testutil.WriteManifests(t, root, "flux/sibling.yaml", sibling, owner)
	output := tc.siblingOutput
	winner := artifactWorkGenerator(output)
	winner.Name = "winner"
	if output == "{workload}" {
		winner.Spec.PathPattern = "@repo/pattern/{workload}"
		testutil.WriteFile(t, root, "pattern/generated/marker", "generated")
	}
	winner.Spec.Sources[0].Namespace = "apps"
	winner.Spec.OutputArtifacts[0].Namespace = "apps"
	winner.Spec.OutputArtifacts[0].Copy = []watcherv1.CopyOperation{{From: "@repo/winner/**", To: "@artifact/"}}
	testutil.WriteManifests(t, root, "sibling/producer/generator.yaml", winner)
	recipe := types.Kustomization{Resources: []string{"generator.yaml"}}
	if output == "unpatched" {
		winner.Spec.OutputArtifacts[0].Name = "generated"
		recipe.Patches = []types.Patch{{Patch: manifesttest.YAML(winner)}}
	}
	testutil.WriteFile(t, root, "sibling/producer/kustomization.yaml", manifesttest.YAML(recipe))
	testutil.WriteFile(t, root, "winner/app/app/package/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "winner/app/app/package/cm.yaml", manifesttest.ConfigMap(
		"apps", "generated-output", map[string]string{"value": value},
	))
}

func TestRenderTrees_ArtifactInputUnreadCopy(t *testing.T) {
	t.Parallel()
	generator := artifactWorkGeneratorID()
	trees := make([]Tree, 2)
	for side, value := range []string{"old", "new"} {
		trees[side] = artifactWorkTree(t, "old", manifest.TreeSide(side))
		testutil.WriteFile(t, trees[side].RepoRoot, "app/shared/unread.txt", value)
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
	assert.NoError(t, err)
	for _, run := range runs {
		for _, name := range []string{"consumer", "second", "unrelated"} {
			id := testutil.KustomizationID("apps", name)
			assert.Equal(t, workCounts(run.Result.Work, id, manifest.WorkKustomize), manifest.WorkCounts{})
		}
		assert.Equal(t, workCounts(run.Result.Work, generator, manifest.WorkAcquisition).Completed, uint64(1))
	}
}

func assertArtifactRemoval(
	t *testing.T, missing manifest.TreeSide, generator, artifact manifest.NamedResource,
) {
	t.Helper()
	consumer := testutil.KustomizationID("apps", "consumer")
	ctx := t.Context()
	r, err := NewInvocation(ctx, Config{CacheDir: t.TempDir(), RecordWork: true, Concurrency: 2})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.Close()) })
	var trees [2]Tree
	for side := range trees {
		tree := artifactWorkTree(t, "old", manifest.TreeSide(side))
		if manifest.TreeSide(side) == missing {
			generatorPath := filepath.Join(tree.Path, "generator.yaml")
			assert.NoError(t, os.Remove(generatorPath))
			testutil.WriteManifests(t, tree.RepoRoot, "factory/generator.yaml", artifactWorkGenerator("replacement"))
			testutil.WriteFile(t, tree.RepoRoot, "factory/kustomization.yaml", manifesttest.Resources("generator.yaml"))
			testutil.WriteManifests(
				t,
				tree.RepoRoot,
				"flux/factory.yaml",
				manifesttest.Kustomization("apps", "factory", "./factory"),
			)
		}
		trees[side] = tree
	}
	inputs := source.NewHTTPInputs(r.Config.Cache, r.Config.Network, r.budget)
	t.Cleanup(inputs.Close)
	r.trees, err = r.prepareTrees(ctx, trees[:], &inputs)
	assert.NoError(t, err)
	r.results = make([]Rendered, len(r.trees))
	r.stores = make([]*store.Store, len(r.trees))
	r.byID = make(map[manifest.TreeID]int, len(r.trees))
	t.Cleanup(r.stopRemaining)
	r.discoverTrees(ctx)
	r.Config.projections.Clear()
	assert.NoError(t, r.stopFailedDiscovery())
	peer := r.results[missing].Orchestrator
	assert.FatalIf(t, !peer.loader.IsFileIndexed(generator), "missing-side generator is absent from discovery")
	assert.Equal(t, peer.store.GetObject(generator), manifest.BaseManifest(nil))
	assert.Equal(t, peer.store.GetArtifact(artifact, store.ArtifactContent), store.Artifact(nil))

	present := 1 - int(missing)
	assert.NoError(t, r.qualifyReaders(ctx, 0))
	r.prepareSession(ctx, present)
	assert.NoError(t, r.results[present].Err)
	assert.FatalIf(
		t,
		r.stores[present].GetArtifact(artifact, store.ArtifactContent) == nil,
		"present side did not publish output",
	)
	assert.NoError(t, r.qualifyReaders(ctx, 0))
	comparison, generated := peer.cfg.ExternalChanges.CompareSource(artifact, missing, nil, nil)
	assert.Equal(t, generated, true)
	assert.Equal(t, comparison, change.Comparison{})

	pair := change.SourcePair{
		Stores:  [2]*store.Store{r.stores[0], r.stores[1]},
		Indexes: [2]*manifest.DiscoveryIndex{r.results[0].index, r.results[1].index},
	}
	control := &artifactInventoryControl{
		reconcileController: peer.controllers.ArtifactGenerator,
		before: func(ctx context.Context) {
			_, _, partial := peer.store.GetEmission(generator)
			defer partial.Finish()
			peer.store.RecordEmitted(generator, &partial, nil)
			inventory, ok := peer.store.GetArtifact(generator, store.ArtifactContent).(*store.Emission)
			if !ok || inventory.Complete {
				t.Error("expected a current partial inventory")
			}
			paired, qualifyErr := change.Qualify(ctx, nil, pair, manifest.WorkScope{})
			if qualifyErr != nil {
				t.Error(qualifyErr)
				return
			}
			read, isGenerated := paired.CompareSource(artifact, missing, nil, nil)
			assert.Equal(t, isGenerated, true)
			assert.Equal(t, read, change.Comparison{})
		},
	}
	peer.controllers.ArtifactGenerator = control
	assert.NoError(t, r.constructTrees(ctx))
	peer.controllers.ArtifactGenerator = control.reconcileController
	assert.Equal(t, control.called, true)
	assert.FatalIf(t, peer.store.GetObject(generator) == nil, "discovery did not load the peer generator")
	inventory, ok := peer.store.GetArtifact(generator, store.ArtifactContent).(*store.Emission)
	assert.FatalIf(
		t,
		!ok || !inventory.Complete || !inventory.OutputReads.Valid(),
		"expected current complete inventory",
	)
	comparison, generated = peer.cfg.ExternalChanges.CompareSource(artifact, missing, nil, nil)
	assert.Equal(t, generated, true)
	assert.Equal(t, comparison, change.Comparison{Known: true, Changed: true})

	r.completeDiscovery(ctx)
	assert.NoError(t, r.qualifyDeclarations(ctx))
	r.installAdmission(ctx)
	r.renderTrees(ctx)
	for side, run := range r.results {
		want := manifest.WorkCounts{Attempts: 1, Completed: 1}
		docs := outputByParent(run.Result.Manifests)[consumer]
		status, _ := r.stores[side].GetStatus(consumer)
		assert.Equal(t, workCounts(run.Result.Work, generator, manifest.WorkEvaluation), want)
		if manifest.TreeSide(side) == missing {
			assert.Equal(t, run.Err != nil, true)
			assert.Equal(t, workCounts(run.Result.Work, consumer, manifest.WorkKustomize), manifest.WorkCounts{})
			assert.Equal(t, len(docs), 0)
			assert.Equal(t, status.Outcome(), store.OutcomeBlocked)
			assert.Diff(t, status.BlockedBy(), []manifest.NamedResource{artifact})
			continue
		}
		assert.NoError(t, run.Err)
		assert.Equal(t, workCounts(run.Result.Work, consumer, manifest.WorkKustomize), want)
		assert.Equal(t, len(docs), 1)
		assert.Diff(t, docs[0]["data"], map[string]any{"value": "old"})
		assert.Equal(t, status.Outcome(), store.OutcomePassed)
	}
}

type artifactInventoryControl struct {
	reconcileController

	before func(context.Context)
	once   sync.Once
	called bool
}

func (c *artifactInventoryControl) ReconcileNode(
	ctx context.Context, id manifest.NamedResource, level manifest.DrainLevel, previous schedule.Result,
) *base.Execution {
	c.once.Do(func() {
		c.called = true
		c.before(ctx)
	})
	return c.reconcileController.ReconcileNode(ctx, id, level, previous)
}

func artifactWorkGeneratorID() manifest.NamedResource {
	return manifest.NamedResource{
		Group:     watcherv1.GroupVersion.Group,
		Kind:      watcherv1.ArtifactGeneratorKind,
		Namespace: "apps",
		Name:      "generator",
	}
}

func artifactWorkGenerator(output string) *watcherv1.ArtifactGenerator {
	return &watcherv1.ArtifactGenerator{
		Name:      "generator",
		Namespace: "apps",
		Spec: watcherv1.ArtifactGeneratorSpec{
			Sources: []watcherv1.SourceReference{
				{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "missing"},
			},
			OutputArtifacts: []watcherv1.OutputArtifact{
				{
					Name: output,
					Copy: []watcherv1.CopyOperation{{From: "@repo/app/", To: "@artifact/app/"}},
				},
			},
		},
	}
}

func artifactWorkTree(t *testing.T, value string, side manifest.TreeSide) Tree {
	t.Helper()
	files := map[string]string{
		"flux/generator.yaml": manifesttest.YAML(artifactWorkGenerator("generated")),

		"flux/consumer.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"consumer",
				"./app/app/package",
				kustomizev1.CrossNamespaceSourceReference{
					Kind: sourcev1.ExternalArtifactKind,
					Name: "generated",
				},
			),
		),

		"flux/second.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"second",
				"./app/app/second",
				kustomizev1.CrossNamespaceSourceReference{
					Kind: sourcev1.ExternalArtifactKind,
					Name: "generated",
				},
			),
		),

		"flux/unrelated.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"unrelated",
				"./app/app/unrelated",
				kustomizev1.CrossNamespaceSourceReference{
					Kind: sourcev1.ExternalArtifactKind,
					Name: "generated",
				},
			),
		),

		"flux/stable.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "stable", "./stable")),

		"app/package/kustomization.yaml": manifesttest.Resources("../shared"),
		"app/second/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{Resources: []string{"../shared"}, NameSuffix: "-second"},
		),
		"app/shared/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"app/shared/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "generated-output", map[string]string{"value": value}),
		),

		"app/unrelated/kustomization.yaml": manifesttest.Resources("cm.yaml"),
		"app/unrelated/cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("apps", "unrelated-output", nil)),

		"stable/kustomization.yaml": manifesttest.Resources("cm.yaml"),

		"stable/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "stable-output", nil)),
	}
	root := testutil.WriteTree(t, files)
	return Tree{ID: manifest.TreeID{Cluster: ".", Side: side}, RepoRoot: root, Path: filepath.Join(root, "flux")}
}

func assertArtifactSelection(t *testing.T, trees []Tree, full [2]*Result) {
	t.Helper()
	stable := testutil.KustomizationID("apps", "stable")
	consumer := testutil.KustomizationID("apps", "consumer")
	second := testutil.KustomizationID("apps", "second")
	unrelated := testutil.KustomizationID("apps", "unrelated")
	generator := artifactWorkGeneratorID()
	artifact := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "generated",
	}
	var first []byte
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		outputs := make([][]manifest.DocumentBatch, 0, len(runs))
		for _, run := range runs {
			assert.Diff(
				t,
				visibleWitnessOutput(run.Result),
				witnessOutput(full[run.ID.Side], []manifest.NamedResource{consumer, second, generator}),
			)
			assert.Equal(t, len(outputByParent(run.Result.Manifests)[stable]), 0)
			for _, id := range []manifest.NamedResource{stable, unrelated} {
				assert.Equal(t, workCounts(run.Result.Work, id, manifest.WorkKustomize), manifest.WorkCounts{})
			}
			for _, id := range []manifest.NamedResource{consumer, second} {
				assert.Equal(
					t, workCounts(run.Result.Work, id, manifest.WorkKustomize),
					manifest.WorkCounts{Attempts: 1, Completed: 1},
				)
			}
			assert.Equal(
				t,
				workCounts(run.Result.Work, generator, manifest.WorkEvaluation),
				manifest.WorkCounts{Attempts: 1, Completed: 1},
			)
			assert.Equal(
				t,
				workCounts(run.Result.Work, generator, manifest.WorkAcquisition),
				manifest.WorkCounts{Attempts: 1, Completed: 1, LocalAcquisitions: 1},
			)
			assert.Equal(t, run.store.GetArtifact(artifact, store.ArtifactContent) != nil, true)
			for recordIndex := range run.Result.Work {
				record := run.Result.Work[recordIndex]
				assert.Equal(t, record.Key.Tree, run.ID)
				assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
			}
			outputs = append(outputs, run.Result.Manifests)
		}
		body, err := json.Marshal(outputs)
		assert.NoError(t, err)
		if repeat == 0 {
			first = body
		} else {
			assert.Equal(t, string(body), string(first))
		}
	}
}

func TestPromotionChildren_KeepEachPackageOwnerAndSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources())
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := loader.New(st)
	l.SourceRoot = root
	app := filepath.Join(root, "app")
	_, err := l.Load(t.Context(), app, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	want := map[manifest.NamedResource]store.Child{}
	for _, ns := range []string{"first", "second"} {
		gitSource := &manifest.GitRepository{Name: "input", Namespace: ns}
		st.AddObject(gitSource)
		st.SetArtifact(gitSource.Named(), input)
		owner := &manifest.Kustomization{Name: "package", Namespace: ns, Path: "./app"}
		owner.SourceRef.Kind, owner.SourceRef.Name = gitSource.Named().Kind, gitSource.Name
		st.AddObject(owner)
		support := new(store.ReadSet)
		support.Init(st, owner.Named(), nil)
		support.GetArtifact(gitSource.Named(), store.ArtifactContent)
		support.GetDeclaration(owner.Named())
		t.Cleanup(support.Retire)
		child := &manifest.HelmRelease{Name: "demo", Namespace: ns}
		_, _, registrationErr := l.RegisterBuilt(t.Context(), loader.BuiltInput{
			Owner: owner.Named(), Source: gitSource.Named(), Root: app, Support: support,
		}, []store.Child{{Obj: child}})
		assert.NoError(t, registrationErr)
		want[child.Named()] = store.Child{
			Obj: child,
			Productions: []manifest.Production{
				{Owner: owner.Named(), Source: gitSource.Named(), File: "app/kustomization.yaml"},
			},
		}
		assert.Equal(t, st.GetDeclaration(child.Named()), nil)
	}
	o := &Orchestrator{loader: l, store: st, index: l.Index}
	for range 2 {
		got := o.promotionChildren()
		assert.Equal(t, len(got), len(want))
		for id, child := range want {
			assert.Equal(t, got[id].Obj, child.Obj)
			assert.Diff(t, got[id].Productions, child.Productions)
		}
	}
}

func TestKustomizeInputPair_RetiresReplacedDeclarations(t *testing.T) {
	t.Parallel()
	artifact := (&manifest.ExternalArtifact{Name: "generated", Namespace: "apps"}).Named()
	before := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "app"}
	after := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "previous"}
	for _, ks := range []*manifest.Kustomization{before, after} {
		ks.SourceRef.Kind, ks.SourceRef.Name = artifact.Kind, artifact.Name
	}
	var facts selection.SourceFacts
	facts.Source, facts.Context.Side = artifact, manifest.TreeHead
	facts.Snapshots[0] = &store.SourceArtifact{Content: "base", FS: fstest.MapFS{
		"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("../inputs/removed.yaml"))},
		"inputs/removed.yaml":    {},
	}}
	facts.Snapshots[1] = &store.SourceArtifact{Content: "head", FS: fstest.MapFS{
		"previous/kustomization.yaml": {Data: []byte(manifesttest.Resources("../inputs/previous.yaml"))},
		"next/kustomization.yaml":     {Data: []byte(manifesttest.Resources("../inputs/next.yaml"))},
		"inputs/previous.yaml":        {},
		"inputs/next.yaml":            {},
	}}
	id := before.Named()
	generator := &manifest.RawObject{
		APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
		Kind:       manifest.KindArtifactGenerator, Name: "generator", Namespace: "apps",
	}
	output := &manifest.ExternalArtifact{Name: "generated", Namespace: "apps"}
	var pair [2]*loader.Loader
	var sources change.SourcePair
	for side, ks := range []*manifest.Kustomization{before, after} {
		st := store.New()
		st.AddObject(generator)
		st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: fstest.MapFS{}})
		st.RecordEmitted(generator.Named(), &store.Emission{
			Complete: true, Children: []store.Child{{Obj: output}},
		}, map[manifest.NamedResource]*store.SourceArtifact{artifact: facts.Snapshots[side]})
		pair[side] = loader.New(st)
		pair[side].Index.Records[id] = manifest.DiscoveryRecord{Declaration: ks}
		sources.Stores[side], sources.Indexes[side] = st, pair[side].Index
	}
	unresolved, otherSource, fragment := id, id, id
	unresolved.Name, otherSource.Name, fragment.Name = "unresolved", "other-source", "fragment"
	other := before.Clone()
	other.Name, other.SourceRef.Name = otherSource.Name, "other"
	pair[0].Index.Records[unresolved] = manifest.DiscoveryRecord{}
	pair[0].Index.Records[otherSource] = manifest.DiscoveryRecord{Declaration: other}
	pair[0].Index.Records[fragment] = manifest.DiscoveryRecord{
		Declaration: &manifest.Kustomization{Name: fragment.Name, Namespace: fragment.Namespace},
	}

	comparison, err := change.Qualify(t.Context(), nil, sources, manifest.WorkScope{})
	assert.NoError(t, err)
	_, facts.Snapshots, _ = comparison.ForSource(artifact)
	loader.BindReferenceReads(t.Context(), pair, comparison, kustomize.CaptureInputs)
	for ref := range manifest.References(after, manifest.ReferenceRelations) {
		request := selection.SourceReadRequest{Reference: &ref, Input: facts.Snapshots[0], Peer: true}
		request.Reader = unresolved
		assert.Diff(t, pair[1].ReadReference(t.Context(), &request), selection.SourceReadPaths{Handled: true})
		request.Reader = otherSource
		empty := selection.SourceReadPaths{Handled: true, Complete: true}
		assert.Diff(t, pair[1].ReadReference(t.Context(), &request), empty)
		request.Reader = fragment
		assert.Diff(t, pair[1].ReadReference(t.Context(), &request), empty)
		request.Reader.Name = "absent"
		assert.Diff(t, pair[1].ReadReference(t.Context(), &request), empty)
	}
	read := func(object manifest.BaseManifest) ([2]selection.SourceReadPaths, bool) {
		var paths [2]selection.SourceReadPaths
		for ref := range manifest.References(after, manifest.ReferenceRelations) {
			for side, input := range facts.Snapshots {
				paths[side] = pair[1].ReadReference(t.Context(), &selection.SourceReadRequest{
					Reader: id, Declaration: object, Reference: &ref, Input: input, Peer: side == 0,
				})
			}
		}
		return paths, paths[0].Complete && paths[1].Complete
	}
	paths, complete := read(nil)
	assert.Equal(t, complete, true)
	assert.Diff(t, paths[0].Files, []string{"app/kustomization.yaml", "inputs/removed.yaml"})
	assert.Diff(t, paths[1].Files, []string{"inputs/previous.yaml", "previous/kustomization.yaml"})

	replacement := after.Clone()
	replacement.Path = "missing"
	paths, complete = read(replacement)
	assert.Equal(t, complete, false)
	assert.Diff(t, paths[0].Files, []string{"app/kustomization.yaml", "inputs/removed.yaml"})
	assert.Equal(t, len(paths[1].Files), 0)

	successor := replacement.Clone()
	successor.Path = "next"
	paths, complete = read(successor)
	assert.Equal(t, complete, true)
	assert.Diff(t, paths[1].Files, []string{"inputs/next.yaml", "next/kustomization.yaml"})

	guard := &manifest.ConfigMap{Name: "input", Namespace: "apps"}
	pair[0].Store.AddObject(guard)
	var reads store.ReadSet
	reads.Init(pair[0].Store, artifact, nil)
	t.Cleanup(reads.Retire)
	reads.GetObject(guard.Named())
	facts.Snapshots[0] = facts.Snapshots[0].WithReads(&reads)
	pair[0].Store.AddObject(&manifest.ConfigMap{
		Name: "input", Namespace: "apps", Data: map[string]any{"value": "new"},
	})
	paths, complete = read(successor)
	assert.Equal(t, complete, false)
	assert.Equal(t, len(paths[0].Files), 0)
	assert.Diff(t, paths[1].Files, []string{"inputs/next.yaml", "next/kustomization.yaml"})

	pair[0].Store.AddObject(before)
	facts.Snapshots[0] = &store.SourceArtifact{Content: "base-republished", FS: fstest.MapFS{
		"app/kustomization.yaml":  {Data: []byte(manifesttest.Resources("../inputs/replacement.yaml"))},
		"inputs/replacement.yaml": {},
	}}
	paths, complete = read(successor)
	assert.Equal(t, complete, true)
	wantBase := []string{"app/kustomization.yaml", "inputs/replacement.yaml"}
	assert.Diff(t, paths[0].Files, wantBase)
	assert.Diff(t, paths[1].Files, []string{"inputs/next.yaml", "next/kustomization.yaml"})

	peerClosed := make(chan struct{})
	t.Run("peer closes", func(t *testing.T) {
		t.Parallel()
		pair[0].Close()
		close(peerClosed)
	})
	t.Run("read after peer closes", func(t *testing.T) {
		t.Parallel()
		<-peerClosed
		observed, known := read(successor)
		assert.Equal(t, known, true)
		assert.Diff(t, observed[0].Files, wantBase)
	})
}
