package orchestrator

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	enginesource "github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDeclarationPair_RoutesReadersWithAuthoritativeComparison(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		entry   bool
		missing bool
	}{
		{name: "declarations"},
		{name: "entries", entry: true},
		{name: "entries_missing_peer", entry: true, missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testDeclarationReaderPair(t, tc.entry, tc.missing)
		})
	}
}

func testDeclarationReaderPair(t *testing.T, entry, missing bool) {
	t.Helper()
	ctx := t.Context()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "./app"}
	child := testutil.HelmReleaseID("apps", "reader")
	var trees [2]*Orchestrator
	for side, content := range []string{"base", "head"} {
		root := t.TempDir()
		testutil.WriteFile(t, root, "app/trigger.txt", content)
		testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources())
		tree, err := newTestOrchestrator(t, Tree{
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}, Config{CacheDir: t.TempDir(), Concurrency: 2, Selection: selection.Request{Changed: true}})
		assert.NoError(t, err)
		tree.store.SetArtifact(manifest.BootstrapSourceID, tree.cfg.Input)
		tree.store.AddObject(parent)
		tree.index = tree.loader.Index
		tree.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{
			parent.Named(): {File: "parent.yaml", Authored: parent.Named(), Inputs: []string{"app/trigger.txt"}},
			child:          {File: "child.yaml", Authored: child, Parent: parent.Named()},
		}
		tree.store.SetDiscoveryIndex(tree.index)
		trees[side] = tree
	}

	if entry {
		var branches [2]pairedDAG
		for side, tree := range trees {
			tree.selection.DeferEntryComparison(&selection.EntryApplicationPair{
				{{Patched: true}}, {{Patched: true}},
			})
			assert.Equal(t, tree.selection.EntryComparisonPending(), true)
			if missing && side == int(manifest.TreeHead) {
				continue
			}
			tree.entryBinding.Producer = parent.Named()
			tree.store.RecordEmitted(parent.Named(), &store.Emission{Complete: true}, nil)
			output, _ := tree.store.GetArtifact(parent.Named(), store.ArtifactContent).(*store.Emission)
			assert.FatalIf(t, output == nil || !output.Complete, "side %d has no completed entry", side)
			tree.configureControllers()
			done, err := tree.beginDAG(ctx)
			assert.NoError(t, err)
			t.Cleanup(func() {
				defer done()
				assert.NoError(t, tree.finishDAG(context.WithoutCancel(ctx), nil))
				assert.Equal(t, tree.tasks.Failures(), 0)
			})
		}
		comparison := pairedDeclarationComparison{trees: trees, branches: &branches, entry: true}
		comparison.compare(ctx, nil)
		for side, tree := range trees {
			assert.NoError(t, branches[side].err)
			assert.Equal(t, tree.selection.EntryComparisonPending(), false)
		}
	} else {
		for side, tree := range trees {
			assert.NoError(t, tree.qualifyDeclarationPair(ctx, trees[1-side], nil, false))
		}
	}

	changes := trees[manifest.TreeHead].cfg.ExternalChanges
	assert.Equal(t, changes, trees[manifest.TreeBase].cfg.ExternalChanges)
	if missing {
		assert.Equal(t, changes, (*change.Set)(nil))
		return
	}
	delta, _, _ := changes.ForSource(manifest.BootstrapSourceID)
	assert.Equal(t, delta.Contains("app/trigger.txt"), true)
	_, routed := maps.Collect(delta.Inputs(manifest.NamedResource{}))[child]
	assert.Equal(t, routed, false)
}

func TestPatchedOrderingOwners_SurvivingIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		side    manifest.TreeSide
		indexed bool
	}{
		{name: "base store", side: manifest.TreeBase},
		{name: "head store", side: manifest.TreeHead},
		{name: "base index", side: manifest.TreeBase, indexed: true},
		{name: "head index", side: manifest.TreeHead, indexed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			owners := [2]*manifest.Kustomization{
				{Name: "before", Namespace: "apps", Path: "./db"},
				{Name: "after", Namespace: "apps", Path: "db"},
			}
			var trees [2]*Orchestrator
			for side, owner := range owners {
				st := store.New()
				st.AddObject(owner)
				st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
					FS: fstest.MapFS{"db/obj.yaml": {}},
				})
				l := loader.New(st)
				t.Cleanup(l.Close)
				trees[side] = &Orchestrator{store: st, loader: l}
			}
			before, after := owners[0].Named(), owners[1].Named()
			candidates := [2][]manifest.NamedResource{{before}, {after}}
			assert.Diff(
				t, testPairedOrderingOwners(t, trees, candidates, false), [][2]manifest.NamedResource{{before, after}},
			)
			assert.Diff(t, testPairedOrderingOwners(t,
				[2]*Orchestrator{trees[1], trees[0]}, [2][]manifest.NamedResource{{after}, {before}}, false,
			), [][2]manifest.NamedResource{{after, before}})

			survivor := *owners[1-tc.side]
			survivor.Path = "./other"
			id := survivor.Named()
			tree := trees[tc.side]
			if tc.indexed {
				tree.loader.Index.Records[id] = manifest.DiscoveryRecord{Declaration: &survivor}
			} else {
				tree.store.AddObject(&survivor)
			}
			assert.Equal(t, tree.store.GetObject(id) == nil, tc.indexed)
			assert.Equal(t, tree.loader.CatalogObject(id) != nil, true)

			same := [][2]manifest.NamedResource{{id, id}}
			assert.Diff(t, testPairedOrderingOwners(t, trees, candidates, false), same)
			assert.Diff(t, testPairedOrderingOwners(t,
				[2]*Orchestrator{trees[1], trees[0]}, [2][]manifest.NamedResource{{after}, {before}}, false,
			), same)

			other := 1 - int(tc.side)
			candidates[tc.side] = nil
			assert.Diff(t, testPairedOrderingOwners(t, trees, candidates, false), same)
			var settled [][2]manifest.NamedResource
			if !tc.indexed {
				settled = same
			}
			assert.Diff(t, testPairedOrderingOwners(t, trees, candidates, true), settled)
			candidates[tc.side], candidates[other] = []manifest.NamedResource{owners[tc.side].Named()}, nil
			assert.Equal(t, len(testPairedOrderingOwners(t, trees, candidates, false)), 0)
		})
	}
}

func TestOrderingPackageOwners_Unique(t *testing.T) {
	t.Parallel()
	first := &manifest.Kustomization{Name: "first", Namespace: "apps", Path: "./db"}
	second := &manifest.Kustomization{Name: "second", Namespace: "apps", Path: "db"}
	third := &manifest.Kustomization{Name: "third", Namespace: "apps", Path: "./other"}
	source := manifest.BootstrapSourceID
	st := store.New()
	st.SetArtifact(source, &store.SourceArtifact{FS: fstest.MapFS{"db/obj.yaml": {}, "other/obj.yaml": {}}})
	l := loader.New(st)
	t.Cleanup(l.Close)
	objects := make([]selection.OccurrenceFacts, 0, 5)
	for _, obj := range []*manifest.Kustomization{first, first, second, second, third} {
		objects = append(objects, l.ProducerFacts(obj).Occurrence)
	}
	tree := &Orchestrator{store: st, loader: l}
	owners, err := tree.orderingPackageOwners(t.Context(), objects)
	assert.NoError(t, err)
	assert.Diff(t, owners, map[orderingPackage]manifest.NamedResource{
		{source, "db"}:    {},
		{source, "other"}: third.Named(),
	})
}

func TestPairedOrderingOwners_PhysicalPackages(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, headPath string
		pair           bool
	}{
		{name: "different physical package", headPath: "inputs"},
		{name: "same physical package", headPath: "nested/inputs", pair: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var trees [2]*Orchestrator
			var candidates [2][]manifest.NamedResource
			for side, packagePath := range [2]string{"jump/../inputs", tc.headPath} {
				root := t.TempDir()
				testutil.WriteFile(t, root, "inputs/object.yaml", "")
				testutil.WriteFile(t, root, "nested/child/object.yaml", "")
				testutil.WriteFile(t, root, "nested/inputs/object.yaml", "")
				if side == 0 {
					assert.NoError(t, os.Symlink("nested/child", filepath.Join(root, "jump")))
				}
				owner := &manifest.Kustomization{
					Name: [2]string{"before", "after"}[side], Namespace: "apps", Path: packagePath,
				}
				st := store.New()
				st.AddObject(owner)
				st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: os.DirFS(root)})
				l := loader.New(st)
				t.Cleanup(l.Close)
				trees[side] = &Orchestrator{store: st, loader: l}
				candidates[side] = []manifest.NamedResource{owner.Named()}
			}
			var want [][2]manifest.NamedResource
			if tc.pair {
				want = [][2]manifest.NamedResource{{candidates[0][0], candidates[1][0]}}
			}
			assert.Diff(t, testPairedOrderingOwners(t, trees, candidates, false), want)
		})
	}
}

func testPairedOrderingOwners(
	t *testing.T, trees [2]*Orchestrator, candidates [2][]manifest.NamedResource, settled bool,
) [][2]manifest.NamedResource {
	t.Helper()
	owners, err := pairedOrderingOwners(t.Context(), trees, candidates, settled)
	assert.NoError(t, err)
	return owners
}

func assertHeadOnlyOrderingWork(t *testing.T, unrelatedCharts bool) {
	t.Helper()
	root := testutil.ReleaseOrderingHistory(t, false)
	baseRef := "HEAD~1"
	if unrelatedCharts {
		source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "cluster", Namespace: "flux-system"}
		recipe, err := os.ReadFile(filepath.Join(root, "database", "kustomization.yaml"))
		assert.NoError(t, err)
		repo, err := git.PlainOpen(root)
		assert.NoError(t, err)

		testutil.WriteFile(
			t,
			root,
			"database/kustomization.yaml",
			manifesttest.Resources("release.yaml", "emitted.yaml"),
		)
		testutil.WriteManifests(
			t,
			root,
			"database/emitted.yaml",
			testutil.HelmRelease("emitted", "web", "./failing-chart", source),
		)
		testutil.WriteManifests(
			t,
			root,
			"flux/unrelated.yaml",
			testutil.HelmRelease("unrelated", "web", "./failing-chart", source),
		)
		testutil.WriteFile(t, root, "failing-chart/Chart.yaml", manifesttest.ChartMetadata("failing", "1.0.0"))
		testutil.WriteFile(t, root, "failing-chart/templates/error.yaml", "{{ fail \"baseline chart executed\" }}\n")
		testutil.GitCommitAll(t, repo, "base with unrelated charts", &git.CommitOptions{
			Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
		})
		testutil.WriteFile(t, root, "database/kustomization.yaml", string(recipe))
		assert.NoError(t, os.Remove(filepath.Join(root, "database", "emitted.yaml")))
		assert.NoError(t, os.Remove(filepath.Join(root, "flux", "unrelated.yaml")))
		baseRef = "HEAD"
	}

	cache := cachetest.New(t, "", sourcecache.New)
	resolved, err := baseline.AutoResolve(t.Context(), baseline.Config{
		Network: networktest.New(t), Path: filepath.Join(root, "flux"), Base: baseRef, Cache: cache,
	})
	assert.NoError(t, err)
	runs, err := renderTreesForTest(t.Context(), t, scopeInputTrees(resolved, resolved.SelfURLs), Config{
		Cache: cache, Concurrency: 2, RecordWork: true, HeadOnly: true, Selection: selection.Request{Changed: true},
	})
	assert.FatalIf(t, len(runs) != 2, "missing pair: %v", err)
	base, head := runs[0], runs[1]
	baseWork := assertWorkOnlyBase(t, base)
	assert.Diff(t, witnessWork(baseWork, manifest.WorkKustomize), map[manifest.NamedResource]uint64{
		testutil.KustomizationID("flux-system", "database"): 1,
	})
	assert.Diff(t, witnessWork(baseWork, manifest.WorkHelm), map[manifest.NamedResource]uint64{})
	assert.Equal(t, workCounts(baseWork, manifest.NamedResource{}, manifest.WorkChartDecode).Attempts, uint64(0))

	reader, missing := testutil.HelmReleaseID("web", "web"), testutil.HelmReleaseID("web", "db")
	assert.FatalIf(t, err == nil || head.Result == nil || head.Orchestrator == nil,
		"missing partial head failure: %v", err)
	assert.Diff(t, head.Result.Failed[reader].BlockedBy(), []manifest.NamedResource{missing})
	assert.Diff(t, witnessWork(head.Result.Work, manifest.WorkHelm),
		map[manifest.NamedResource]uint64{testutil.HelmReleaseID("web", "database"): 1})
}

func TestRenderTrees_CanceledBaseOrderingComparison(t *testing.T) {
	t.Parallel()
	root := filepath.Join(testutil.ReleaseOrderingHistory(t, true), "flux")
	cache := cachetest.New(t, "", sourcecache.New)
	resolved, err := baseline.AutoResolve(t.Context(), baseline.Config{
		Network: networktest.New(t), Path: root, Base: "HEAD~1", Cache: cache,
	})
	assert.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	producer := testutil.KustomizationID("flux-system", "database")
	runs, err := renderTreesForTest(ctx, t, scopeInputTrees(resolved, resolved.SelfURLs), Config{
		Cache: cache, Concurrency: 2, HeadOnly: true,
		StatusListener: func(tree manifest.TreeID, resource manifest.DiagnosticIdentity, status store.StatusInfo) {
			if tree.Side == manifest.TreeBase && resource.ID == producer && status.Outcome() == store.OutcomeFailed {
				cancel()
			}
		},
	})
	assert.FatalIf(t, len(runs) != 2, "missing pair: %v", err)
	base, head := runs[0], runs[1]
	assert.FatalIf(t, !errors.Is(base.Err, context.Canceled), "base lost scheduler cancellation: %v", base.Err)
	const patchPath = "/metadata/noSuchParent/name"
	if !strings.Contains(base.Err.Error(), patchPath) {
		t.Errorf("base lost the producer failure: %v", base.Err)
	}
	if head.Err != nil && strings.Contains(head.Err.Error(), "compare base ordering outputs:") {
		t.Errorf("head received a base comparison error: %v", head.Err)
	}
}

func TestQualifyOrdering_CanceledRoot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		qualify func(*Invocation, context.Context) error
	}{
		{name: "readers", qualify: func(r *Invocation, ctx context.Context) error { return r.qualifyReaders(ctx, 0) }},
		{name: "declarations", qualify: (*Invocation).qualifyDeclarations},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := discoverRelativeOrderingPair(ctx, t, false)
			base := r.results[0].Orchestrator
			var err error
			base.selection, err = selection.New(
				base.store,
				&cancelOrderingRoot{Loader: base.loader, cancel: cancel},
				base.cfg.Selection,
			)
			assert.NoError(t, err)

			err = tc.qualify(r, ctx)
			assert.Equal(t, errors.Is(err, context.Canceled), true)
			for i := range r.results {
				assert.Equal(t, errors.Is(r.results[i].Err, context.Canceled), true)
				assert.Equal(t, r.results[i].Orchestrator == nil, true)
			}
		})
	}
}

func TestOrderingOwners_PreservesExecutionPreparation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := discoverRelativeOrderingPair(ctx, t, true)
	assert.NoError(t, r.qualifyReaders(ctx, 0))
	base, head := r.results[0].Orchestrator, r.results[1].Orchestrator
	var reads store.ReadSet
	reads.Init(head.store, manifest.NamedResource{}, nil)
	defer reads.Retire()
	reads.RequireData(testutil.KustomizationID("flux-system", "database"))
	request := selection.PrepareRequest{
		Changes: head.cfg.ExternalChanges, Preparation: &head.admissionPreparation, Reads: &reads,
	}
	result, accepted, err := head.selection.Admit(ctx, selection.AdmissionOptions{
		Request: request, Stage: selection.Execution,
	})
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	assert.FatalIf(t, len(result.Needed) == 0, "execution admission retained no demands")
	preparation := head.admissionPreparation
	before, err := head.selection.Prepare(ctx, request)
	assert.NoError(t, err)
	assert.FatalIf(t, len(before.Needed) == 0 || &before.Needed[0] != &result.Needed[0],
		"execution admission did not reuse the retained result")
	before.Retire()

	assert.NoError(t, r.prepareOrderingComparison(ctx, base, head))
	assert.Equal(t, len(base.orderingPairs) != 0, true)
	assert.Equal(t, head.admissionPreparation == preparation, true)
	after, err := head.selection.Prepare(ctx, request)
	assert.NoError(t, err)
	defer after.Retire()
	assert.FatalIf(t, len(after.Needed) == 0 || &after.Needed[0] != &result.Needed[0],
		"ordering comparison replaced the retained execution result")
}

func discoverRelativeOrderingPair(ctx context.Context, t *testing.T, renameGate bool) *Invocation {
	t.Helper()
	source := manifest.BootstrapSourceID
	ref := manifesttest.GitSource(source.Namespace, source.Name)
	gitSource := manifesttest.GitRepository(source.Namespace, source.Name, "https://example.test/readiness.git")
	owner := manifesttest.KustomizationFrom(source.Namespace, "infra", "./infra", ref)
	owner.Spec.Components = []string{"../shared"}
	gate := manifesttest.KustomizationFrom(source.Namespace, "gate", "./gate", ref)
	reader := manifesttest.KustomizationFrom(source.Namespace, "app", "./app", ref)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: gate.Name}}
	component := types.Kustomization{
		APIVersion: types.ComponentVersion,
		Kind:       types.ComponentKind,
		Resources:  []string{"gate.yaml"},
	}
	files := map[string]string{
		"flux/entry.yaml":           manifesttest.Manifests(gitSource, owner, reader),
		"shared/kustomization.yaml": manifesttest.YAML(component),
		"shared/gate.yaml":          manifesttest.YAML(gate),
	}
	for _, name := range []string{owner.Name, gate.Name, reader.Name} {
		files[name+"/kustomization.yaml"] = manifesttest.Resources("marker.yaml")
		files[name+"/marker.yaml"] = manifesttest.YAML(manifesttest.ConfigMap(source.Namespace, name, nil))
	}
	plugin := manifesttest.Builtin(
		"mark",
		&builtins.LabelTransformerPlugin{
			Labels:     map[string]string{"lane": "default"},
			FieldSpecs: []types.FieldSpec{{Path: "metadata/labels", CreateIfNotPresent: true}},
		},
	)
	files["infra/plugin/label.yaml"] = manifesttest.YAML(plugin)
	files["infra/plugin/kustomization.yaml"] = manifesttest.YAML(
		types.Kustomization{
			Resources: []string{"label.yaml"},
			Patches: []types.Patch{
				{
					Target: &types.Selector{Kind: "LabelTransformer", Name: "mark"},
					Patch:  manifesttest.JSONPatch("replace", "/labels/lane", "updated"),
				},
			},
		},
	)
	files["infra/kustomization.yaml"] = manifesttest.YAML(
		types.Kustomization{Resources: []string{"marker.yaml"}, Transformers: []string{"plugin"}},
	)
	root, repo := testutil.TaggedTree(t, gitSource.Spec.URL, "base", files)
	if renameGate {
		gate.Name = "renamed-gate"
		testutil.WriteManifests(t, root, "shared/gate.yaml", gate)
	} else {
		testutil.WriteManifests(
			t,
			root,
			"app/marker.yaml",
			manifesttest.ConfigMap(source.Namespace, reader.Name, map[string]string{"key": "change"}),
		)
	}
	testutil.GitCommitAll(
		t,
		repo,
		"change",
		&git.CommitOptions{Author: &object.Signature{Name: "test", Email: "test@example.invalid"}},
	)
	cache := cachetest.New(t, "", sourcecache.New)
	network := networktest.New(t)
	resolved, err := baseline.AutoResolve(ctx, baseline.Config{
		Network: network, Path: filepath.Join(root, "flux"), Base: "HEAD~1", Cache: cache,
	})
	assert.NoError(t, err)
	r, err := NewInvocation(ctx, Config{
		Cache: cache, Network: network, Concurrency: 2, HeadOnly: true, Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.Close()) })
	inputs := enginesource.NewHTTPInputs(r.Config.Cache, r.Config.Network, r.budget)
	t.Cleanup(inputs.Close)
	r.trees, err = r.prepareTrees(ctx, scopeInputTrees(resolved, resolved.SelfURLs), &inputs)
	assert.NoError(t, err)
	r.results = make([]Rendered, len(r.trees))
	r.stores = make([]*store.Store, len(r.trees))
	r.byID = make(map[manifest.TreeID]int, len(r.trees))
	t.Cleanup(r.stopRemaining)
	r.discoverTrees(ctx)
	r.Config.projections.Clear()
	assert.NoError(t, r.stopFailedDiscovery())
	return r
}

type cancelOrderingRoot struct {
	*loader.Loader

	cancel context.CancelFunc
}

//nolint:gocritic // The fixture implements the census result signature.
func (f *cancelOrderingRoot) ResolveRoot(
	ctx context.Context, reads *store.ReadSet, source manifest.NamedResource, root string,
) (string, bool, error) {
	f.cancel()
	return f.Loader.ResolveRoot(ctx, reads, source, root)
}

func TestRenderTrees_PairedOrderingTargetTransfer(t *testing.T) {
	t.Parallel()
	const selfURL = "https://example.test/readiness.git"
	files := testutil.ReleaseOrderingFiles("apps", selfURL)
	files["flux/alternate.yaml"] = manifesttest.YAML(
		manifesttest.KustomizationFrom(
			"apps",
			"alternate",
			"./alternate",
			manifesttest.GitSource("flux-system", "cluster"),
		),
	)
	files["alternate/kustomization.yaml"] = manifesttest.Resources("release.yaml")
	files["alternate/release.yaml"] = files["database/release.yaml"]
	source := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "cluster", Namespace: "flux-system"}
	files["database/release.yaml"] = manifesttest.YAML(testutil.HelmRelease("candidate", "web", "./chart", source))
	files["database/cm.yaml"] = manifesttest.YAML(manifesttest.ConfigMap("", "config", nil))
	files["database/kustomization.yaml"] = manifesttest.YAML(types.Kustomization{
		Resources: []string{"release.yaml", "cm.yaml"},
		Patches: []types.Patch{
			{
				Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: "candidate"},
				Patch:  manifesttest.JSONPatch("replace", "/metadata/name", "db"),
			},
		},
	})
	const packageFile = "database/kustomization.yaml"
	packages := [2]string{files[packageFile], manifesttest.Resources("cm.yaml")}
	for _, tc := range []struct {
		name     string
		affected manifest.TreeSide
		headOnly bool
	}{
		{name: "forward", affected: manifest.TreeHead},
		{name: "reverse", affected: manifest.TreeBase},
		{name: "head-only", affected: manifest.TreeHead, headOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(t, files)
			testutil.WriteFile(t, root, packageFile, packages[1-tc.affected])
			repo := testutil.GitInit(t, root)
			_, err := repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{selfURL}})
			assert.NoError(t, err)
			testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
				Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
			})
			testutil.WriteFile(t, root, packageFile, packages[tc.affected])
			cache := cachetest.New(t, "", sourcecache.New)
			resolved, err := baseline.AutoResolve(t.Context(), baseline.Config{
				Network: networktest.New(t), Path: filepath.Join(root, "flux"), Base: "HEAD", Cache: cache,
			})
			assert.NoError(t, err)
			runs, err := renderTreesForTest(t.Context(), t, scopeInputTrees(resolved, resolved.SelfURLs), Config{
				Cache: cache, Concurrency: 2, RecordWork: true, HeadOnly: tc.headOnly,
				Selection: selection.Request{Changed: true},
			})
			assert.Equal(t, len(runs), 2)
			target := testutil.HelmReleaseID("web", "db")
			owner := testutil.KustomizationID("apps", "database")
			alternate := testutil.KustomizationID("apps", "alternate")
			for _, run := range runs {
				side := run.ID.Side
				if tc.headOnly && side == manifest.TreeBase {
					work := assertWorkOnlyBase(t, run)
					assert.Diff(
						t,
						witnessWork(work, manifest.WorkKustomize),
						map[manifest.NamedResource]uint64{owner: 1},
					)
					assert.Equal(t, workCounts(work, manifest.NamedResource{}, manifest.WorkHelm).Attempts, uint64(0))
					continue
				}
				assert.FatalIf(t, run.Orchestrator == nil || run.Result == nil, "missing result: %v", err)
				work := witnessWork(run.Result.Work, manifest.WorkKustomize)
				assert.Equal(t, work[owner], uint64(1))
				assert.Equal(t, work[testutil.KustomizationID("apps", "web")], uint64(0))
				assert.Equal(t, len(run.Result.Failed), 0)
				inputFor := func(source manifest.NamedResource) *store.SourceArtifact {
					input, _ := run.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
					return input
				}
				assert.Equal(t, run.cfg.ExternalChanges.DeclarationRemoved(side, target, inputFor), false)
				if side == tc.affected {
					record, _ := run.index.Lookup(target)
					assert.Equal(t, record.File, "alternate/release.yaml")
					assert.Equal(t, record.Parent, alternate)
					assert.Equal(t, run.store.GetDeclaration(target), nil)
					assert.Equal(t, work[alternate], uint64(0))
				}
			}
			assert.NoError(t, err)
		})
	}
}

func TestRenderTrees_EntryAdmissionSettlesOrderingInventories(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		baseCanceled bool
	}{
		{name: "paired drains"},
		{name: "canceled base", baseCanceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testEntryAdmissionSettlesOrderingInventories(t, tc.baseCanceled)
		})
	}
}

func testEntryAdmissionSettlesOrderingInventories(t *testing.T, baseCanceled bool) {
	t.Helper()
	const entryPath = "kubernetes/apps"
	const chart = "charts/bootstrap/templates/instance.yaml"
	var pair [2]Tree
	for side, name := range [2]string{"before", "after"} {
		root := newPlexCheckout(t, plexFiles(plexApps, plexInstance("sync", "media", []fluxpatch.JSON6902{{
			Op: "replace", Path: "/metadata/name", Value: manifesttest.JSON(name),
		}}), false))
		testutil.WriteFile(
			t,
			root,
			"plex/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"release.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: "plex"},
							Patch: manifesttest.JSONPatch(
								"add",
								"/metadata/labels",
								map[string]string{"fixture": "plex"},
							),
						},
					},
				},
			),
		)
		pair[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			RepoRoot: root, Path: filepath.Join(root, entryPath),
			Input:           testDirectoryInput(t, root),
			SelfURLs:        []string{"https://example.invalid/fixture"},
			ExternalChanges: detectChanges(t, []string{chart}, []string{chart}),
		}
	}
	pair[0].BaseInput, pair[1].BaseInput = pair[1].Input, pair[0].Input
	ctx := t.Context()
	r, err := NewInvocation(ctx, Config{
		Concurrency: 2, Selection: selection.Request{Changed: true}, RecordWork: true,
		Cache: cachetest.New(t, "", sourcecache.New), Network: networktest.New(t),
	})
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.Close()) })
	inputs := enginesource.NewHTTPInputs(r.Config.Cache, r.Config.Network, r.budget)
	t.Cleanup(inputs.Close)
	r.trees, err = r.prepareTrees(ctx, pair[:], &inputs)
	assert.NoError(t, err)
	r.results, r.stores, r.byID = make([]Rendered, 2), make([]*store.Store, 2), make(map[manifest.TreeID]int, 2)
	t.Cleanup(r.stopRemaining)
	r.discoverTrees(ctx)
	r.Config.projections.Clear()
	assert.NoError(t, r.stopFailedDiscovery())
	assert.NoError(t, r.constructTrees(ctx))
	r.completeDiscovery(ctx)
	assert.NoError(t, r.qualifyDeclarations(ctx))
	r.installAdmission(ctx)

	owner := testutil.KustomizationID("media", "plex")
	trees := [2]*Orchestrator{r.results[0].Orchestrator, r.results[1].Orchestrator}
	assert.FatalIf(t, trees[0] == nil || trees[1] == nil, "expected two prepared trees")
	assert.Diff(t, trees[0].orderingPairs, [][2]manifest.NamedResource{{owner, owner}})
	var branches [2]pairedDAG
	defer func() {
		for side, tree := range trees {
			branch := &branches[side]
			if branch.done == nil {
				continue
			}
			err := tree.finishDAG(ctx, branch.err)
			wantCanceled := baseCanceled && side == 0
			assert.Equal(t, err != nil, wantCanceled)
			assert.Equal(t, errors.Is(err, context.Canceled), wantCanceled)
			branch.done()
		}
	}()
	for side, tree := range trees {
		assert.Equal(t, tree.selection.EntryComparisonPending(), true)
		branch := &branches[side]
		tree.drainPairedDAG(ctx, branch)
		assert.NoError(t, branch.err)
		assert.FatalIf(t, branch.done == nil, "side %d did not start a DAG", side)

		producer := tree.entryBinding.Producer
		assert.FatalIf(t, tree.currentInventory(producer) == nil, "side %d lacks entry output for %v", side, producer)
		if side == int(manifest.TreeHead) {
			declaration := tree.store.GetDeclaration(owner)
			source, _, _ := declaration.SourcePath()
			input, _ := tree.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
			assert.FatalIf(t, input == nil, "missing ordering source %v", source)
			next := *input
			next.Content += "-updated"
			tree.store.SetArtifact(source, &next)
			assert.FatalIf(t, tree.currentInventory(owner) != nil, "ordering inventory survived source replacement")
			assert.FatalIf(t, tree.currentInventory(producer) == nil, "entry inventory lost independent source")
		}
	}
	if baseCanceled {
		branches[0].err = context.Canceled
	}
	comparison := pairedDeclarationComparison{trees: trees, branches: &branches, entry: true}
	comparison.compare(ctx, trees[0].orderingPairs)
	for side, tree := range trees {
		assert.Equal(t, errors.Is(branches[side].err, context.Canceled), baseCanceled && side == 0)
		if !baseCanceled || side != 0 {
			assert.NoError(t, branches[side].err)
		}
		assert.Equal(t, tree.selection.EntryComparisonPending(), false)
		assert.FatalIf(t, tree.currentInventory(owner) == nil, "side %d lacks late ordering output", side)
		inputFor := func(source manifest.NamedResource) *store.SourceArtifact {
			input, _ := tree.store.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
			return input
		}
		target := testutil.HelmReleaseID("media", "before")
		assert.Equal(
			t,
			tree.cfg.ExternalChanges.DeclarationRemoved(manifest.TreeSide(side), target, inputFor),
			!baseCanceled,
		)
	}
}
