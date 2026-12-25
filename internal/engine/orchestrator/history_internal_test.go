package orchestrator

import (
	"context"
	"errors"
	"io/fs"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/kustomize"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_EntryOwnerDependsOnSibling(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"direct", "deferred_required", "deferred_optional", "cycle"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testRenderEntryOwnerDependsOnSiblingCase(t, &mode)
		},
		)
	}
}

func TestBootstrap_EntryReceiptDependencySubstitutions(t *testing.T) {
	t.Parallel()
	for _, declaration := range []string{"authored", "patched", "independent"} {
		t.Run(declaration, func(t *testing.T) {
			t.Parallel()
			testBootstrapEntryReceiptDependencySubstitutionsCase(t, &declaration)
		})
	}
}

func TestBootstrap_EntryHistoryMatchesEmission(t *testing.T) {
	t.Parallel()
	t.Run("partial_application_history", testBuildChangeFilterPartialApplicationHistory)
	for _, mode := range []string{"authored", "literal", "empty"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testBootstrapEntryHistoryMatchesEmissionCase(t, &mode)
		})
	}
}

type entryBuildFS struct {
	fs.FS

	builds atomic.Int64
}

func (f *entryBuildFS) Open(name string) (fs.File, error) {
	if name == "entry/child.yaml" {
		var callers [64]uintptr
		frames := runtime.CallersFrames(callers[:runtime.Callers(2, callers[:])])
		for {
			frame, more := frames.Next()
			if frame.Function == "github.com/home-operations/flate/internal/engine/kustomize/krusty.Build" {
				f.builds.Add(1)
				break
			}
			if !more {
				break
			}
		}
	}
	return f.FS.Open(name)
}

func TestBootstrap_AcceptedLiteralChildRoot(t *testing.T) {
	t.Parallel()
	t.Logf("render persistence reason=%q backing=disk", sourcecache.RenderPersistenceDisabledReason())
	root := t.TempDir()
	cacheDir := t.TempDir()
	emitter := manifesttest.Kustomization("apps", "emitter", "./producers")
	emitter.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ROOT": "apps/red"}}
	testutil.WriteManifests(t, root, "flux/emitter.yaml", emitter)
	testutil.WriteFile(t, root, "producers/kustomization.yaml", manifesttest.Resources("child.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"producers/child.yaml",
		manifesttest.KustomizationFrom("apps", "child", "./${ROOT}", manifesttest.GitSource("", "content")),
	)
	testutil.WriteFile(t, root, "apps/red/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/red/cm.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "before"}),
	)
	tree := Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}
	cfg := Config{CacheDir: cacheDir, Concurrency: 2}
	warm, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	assert.NoError(t, warm.bootstrap(t.Context()))
	assert.NoError(t, warm.run(t.Context()))
	owner := testutil.KustomizationID("apps", "emitter")
	child := testutil.KustomizationID("apps", "child")
	assert.Equal(t, warm.store.GetObject(child).(*manifest.Kustomization).Path, "./apps/red")
	testutil.WriteManifests(
		t,
		root,
		"apps/red/cm.yaml",
		manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "after"}),
	)
	tree.ExternalChanges = detectChanges(t, []string{"apps/red/cm.yaml"}, []string{"apps/red/cm.yaml"})
	fresh, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	t.Cleanup(func() { fresh.stop() })
	assert.Equal(t, fresh.store.GetObject(child) == nil, true)
	assert.NoError(t, fresh.bootstrap(t.Context()))
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(child), true)
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(owner), true)
	assert.Equal(t, fresh.store.GetArtifact(owner, store.ArtifactContent) == nil, true)
	assert.Equal(t, fresh.store.GetArtifact(child, store.ArtifactContent) == nil, true)
	assert.Equal(
		t,
		fresh.loader.IndexedObject(child, fresh.index.Records[child]).Obj.(*manifest.Kustomization).Path,
		"./${ROOT}",
	)
	for range fresh.store.Sweep() {
		t.Fatal("Bootstrap left probe registrations waiting for retirement")
	}
}

func TestCompleteBootstrap_Cancellation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteManifests(t, root, "flux/emitter.yaml", manifesttest.Kustomization("apps", "emitter", "./apps"))
	o, err := newTestOrchestrator(t, Tree{Path: filepath.Join(root, "flux"), RepoRoot: root}, Config{Concurrency: 2})
	assert.NoError(t, err)
	t.Cleanup(func() { o.stop() })
	err = o.discover(t.Context())
	assert.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.NoError(t, o.completeBootstrap(t.Context()))
	o.cfg.ExternalChanges = detectChanges(t, []string{"flux/emitter.yaml"}, []string{"flux/emitter.yaml"})
	err = o.prepareInvocation(ctx)
	assert.Equal(t, errors.Is(err, context.Canceled), true)
	assert.Equal(t, o.selection != nil, true)
	assert.Equal(t, o.selection.Snapshot().Output(manifest.NamedResource{}), true)
	for range o.store.Sweep() {
		t.Fatal("canceled preparation left probe registrations")
	}
	assert.Equal(
		t,
		o.store.GetArtifact(testutil.KustomizationID("apps", "emitter"), store.ArtifactContent) == nil,
		true,
	)
	assert.Equal(
		t,
		o.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact).FS != nil,
		true,
	)
}

func testRenderEntryOwnerDependsOnSiblingCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.Resources("owner.yaml", "sibling.yaml", "settings.yaml"),
	)
	ownerInput := manifesttest.Kustomization("apps", "owner", "./entry")
	ownerInput.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "sibling"}}
	if *testCaseInput == "deferred_required" || *testCaseInput == "deferred_optional" {
		ownerInput.Spec.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "settings", Optional: *testCaseInput == "deferred_optional"},
			},
		}
	}
	testutil.WriteFile(t, root, "entry/owner.yaml", manifesttest.YAML(ownerInput))
	testutil.WriteManifests(
		t,
		root,
		"entry/settings.yaml",
		manifesttest.ConfigMap("apps", "settings", map[string]string{"SIBLING": "sibling"}),
	)
	siblingInput := manifesttest.Kustomization("apps", "sibling", "./sibling")
	if *testCaseInput == "cycle" {
		siblingInput.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: ownerInput.Name}}
	}
	if ownerInput.Spec.PostBuild != nil {
		siblingInput = manifesttest.Kustomization("apps", "declare-sibling", "./declarations")
		siblingInput.Spec.PostBuild = ownerInput.Spec.PostBuild

		testutil.WriteFile(t, root, "declarations/kustomization.yaml", manifesttest.Resources("sibling.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"declarations/sibling.yaml",
			manifesttest.Kustomization("apps", "${SIBLING}", "./sibling"),
		)
	}
	testutil.WriteFile(t, root, "entry/sibling.yaml", manifesttest.YAML(siblingInput))
	testutil.WriteFile(t, root, "sibling/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "sibling/cm.yaml", manifesttest.ConfigMap("apps", "workload", nil))
	o, err := newTestOrchestrator(
		t,
		Tree{Path: filepath.Join(root, "entry"), RepoRoot: root},
		Config{Concurrency: 2},
	)
	assert.NoError(t, err)
	t.Cleanup(o.stop)
	assert.NoError(t, o.bootstrap(t.Context()))
	if !o.entryBinding.Producer.ReportHidden() {
		t.Fatalf("entry prerequisite reused its owner: %+v", o.entryBinding)
	}
	owner := testutil.KustomizationID("apps", "owner")
	if (*testCaseInput) == "deferred_required" || (*testCaseInput) == "deferred_optional" {
		record, _ := o.index.Lookup(owner)

		assert.FatalIf(t, record.Declaration == nil, "%v", "deferred owner lost its declaration")

		o.configureControllers()
		var reads store.ReadSet
		reads.Init(o.store, owner, nil)
		preparedHistory271 := o.controllers.PreviousRender(t.Context(), record.Declaration, schedule.Result{})
		if preparedHistory271.Assessment != nil {
			defer preparedHistory271.Assessment.Close()
		}
		records, _ := preparedHistory271.Records, preparedHistory271.Complete
		reads.Retire()

		assert.FatalIf(
			t,
			records != nil,
			"%v",
			"deferred owner accepted history before referenced substitution",
		)

		assert.FatalIf(
			t,
			o.store.GetObject(testutil.KustomizationID("apps", "sibling")) != nil,
			"%v",
			"deferred substitution published the effective sibling during discovery",
		)
	}
	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(result.Close)
	if (*testCaseInput) == "cycle" {
		assert.FatalIf(t, err == nil, "%v", "authored cycle rendered successfully")

		for _, name := range []string{"owner", "sibling"} {
			{
				message, ok := capturedPreflight(o.store,
					testutil.KustomizationID("apps", name),
				)
				assert.FatalIf(t, !ok ||
					!strings.Contains(
						message,
						"dependency cycle detected",
					), "authored cycle lost its ordinary diagnosis: %s", message)
			}
		}
		return
	}
	assert.NoError(t, err)
	sibling := testutil.KustomizationID("apps", "sibling")
	if (*testCaseInput) == "deferred_required" || (*testCaseInput) == "deferred_optional" {
		assert.Equal(t, o.store.EmissionOwner(sibling), testutil.KustomizationID("apps", "declare-sibling"))
	}
	for _, id := range []manifest.NamedResource{owner, sibling} {
		status, ok := o.store.GetStatus(id)

		assert.FatalIf(
			t,
			!ok || status.Status != store.StatusReady,
			"entry prerequisite did not reconcile: %s: %+v",
			id,
			status,
		)
	}
	docs := outputByParent(result.Manifests)[sibling]

	assert.FatalIf(
		t,
		len(docs) != 1 || docs[0]["metadata"].(map[string]any)["name"] != "workload",
		"sibling did not render its own path: %v",
		docs,
	)
}

func testBootstrapEntryReceiptDependencySubstitutionsCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	cacheDir := t.TempDir()
	entry := types.Kustomization{Resources: []string{"child.yaml"}}
	childInput := manifesttest.Kustomization("apps", "child", "./leaf")
	childInput.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": "frozen"}}
	if *testCaseInput == "patched" {
		target := &types.Selector{}
		target.Kind, target.Name = kustomizev1.KustomizationKind, childInput.Name
		entry.Patches = []types.Patch{
			{
				Target: target,
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{
						{Op: "add", Path: "/spec/postBuild", Value: manifesttest.JSON(childInput.Spec.PostBuild)},
					},
				),
			},
		}
		childInput.Spec.PostBuild = nil
	}
	if *testCaseInput == "independent" {
		entry.Resources = append(entry.Resources, "owner.yaml")
		childInput.Spec.PostBuild = nil
		owner := manifesttest.Kustomization("apps", "owner", "./entry")
		owner.Spec.DependsOn = []kustomizev1.DependencyReference{
			{Name: "${PREFIX:-dev-}ready", Namespace: "${TEAM:-dev}"},
		}
		testutil.WriteManifests(t, root, "entry/owner.yaml", owner)
		supplier := manifesttest.Kustomization("control", "supplier", "./empty")
		supplier.Spec.PostBuild = &kustomizev1.PostBuild{
			Substitute: map[string]string{"PREFIX": "prod-", "TEAM": "control"},
		}
		testutil.WriteManifests(t, root, "leaf/supplier.yaml", supplier)
		testutil.WriteFile(t, root, "empty/kustomization.yaml", manifesttest.Resources())
	}
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.YAML(entry))
	testutil.WriteFile(
		t,
		root,
		"entry/child.yaml",
		manifesttest.YAML(childInput),
	)
	leaf := manifesttest.Resources()
	if (*testCaseInput) == "independent" {
		leaf = manifesttest.Resources("supplier.yaml")
	}
	testutil.WriteFile(t, root, "leaf/kustomization.yaml", leaf)
	input := &entryBuildFS{FS: os.DirFS(root)}
	for _, lifetime := range []string{"cold", "warm"} {
		t.Run(lifetime, func(t *testing.T) {
			testBootstrapEntryReceiptDependencySubstitutionsCaseCase(
				t,
				testBootstrapEntryReceiptDependencySubstitutionsCaseCaseInputs{
					testCaseInput: &testCaseInput,
					root:          &root,
					cacheDir:      &cacheDir,
					input:         &input,
					lifetime:      &lifetime,
				},
			)
		},
		)
	}
}

//nolint:gocognit // Entry history MUST retain emitted evidence, selection, and lifetime assertions in both modes.
func testBootstrapEntryHistoryMatchesEmissionCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""

	root := t.TempDir()
	resources := []string{"child.yaml", "bucket.yaml", "generator.yaml", "consumer.yaml"}
	switch *testCaseInput {
	case "authored":
		resources = append([]string{"owner.yaml"}, resources...)
	case "empty":
		resources = []string{"owner.yaml"}
	}
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources(resources...))
	if (*testCaseInput) != "literal" {
		testutil.WriteManifests(t, root, "entry/owner.yaml", manifesttest.Kustomization("apps", "owner", "./entry"))
	}
	if (*testCaseInput) != "empty" {
		childOwner := manifesttest.Kustomization("apps", "child", "./leaf")
		childOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "${DEP}", Namespace: "apps"}}
		childOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"DEP": "ready"}}
		testutil.WriteManifests(t, root, "entry/child.yaml", childOwner)
		testutil.WriteManifests(
			t,
			root,
			"entry/bucket.yaml",
			&metav1.PartialObjectMetadata{
				APIVersion: "objectbucket.io/v1alpha1",
				Kind:       "ObjectBucketClaim",
				Name:       "bucket",
				Namespace:  "apps",
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"entry/generator.yaml",
			&watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec: watcherv1.ArtifactGeneratorSpec{
					PathPattern:     "@inputs/{team}",
					OutputArtifacts: []watcherv1.OutputArtifact{{Name: "artifact-{team}"}},
				},
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"entry/consumer.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"consumer",
				".",
				kustomizev1.CrossNamespaceSourceReference{
					Kind:      sourcev1.ExternalArtifactKind,
					Name:      "artifact-blue",
					Namespace: "apps",
				},
			),
		)
	}
	testutil.WriteFile(t, root, "leaf/kustomization.yaml", manifesttest.Resources())
	o, err := newTestOrchestrator(
		t,
		Tree{Path: filepath.Join(root, "entry"), RepoRoot: root},
		Config{CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.NoError(t, err)
	assert.NoError(t, o.bootstrap(t.Context()))
	o.configureControllers()
	owner := o.entryBinding.Producer
	readHistory := func() map[manifest.NamedResource]manifest.DiscoveryRecord {
		t.Helper()
		var reads store.ReadSet
		reads.Init(o.store, owner, nil)
		defer reads.Retire()
		preparedHistory473 := o.controllers.PreviousRender(t.Context(), o.store.GetObject(owner), schedule.Result{})
		if preparedHistory473.Assessment != nil {
			defer preparedHistory473.Assessment.Close()
		}
		records, complete := preparedHistory473.Records, preparedHistory473.Complete

		assert.Equal(t, complete, persistent)
		assert.Equal(t, records != nil, persistent)
		if !persistent {
			return nil
		}

		return maps.Collect(records)
	}
	before := readHistory()
	reopened := cachetest.New(t, o.cfg.CacheDir, sourcecache.New)
	bootstrap := o.store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	query := []manifest.SourceEvidence{
		{Source: bootstrap.HistoryIdentity(), Path: "entry/kustomization.yaml"},
	}
	owners, err := reopened.ProducersForPaths(t.Context(), query)
	assert.NoError(t, err)
	assert.Equal(t, len(owners[owner]) != 0, persistent)

	{
		_, self := before[owner]
		assert.FatalIf(t, self, "%v", "accepted entry history includes its own owner")
	}

	if !persistent || (*testCaseInput) == "empty" {
		assert.Equal(t, len(before), 0)
	} else {
		child := testutil.KustomizationID("apps", "child")
		assert.Diff(t, before[child].Refs, []manifest.NamedResource{testutil.KustomizationID("apps", "${DEP}")})
		assert.Diff(
			t,
			before[child].ContentRoots,
			map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"leaf"}},
		)
		consumer := testutil.KustomizationID("apps", "consumer")
		source := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindExternalArtifact,
			Name:      "artifact-blue",
			Namespace: "apps",
		}
		assert.Diff(t, before[consumer].ContentRoots, map[manifest.NamedResource][]string{source: {"."}})
		generator := manifest.NamedResource{
			Group:     watcherv1.GroupVersion.Group,
			Kind:      watcherv1.ArtifactGeneratorKind,
			Name:      "generator",
			Namespace: "apps",
		}
		assert.Diff(
			t,
			before[source].Productions,
			[]manifest.Production{{Owner: owner, Declaration: generator, Source: o.entryBinding.Source}},
		)
		secret := manifest.NamedResource{Kind: manifest.KindSecret, Name: "bucket", Namespace: "apps"}
		claim := manifest.NamedResource{
			Group:     "objectbucket.io",
			Kind:      "ObjectBucketClaim",
			Name:      "bucket",
			Namespace: "apps",
		}
		assert.Diff(
			t,
			before[secret].Productions,
			[]manifest.Production{{Owner: owner, Declaration: claim, Source: o.entryBinding.Source}},
		)
		for _, record := range before { //nolint:gocritic // Map iteration preserves the value snapshot without an extra lookup.
			assert.FatalIf(
				t,
				record.Authored != (manifest.NamedResource{}) || record.Parent != (manifest.NamedResource{}) ||
					record.BuilderOwner != (manifest.NamedResource{}) ||
					record.Path != "" ||
					record.File != "" ||
					record.Builder != "" ||
					len(record.Inputs) != 0 ||
					record.Pinned ||
					record.Declaration != nil,
				"%v",
				"accepted history contains static-only evidence",
			)
		}
	}
	paths := []string{"leaf/value.yaml", "entry/child.yaml", "unrelated/value.yaml"}
	identities := append(
		slices.SortedFunc(maps.Keys(before), manifest.NamedResource.Compare),
		owner,
		testutil.KustomizationID("apps", "ready"),
	)
	selectRecords := func(records map[manifest.NamedResource]manifest.DiscoveryRecord) [][]bool {
		selected := make([][]bool, len(paths))
		for i, path := range paths {
			admissionLoader, session := admissiontest.New(
				t,
				admissiontest.Config{
					Changes:   detectChanges(t, []string{path}, []string{path}),
					Index:     o.index,
					Inventory: o.store,
					Root:      root,
				},
			)
			admissionLoader.SourceProvider = o.admission.Provider
			proposal, failure := admissiontest.Prepare(
				t.Context(),
				t,
				admissionLoader,
				selection.PrepareRequest{Generation: nil, Reads: nil, History: map[manifest.NamedResource]struct {
					Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
					Complete bool
				}{owner: {Records: maps.All(records), Complete: persistent}}, Invocation: true},
			)
			assert.NoError(t, failure)
			admissiontest.Execute(t, admissionLoader, proposal)
			snapshot := session.Snapshot()
			for _, id := range identities {
				selected[i] = append(selected[i], snapshot.Reconcile(id))
			}
		}
		return selected
	}
	selected := selectRecords(before)
	var execution *base.Execution
	o.tasks.Go(t.Context(), "entry history", func(ctx context.Context) {
		execution = o.controllers.ReconcileNode(ctx, owner, manifest.DrainNone, schedule.Result{})
	})
	o.tasks.BlockTillDone()
	assert.Equal(t, o.tasks.Failures(), int64(0))

	assert.FatalIf(t, execution == nil, "%v", "entry reconciliation did not run")

	defer execution.Close()
	status, ok := o.store.GetStatus(owner)

	assert.FatalIf(t, !ok || status.Status != store.StatusReady, "entry emission failed: %+v", status)

	_, _, emitted := o.store.GetEmission(owner)
	defer emitted.Finish()
	assert.Equal(t, o.store.GetArtifact(owner, store.ArtifactContent).(*store.Emission).Complete, true)
	after := readHistory()
	assert.Diff(t, after, before)
	wantBefore := [][]bool{{true, false}, {true, false}, {false, false}}
	if *testCaseInput == "empty" {
		wantBefore[0][0] = false
	}
	if persistent {
		assert.Diff(t, selectRecords(after), selected)
	} else {
		assert.Diff(t, selected, wantBefore)
		assert.Diff(t, selectRecords(after), [][]bool{{false, false}, {true, false}, {false, false}})
	}
}

type testBootstrapEntryReceiptDependencySubstitutionsCaseCaseInputs struct {
	testCaseInput **string
	root          *string
	cacheDir      *string
	input         **entryBuildFS
	lifetime      *string
}

func testBootstrapEntryReceiptDependencySubstitutionsCaseCase(
	t *testing.T,
	testCaseInput testBootstrapEntryReceiptDependencySubstitutionsCaseCaseInputs,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	(*testCaseInput.input).builds.Store(0)
	o, err := newTestOrchestrator(
		t,
		Tree{
			Path:     filepath.Join((*testCaseInput.root), "entry"),
			RepoRoot: (*testCaseInput.root),
			Input: &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: (*testCaseInput.root),
				FS:        (*testCaseInput.input),
			},
		},
		Config{CacheDir: (*testCaseInput.cacheDir), Concurrency: 2},
	)
	assert.NoError(t, err)
	defer o.stop()
	if (*(*testCaseInput.testCaseInput)) == "independent" {
		o.store.AddObject(
			&manifest.Kustomization{Name: "prod-ready", Namespace: "control", Path: "./empty"},
		)
		o.store.AddObject(
			&manifest.Kustomization{Name: "${PREFIX:-dev-}ready", Namespace: "${TEAM:-dev}", Path: "./empty"},
		)
	}
	assert.NoError(t, o.bootstrap(t.Context()))
	o.configureControllers()
	if (*(*testCaseInput.testCaseInput)) == "independent" {
		assert.Equal(t, o.entryBinding.Producer, testutil.KustomizationID("apps", "owner"))
		owner := o.store.GetObject(o.entryBinding.Producer).(*manifest.Kustomization)
		assert.Equal(t, owner.DependsOn[0].Name, "${PREFIX:-dev-}ready")
		assert.Equal(t, owner.DependsOn[0].Namespace, "${TEAM:-dev}")
		assert.Equal(
			t,
			o.index.Records[testutil.KustomizationID("control", "supplier")].Declaration.(*manifest.Kustomization).PostBuild.Substitute["PREFIX"],
			"prod-",
		)
	} else {
		assert.Equal(
			t,
			o.index.Records[testutil.KustomizationID("apps", "child")].Declaration.(*manifest.Kustomization).PostBuild.Substitute["VALUE"],
			"frozen",
		)
	}
	assert.Equal(t, (*testCaseInput.input).builds.Load() == 0, persistent && (*testCaseInput.lifetime) == "warm")
	owner := o.entryBinding.Producer
	var reads store.ReadSet
	reads.Init(o.store, owner, nil)
	defer reads.Retire()
	preparedHistory649 := o.controllers.PreviousRender(t.Context(), o.store.GetObject(owner), schedule.Result{})
	if preparedHistory649.Assessment != nil {
		defer preparedHistory649.Assessment.Close()
	}
	records, narrow := preparedHistory649.Records, preparedHistory649.Complete

	assert.Equal(t, records != nil, persistent)
	assert.Equal(t, narrow, persistent)

	found := false
	if records != nil {
		for id := range records {
			found = found || id == testutil.KustomizationID("apps", "child")
		}
	}

	assert.Equal(t, found, persistent)

	reopened, err := sourcecache.New(t.Context(), (*testCaseInput.cacheDir))
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, reopened.Close()) })
	o.ksc.Trees = kustomize.NewTreeCache(reopened, &o.inputs, o.tasks)
	o.cache, o.ksc.Cache = reopened, reopened
	bootstrap := o.cfg.Input
	owners, err := reopened.ProducersForPaths(
		t.Context(),
		[]manifest.SourceEvidence{
			{
				Source: bootstrap.HistoryIdentity(),
				Path:   "entry/kustomization.yaml",
			},
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, len(owners[owner]) != 0, persistent)
	preparedHistory682 := o.controllers.PreviousRender(t.Context(), o.store.GetObject(owner), schedule.Result{})
	if preparedHistory682.Assessment != nil {
		defer preparedHistory682.Assessment.Close()
	}
	again, complete := preparedHistory682.Records, preparedHistory682.Complete

	assert.Equal(t, again != nil, persistent)
	assert.Equal(t, complete, persistent)
	if persistent {
		assert.Diff(t, maps.Collect(again), maps.Collect(records))
	}
	assert.NoError(t, o.run(t.Context()))
}
