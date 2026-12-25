package orchestrator

import (
	"maps"
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/schedule"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBuildChangeFilter_PreviousRenderNarrowing(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"literal", "substitute_from", "helm_values_from"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testBuildChangeFilterPreviousRenderNarrowingCase(
				t,
				&mode,
			)
		},
		)
	}
}

func testBuildChangeFilterPreviousRenderNarrowingCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""

	root := t.TempDir()
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("emitter.yaml", "consumer.yaml"))
	emitterInput := manifesttest.Kustomization("apps", "emitter", "./producers")
	emitterInput.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ROOT": "apps/red"}}
	if *testCaseInput == "substitute_from" {
		emitterInput.Spec.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "supplied"}},
		}
	}
	testutil.WriteFile(t, root, "flux/emitter.yaml", manifesttest.YAML(emitterInput))
	consumer := manifesttest.Kustomization("apps", "consumer", "./apps")
	consumer.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "target")
	testutil.WriteManifests(t, root, "flux/consumer.yaml", consumer)
	testutil.WriteFile(t, root, "producers/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"producers/cm.yaml",
		manifesttest.ConfigMap("apps", "target", map[string]string{"value": "rendered"}),
	)
	if (*testCaseInput) == "helm_values_from" {
		testutil.WriteFile(
			t,
			root,
			"flux/kustomization.yaml",
			manifesttest.Resources("emitter.yaml", "consumer.yaml", "charts.yaml", "supplied.yaml"),
		)
		emitter := testutil.HelmRelease(
			"emitter",
			"apps",
			"./charts/demo",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "charts"},
		)
		emitter.Spec.Interval.Duration = 10 * time.Minute
		emitter.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "supplied"}}
		testutil.WriteManifests(t, root, "flux/emitter.yaml", emitter)
		testutil.WriteFile(
			t,
			root,
			"flux/charts.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "charts", "https://fixture.invalid/repo"),
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"flux/supplied.yaml",
			manifesttest.ConfigMap("apps", "supplied", map[string]string{"values.yaml": "{}"}),
		)
		testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
	}

	tree := Tree{
		Path:     filepath.Join(root, "flux"),
		RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/repo"},
	}

	cfg := Config{
		CacheDir:    t.TempDir(),
		Concurrency: 2,
		Supply: []store.Declaration{
			{
				Doc: testutil.ObjectDocument(
					&manifest.ConfigMap{Name: "supplied", Namespace: "apps", Data: map[string]any{"ROOT": "apps/red"}},
				),
				Role: store.SuppliedDeclaration,
				Obj: &manifest.ConfigMap{
					Name:      "supplied",
					Namespace: "apps",
					Data:      map[string]any{"ROOT": "apps/red"},
				},
			},
		},
		StrictSubstitutions: true,
	}
	warm, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	assert.NoError(t, warm.bootstrap(t.Context()))
	warm.configureControllers()
	owner := testutil.KustomizationID("apps", "emitter")
	if (*testCaseInput) == "helm_values_from" {
		owner = (&manifest.HelmRelease{Name: "emitter", Namespace: "apps"}).Named()
	}
	reads := &store.ReadSet{}
	reads.Init(warm.store, owner, nil)
	declaration := warm.index.Records[owner].Declaration
	preparedHistory640 := warm.controllers.PreviousRender(t.Context(), declaration, schedule.Result{})
	if preparedHistory640.Assessment != nil {
		defer preparedHistory640.Assessment.Close()
	}
	records, narrow := preparedHistory640.Records, preparedHistory640.Complete
	assert.Equal(t, records == nil, true)
	assert.Equal(t, narrow, false)
	if (*testCaseInput) == "helm_values_from" {
		supplied := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "supplied"}
		assert.Equal(t, warm.store.GetObject(supplied) != nil, true)
		assert.Equal(t, warm.store.Policy(supplied).Supplied(), true)
		assert.Equal(t, warm.store.EmissionOwner(supplied), manifest.NamedResource{})
		reads.Retire()
		reconcileEntryForTest(t, warm)
		assert.Equal(t, warm.store.EmissionOwner(supplied), warm.entryBinding.Producer)
		assert.Equal(t, warm.store.GetDeclaration(supplied) != nil, true)
		info := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
			Tasks: warm.tasks,
			Store: warm.store,
			ID: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "apps",
				Name:      "charts",
			},
			ReconcileNode: warm.src.ReconcileNode,
		})
		assert.Equal(t, info.Status, store.StatusReady)
		reads.Init(warm.store, owner, nil)
		hr := declaration.(*manifest.HelmRelease)
		prepared, localErr := helm.Prepare(
			hr,
			helm.NewSources(reads, nil).Declaration,
			resolveHistoryInputs(hr, values.NewStoreProvider(reads, reads.ID()), warm.cfg.missing),
			warm.hrc.Helm.ValuesCache(),
		)
		assert.NoError(t, localErr)
		_, receipt, localErr := testutil.RenderMaps(
			warm.hrc.Helm.Template(
				t.Context(),
				prepared,
				prepared.Values,
				helm.RenderOptions{
					Options: warm.hrc.Options,
					Sources: helm.NewSources(reads, nil),
				},
			),
		)
		assert.NoError(t, localErr)
		assert.NoError(
			t,
			warm.hrc.Cache.RecordRender(
				t.Context(),
				sourcecache.RenderAcceptance{
					Owner:   owner,
					Receipt: receipt,
					Records: func(func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {},
					Sources: []manifest.SourceEvidence{},
				},
			),
		)
	} else {
		reconcileEntryForTest(t, warm)
		info := controllertest.DispatchToFixpoint(
			t.Context(),
			t,
			controllertest.Dispatch{
				Tasks:         warm.tasks,
				Store:         warm.store,
				ID:            owner,
				ReconcileNode: warm.ksc.ReconcileNode,
			},
		)
		assert.Equal(t, info.Status, store.StatusReady)
	}
	preparedHistory700 := warm.controllers.PreviousRender(t.Context(), declaration, schedule.Result{})
	if preparedHistory700.Assessment != nil {
		defer preparedHistory700.Assessment.Close()
	}
	records, narrow = preparedHistory700.Records, preparedHistory700.Complete
	assert.Equal(t, records != nil, persistent)
	assert.Equal(t, narrow, persistent)
	switch {
	case !persistent:
		assert.Equal(t, records == nil, true)
	case (*testCaseInput) == "helm_values_from":
		for range records {
			t.Fatal("accepted empty history gained a child")
		}
	default:
		record, found := maps.Collect(records)[manifest.NamedResource{
			Kind: manifest.KindConfigMap, Name: "target", Namespace: "apps",
		}]
		assert.Equal(t, found, true)
		assert.Equal(t, record.Productions[0].Owner, owner)
	}
	reads.Retire()
	for range warm.store.Sweep() {
	}
	warm.stop()
	tree.ExternalChanges, err = change.Qualify(t.Context(),
		detectChanges(t, []string{"flux/consumer.yaml"}, []string{"flux/consumer.yaml"}),
		change.SourcePair{Stores: [2]*store.Store{store.New(), store.New()}}, manifest.WorkScope{})
	assert.NoError(t, err)
	fresh, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	t.Cleanup(func() { fresh.stop() })
	if (*testCaseInput) == "helm_values_from" {
		assert.NoError(t, fresh.prepareBootstrap(t.Context()))
		assert.NoError(t, fresh.completeBootstrap(t.Context()))
		supplied := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "supplied"}
		var entryReads store.ReadSet
		entryReads.Init(fresh.store, fresh.entryBinding.Producer, nil)
		_, _, entry := entryReads.GetEmission(fresh.entryBinding.Producer)
		entry.Children = []store.Child{{Obj: declaration}, {Obj: warm.store.GetObject(supplied)}}
		entryReads.Bind(&entry)
		fresh.store.RecordEmitted(fresh.entryBinding.Producer, &entry, nil)
		entry.Finish()
		entryReads.Retire()
		assert.Equal(t, fresh.store.EmissionOwner(supplied), fresh.entryBinding.Producer)
		assert.NoError(t, fresh.prepareInvocation(t.Context()))
		assert.NoError(t, fresh.installAdmission(t.Context()))
	} else {
		assert.NoError(t, fresh.bootstrap(t.Context()))
	}
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(owner), (*testCaseInput) != "helm_values_from")
	assert.Equal(t, fresh.selection.Snapshot().Reconcile(testutil.KustomizationID("apps", "consumer")), true)
	assert.Equal(t, fresh.store.GetArtifact(owner, store.ArtifactContent) == nil, true)
}
