package orchestrator

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/source/gittree"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	kustomizationctrl "github.com/home-operations/flate/internal/engine/controllers/kustomization"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_EntryApplicationBindingLifecycle(t *testing.T) {
	t.Parallel()
	f := newBindingLifecycleFixture(t)
	assert.NoError(t, f.orchestrator.bootstrap(t.Context()))
	assert.Equal(t, f.orchestrator.entryBinding.Producer, testutil.KustomizationID("apps", "z"))
	assert.Equal(t, len(f.orchestrator.admission.EntryProducers()), 0)
	initial := make(chan struct{})
	f.orchestrator.controllers.Kustomization = bindingLifecycleEntryController{
		reconcileController: f.orchestrator.ksc,
		state:               f,
		initial:             initial,
	}
	assert.NoError(t, f.orchestrator.run(t.Context()))
	f.assertBinding(t, "a", 1, "a", "z")
	assert.Equal(t, f.orchestrator.store.EmissionOwner(testutil.KustomizationID("apps", "a")), f.parent)
	f.assertQuiescent(t)
	f.replaceParent(t, false)
	assert.NoError(t, f.orchestrator.runDAG(t.Context()))
	f.assertBinding(t, "z", 0, "z")
	f.assertQuiescent(t)
	seed := bindingLifecycleObject(t, manifesttest.YAML(manifesttest.Kustomization("apps", "seed-owner", "./empty")))
	f.orchestrator.store.AddObject(seed.Object, seed.Document)
	assert.NoError(t, f.orchestrator.runDAG(t.Context()))
	assert.ErrorIf(
		t,
		f.orchestrator.entryBinding.Producer == testutil.KustomizationID("apps", "a") ||
			f.orchestrator.entryBinding.Producer == testutil.KustomizationID("apps", "z"),
		"withdrawn applier remained bound",
	)
	warnings := f.orchestrator.store.Warnings()
	for i := range warnings {
		assert.ErrorIf(
			t,
			warnings[i].Category == manifest.WarnConflictingProducers,
			"withdrawal retained a stale binding advisory",
		)
	}
}

func TestRender_NamedEntryApplicationWithdrawal(t *testing.T) {
	t.Parallel()
	for _, namespace := range []string{"explicit", "omitted"} {
		t.Run(namespace, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"cluster/kustomization.yaml",
				manifesttest.Resources("source.yaml", "bootstrap.yaml", "workload.yaml"),
			)
			testutil.WriteFile(
				t,
				root,
				"cluster/bootstrap/factory/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"factory.yaml"}}),
			)
			testutil.WriteManifests(
				t,
				root,
				"cluster/bootstrap.yaml",
				manifesttest.KustomizationFrom(
					"apps",
					"bootstrap",
					"./cluster/bootstrap/factory",
					manifesttest.GitSource("", "self"),
				),
			)
			testutil.WriteFile(
				t,
				root,
				"cluster/source.yaml",
				manifesttest.YAML(
					&sourcev1.GitRepository{
						Name:      "self",
						Namespace: "apps",
						Spec: sourcev1.GitRepositorySpec{
							URL:       "https://fixture.invalid/repo",
							Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
						},
					},
				),
			)
			testutil.WriteManifests(
				t,
				root,
				"cluster/workload.yaml",
				manifesttest.KustomizationFrom("apps", "workload", "./payload", manifesttest.GitSource("", "self")),
			)
			testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources("config.yaml"))
			testutil.WriteManifests(t, root, "payload/config.yaml", manifesttest.ConfigMap("", "payload", nil))
			workloadPatch := fluxpatch.Patch{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: "workload"},
				Patch:  manifesttest.JSONPatch("add", "/spec/targetNamespace", "patched"),
			}
			generatedInstance := syncApplication("flux", "sync", "https://fixture.invalid/repo", "./cluster")
			generatedInstance.Spec.Distribution.Version = "2.6.x"
			generatedInstance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: "sync"},
				Patch:  manifesttest.JSONPatch("add", "/spec/patches", []fluxpatch.Patch{workloadPatch}),
			}}}
			generatedFactory := &fluxopv1.ResourceSet{
				Name: "factory",
				Spec: fluxopv1.ResourceSetSpec{ResourcesTemplate: manifesttest.YAML(generatedInstance)},
			}
			if namespace == "explicit" {
				generatedFactory.Namespace = generatedInstance.Namespace
			}
			testutil.WriteManifests(t, root, "cluster/bootstrap/factory/factory.yaml", generatedFactory)
			workload := testutil.KustomizationID("apps", "workload")
			syncRoot := testutil.KustomizationID("apps", "sync")
			o, err := newTestOrchestrator(t, Tree{
				Path: root, RepoRoot: root, SelfURLs: []string{"https://fixture.invalid/repo"},
			}, Config{
				Concurrency: 2,
				CacheDir:    t.TempDir(),
				Selection:   selection.Request{Roots: []manifest.NamedResource{workload}},
			})
			assert.NoError(t, err)
			t.Cleanup(o.stop)
			assert.NoError(t, o.bootstrap(t.Context()))
			assert.NoError(t, o.run(t.Context()))

			factory := (&manifest.ResourceSet{Name: "factory", Namespace: "apps"}).Named()
			instance := (&manifest.RawObject{Kind: fluxopv1.FluxInstanceKind, APIVersion: fluxopv1.GroupVersion.String(), Namespace: "apps", Name: "flux"}).Named()
			assert.Equal(t, o.store.EmissionOwner(instance), factory)
			assert.Equal(t, o.store.EmissionOwner(workload), syncRoot)
			patched, ok := o.store.GetDeclaration(workload).(*manifest.Kustomization)
			assert.FatalIf(t, !ok, "generated root did not emit the workload")
			assert.Equal(t, patched.TargetNamespace, "patched")
			assert.Equal(t, o.selection.Snapshot().OrdinaryDemand(syncRoot), true)
			assert.Equal(t, o.selection.Snapshot().Output(workload), true)
			current, ok := o.store.GetDeclaration(factory).(*manifest.ResourceSet)
			assert.FatalIf(t, !ok, "normalized ResourceSet was not admitted")
			empty := *current
			empty.ResourcesTemplate = manifesttest.YAML(manifesttest.ConfigMap("apps", "replacement", nil))
			o.store.AddObject(&empty, testutil.ObjectDocument(&empty))
			assert.NoError(t, o.runDAG(t.Context()))

			assert.Equal(t, o.store.GetDeclaration(syncRoot) == nil, true)
			assert.Equal(t, o.store.EmissionOwner(workload), manifest.NamedResource{})
			proposal, err := o.selection.Prepare(t.Context(), selection.PrepareRequest{Invocation: true})
			assert.NoError(t, err)
			defer proposal.Retire()
			assert.Equal(t, slices.Contains(proposal.Selected, workload), true)
			assert.Equal(t, slices.Contains(proposal.Ordinary, syncRoot), false)
		})
	}
}

func TestAcceptEntry_UsesSupportOwner(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		direct, retain bool
	}{
		{name: "previous entry supplies current support", direct: true, retain: true},
		{name: "current support descends from previous entry", retain: true},
		{name: "only the receipt owner descends from previous entry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := newBindingLifecycleFixture(t).orchestrator
			assert.NoError(t, o.bootstrap(t.Context()))
			producer := o.entryBinding.Producer
			previous := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "./former", manifest.NamedResource{})
			o.store.AddObject(previous)
			support := &manifest.ConfigMap{Name: "support", Namespace: "apps"}
			receipt := &manifest.ConfigMap{Name: "receipt", Namespace: "apps"}
			child := receipt
			if tc.retain {
				child = support
			}
			o.store.RecordEmitted(previous.Named(), &store.Emission{
				Children: []store.Child{{Obj: child}}, Complete: true,
			}, nil)
			parent, found := o.store.Parent(child.Named(), o.index)
			assert.FatalIf(
				t,
				!found || parent != previous.Named(),
				"missing previous producer relation for %s",
				child.Named(),
			)

			o.admission.AddApplication(o.store, o.store.GetDeclaration(producer))
			_, binding, err := o.admission.BindEntry(t.Context(), o.store)
			assert.NoError(t, err)
			assert.FatalIf(t, binding.Reads == nil || binding.Producer != producer, "entry proposal = %v", binding)
			defer binding.Reads.ReleaseCapture()
			defer o.store.Retire(binding.Reads)
			binding.Entry = &kustomize.EntryEvidence{Owner: receipt.Named()}
			binding.SupportOwner = support.Named()
			if tc.direct {
				binding.SupportOwner = previous.Named()
				_, found := o.store.Parent(previous.Named(), o.index)
				assert.Equal(t, found, false)
			}
			o.entryBinding.Producer = previous.Named()

			accepted, err := o.acceptEntry(t.Context(), &binding)
			assert.NoError(t, err)
			assert.Equal(t, accepted, true)
			assert.Equal(t, o.store.GetDeclaration(previous.Named()) != nil, tc.retain)
		})
	}
}

type bindingLifecycleFixture struct {
	orchestrator *Orchestrator
	parent       manifest.NamedResource
	a, z         atomic.Int32
	released     sync.Once
}

func newBindingLifecycleFixture(t *testing.T) *bindingLifecycleFixture {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("payload.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"entry/payload.yaml",
		manifesttest.ConfigMap("", "payload", map[string]string{"value": "unchanged"}),
	)
	testutil.WriteFile(t, root, "outside/kustomization.yaml", manifesttest.Resources("applier.yaml"))
	owner := manifesttest.KustomizationFrom(
		"apps",
		"a",
		"./entry",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.TargetNamespace = "from-a"
	testutil.WriteManifests(t, root, "outside/applier.yaml", owner)
	testutil.WriteFile(t, root, "empty/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "seed/kustomization.yaml", manifesttest.Resources("applier.yaml"))
	ownerOwner := manifesttest.Kustomization("apps", "z", "./entry")
	ownerOwner.Spec.TargetNamespace = "from-z"
	testutil.WriteManifests(t, root, "seed/applier.yaml", ownerOwner)
	o, err := newTestOrchestrator(
		t,
		Tree{Path: filepath.Join(root, "entry"), RepoRoot: root},
		Config{CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.NoError(t, err)
	stageBindingLifecycleRoot(t, o, root)
	f := &bindingLifecycleFixture{
		orchestrator: o,
		parent: manifest.NamedResource{
			Group:     manifest.FluxKustomizeDomain,
			Kind:      manifest.KindKustomization,
			Namespace: "apps",
			Name:      "zz-late-owner",
		},
	}
	f.replaceParent(t, true)
	return f
}

func bindingLifecycleObject(t *testing.T, text string) manifest.ParsedDoc {
	t.Helper()
	docs, err := manifest.DecodeDocs(strings.NewReader(text), manifest.RequiredDocuments)
	assert.NoError(t, err)
	assert.FatalIf(t, len(docs) != 1, "lifecycle fixture expected one declaration")
	parsed, err := manifest.ParseDoc(docs[0].Document, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	return parsed
}

func (f *bindingLifecycleFixture) replaceParent(t *testing.T, include bool) {
	t.Helper()
	path := "./empty"
	if include {
		path = "./outside"
	}
	parent := bindingLifecycleObject(
		t,
		manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"zz-late-owner",
				path,
				manifesttest.GitSource("flux-system", "flux-system"),
			),
		),
	)
	f.orchestrator.store.AddObject(parent.Object, parent.Document)
}

func (f *bindingLifecycleFixture) assertBinding(t *testing.T, name string, conflicts int, ordinary ...string) {
	t.Helper()
	o := f.orchestrator
	id := testutil.KustomizationID("apps", name)
	assert.Equal(t, o.entryBinding.Producer, id)
	assert.Equal(t, len(o.admission.EntryProducers()), 0)
	owner := o.store.EmissionOwner(id)
	if owner == (manifest.NamedResource{}) {
		owner = id
	}
	output, accepted := o.store.GetArtifact(owner, store.ArtifactContent).(*store.Emission)
	assert.ErrorIf(
		t,
		!accepted || !output.Complete || !output.OutputReads.Valid() || output.Render == nil,
		"binding publishing owner lost its accepted rendering receipt",
	)
	var conflictCount, ownCount int
	warnings := o.store.Warnings()
	for i := range warnings {
		warning := &warnings[i]
		switch warning.Category {
		case manifest.WarnConflictingProducers:
			conflictCount++
			assert.Equal(t, warning.Count, 1)
		case "EntryExecution":
			ownCount++
		}
	}
	assert.Equal(t, conflictCount, conflicts)
	assert.Equal(t, ownCount, 1)
	// Round 9 ruling 2 keeps each ordinary applier output after the binding moves.
	want := make(map[manifest.NamedResource]int, len(ordinary))
	for _, producer := range ordinary {
		want[testutil.KustomizationID("apps", producer)] = 1
	}
	payloads := make(map[manifest.NamedResource]int)
	for _, batch := range o.collectManifests() {
		for _, document := range batch.Documents {
			if manifest.DocKind(document) == manifest.KindConfigMap &&
				manifest.DocMetadata(document).Name == "payload" {
				parent := batch.Parent.Named()
				payloads[parent]++
				assert.Equal(t, manifest.DocMetadata(document).Namespace, "from-"+parent.Name)
			}
		}
	}
	assert.Diff(t, payloads, want)
}

func (f *bindingLifecycleFixture) assertQuiescent(t *testing.T) {
	t.Helper()
	beforeA, beforeZ := f.a.Load(), f.z.Load()
	binding, warnings := f.orchestrator.entryBinding, f.orchestrator.store.Warnings()
	dispatcher := dagDispatcher{f.orchestrator}
	for range 2 {
		progressed, err := f.orchestrator.admitEntry(t.Context())
		assert.NoError(t, err)
		assert.Equal(t, progressed, false)
		assert.Equal(t, len(dispatcher.Sweep(t.Context(), true)), 0)
	}
	assert.Equal(t, f.a.Load(), beforeA)
	assert.Equal(t, f.z.Load(), beforeZ)
	assert.Equal(t, f.orchestrator.entryBinding, binding)
	assert.Diff(t, f.orchestrator.store.Warnings(), warnings)
}

type bindingLifecycleEntryController struct {
	reconcileController

	state   *bindingLifecycleFixture
	initial chan struct{}
}

func (c bindingLifecycleEntryController) ReconcileNode(
	ctx context.Context,
	id manifest.NamedResource,
	level manifest.DrainLevel,
	previous schedule.Result,
) *base.Execution {
	if id == c.state.parent {
		c.state.orchestrator.tasks.YieldSlot(func() {
			select {
			case <-c.initial:
			case <-ctx.Done():
			}
		})
	}
	execution := c.reconcileController.ReconcileNode(ctx, id, level, previous)
	output, ok := c.state.orchestrator.store.GetArtifact(id, store.ArtifactContent).(*store.Emission)
	if execution != nil && ok && output.Complete && output.OutputReads.Valid() {
		if id.Name == "a" || id.Name == "z" {
			execution.Reads.AddWarning(
				manifest.Warning{Category: "EntryExecution", Message: "entry controller warning"},
			)
		}
		switch id.Name {
		case "a":
			c.state.a.Add(1)
		case "z":
			c.state.z.Add(1)
			c.state.released.Do(func() { close(c.initial) })
		}
	}
	return execution
}

func stageBindingLifecycleRoot(t *testing.T, o *Orchestrator, root string) {
	t.Helper()
	view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Source, Current: o.cfg.Input.FS})
	assert.NoError(t, err)
	o.cfg.Input = o.cfg.Input.WithSourceView(view)
	bootstrap, _ := manifest.BootstrapSourceID.BindLocal(root)
	o.store.AddObject(bootstrap)
	o.store.SetArtifact(manifest.BootstrapSourceID, o.cfg.Input)
	o.store.UpdateStatus(manifest.BootstrapSourceID, store.StatusInfo{Status: store.StatusReady})
	seed := bindingLifecycleObject(t, manifesttest.YAML(manifesttest.Kustomization("apps", "seed-owner", "./seed")))
	o.store.AddObject(seed.Object, seed.Document)
	controller := kustomizationctrl.New(o.store, o.tasks, o.ksc.Trees)
	controller.Configure(kustomizationctrl.Options{Cache: o.cache}, cache.RetryConfig{})
	info := controllertest.DispatchToFixpoint(
		t.Context(),
		t,
		controllertest.Dispatch{
			Tasks:         o.tasks,
			Store:         o.store,
			ID:            seed.Object.Named(),
			ReconcileNode: controller.ReconcileNode,
		},
	)
	assert.Equal(t, info.Status, store.StatusReady)
	assert.Equal(t, o.store.EmissionOwner(testutil.KustomizationID("apps", "z")), seed.Object.Named())
}

func syncApplication(instance, name, url, path string) *fluxopv1.FluxInstance {
	return &fluxopv1.FluxInstance{Name: instance, Namespace: "apps", Spec: fluxopv1.FluxInstanceSpec{
		Sync: &fluxopv1.Sync{
			Name: name,
			Kind: sourcev1.GitRepositoryKind,
			URL:  url,
			Ref:  "refs/heads/main",
			Path: path,
		},
	}}
}
