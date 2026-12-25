package orchestrator

import (
	"context"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_EntryApplicationConflictingProducers(t *testing.T) {
	t.Parallel()
	first, second := renderEntryApplicationConflict(t), renderEntryApplicationConflict(t)
	assert.Diff(t, outputByParent(first.Manifests), outputByParent(second.Manifests))
	assert.Diff(t, first.Warnings, second.Warnings)
}

func renderEntryApplicationConflict(t *testing.T) *Result {
	t.Helper()
	root := t.TempDir()
	const url = "https://example.test/entry/conflicts"
	testutil.WriteFile(
		t,
		root,
		"entry/source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "self", "https://example.test/entry/conflicts"),
		),
	)
	testutil.WriteManifests(t, root, "entry/literal.yaml", manifesttest.ConfigMap("apps", "literal", nil))
	testutil.WriteManifests(
		t,
		root,
		"entry/workload.yaml",
		manifesttest.Kustomization("apps", "workload", "./workload"),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/prerequisite.yaml",
		manifesttest.Kustomization("apps", "prerequisite", "./prerequisite"),
	)
	testutil.WriteFile(t, root, "prerequisite/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "workload/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "elsewhere/kustomization.yaml", manifesttest.Resources())
	for _, producer := range []struct{ name, path string }{{"a", "./entry"}, {"z", "./elsewhere"}} {
		instance := syncApplication("flux", "self", url, producer.path)
		if producer.name == "a" {
			instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{
				{
					Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: "self"},
					Patch: manifesttest.JSONPatch(
						"add",
						"/spec/dependsOn",
						[]kustomizev1.DependencyReference{{Name: "prerequisite"}},
					),
				},
			}}
		}
		testutil.WriteManifests(
			t,
			root,
			"entry/"+producer.name+".yaml",
			&fluxopv1.ResourceSet{Name: producer.name, Namespace: instance.Namespace, Spec: fluxopv1.ResourceSetSpec{
				Inputs: []fluxopv1.ResourceSetInput{
					manifesttest.SetInput(map[string]any{"name": "one"}),
				},
				Resources: []*apix.JSON{manifesttest.JSON(instance)},
			}},
		)
	}
	o, err := newTestOrchestrator(
		t,
		Tree{Path: filepath.Join(root, "entry"), RepoRoot: root, SelfURLs: []string{url}},
		Config{CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.NoError(t, err)
	assert.NoError(t, o.bootstrap(t.Context()))
	assert.Equal(t, o.entryBinding.Producer, manifest.NamedResource{})
	id := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      fluxopv1.FluxInstanceKind,
		Namespace: "apps",
		Name:      "flux",
	}
	winner := manifest.NamedResource{
		Group:     manifest.FluxOperatorDomain,
		Kind:      manifest.KindResourceSet,
		Namespace: "apps",
		Name:      "z",
	}
	syncID := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "self",
	}
	prerequisite := testutil.KustomizationID("apps", "prerequisite")
	releasePrerequisite := make(chan struct{})
	losingInventory := make(chan struct{})
	var losingSyncPublished bool
	var ownerBeforeWinningSync manifest.NamedResource
	var objectBeforeWinningSync manifest.BaseManifest
	o.controllers.ResourceSet = &entryPublicationController{
		reconcileController: o.rsc,
		target:              winner,
		before: func(ctx context.Context) bool {
			waitForPublication(ctx, o.tasks, losingInventory)
			losingSyncPublished = ctx.Err() == nil && o.store.HasInventory(syncID)
			return losingSyncPublished
		},
	}
	source := (&manifest.GitRepository{Name: "self", Namespace: "apps"}).Named()
	releaseSource := make(chan struct{})
	o.controllers.Source = &afterPublicationController{
		reconcileController: o.src,
		published:           releaseSource,
		only:                source,
		tasks:               o.tasks,
	}
	var firstAssessment sync.Once
	var prerequisiteAssessment sync.Once
	o.controllers.Kustomization = &entryPublicationController{
		reconcileController: &entryPublicationController{
			reconcileController: o.ksc,
			target:              prerequisite,
			before: func(ctx context.Context) bool {
				waitForPublication(ctx, o.tasks, releasePrerequisite)
				return ctx.Err() == nil
			},
		},
		target: syncID,
		before: func(context.Context) bool {
			syncObject, ok := o.store.GetObject(syncID).(*manifest.Kustomization)
			if ok && syncObject.Path == "./elsewhere" && objectBeforeWinningSync == nil {
				ownerBeforeWinningSync = o.store.EmissionOwner(id)
				objectBeforeWinningSync = o.store.GetObject(id)
			}
			return true
		},
		after: func(execution *base.Execution) {
			firstAssessment.Do(func() {
				assert.Equal(t, execution.Outcome(), schedule.Blocked)
				assert.Diff(t, execution.Blocked, []manifest.NamedResource{source, prerequisite})
				close(releaseSource)
			})
			if slices.Contains(execution.Blocked, source) {
				return
			}
			prerequisiteAssessment.Do(func() {
				assert.Equal(t, execution.Outcome(), schedule.Blocked)
				assert.Diff(t, execution.Blocked, []manifest.NamedResource{prerequisite})
				assert.Equal(t, o.store.HasInventory(syncID), false)
				close(releasePrerequisite)
			})
		},
	}
	unsubscribeInventory := o.store.AddListener(
		store.EventArtifactUpdated, completedInventorySignal(syncID, losingInventory), false,
	)
	defer unsubscribeInventory()
	var mu sync.Mutex
	var published []string
	unsubscribe := o.store.AddListener(store.EventObjectAdded, func(added manifest.NamedResource, payload any) {
		obj, ok := payload.(*manifest.RawObject)
		if added != id || !ok {
			return
		}
		application, valid := obj.EntryApplication()
		if !valid {
			return
		}
		mu.Lock()
		published = append(published, application.Path)
		mu.Unlock()
	}, false)
	defer unsubscribe()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	runErr := o.run(ctx)
	if ctx.Err() != nil {
		for _, gate := range []struct {
			name string
			done <-chan struct{}
		}{
			{name: "first apps/self assessment", done: releaseSource},
			{name: "prerequisite-only apps/self assessment", done: releasePrerequisite},
			{name: "completed apps/self inventory", done: losingInventory},
		} {
			select {
			case <-gate.done:
			default:
				t.Errorf("publication gate still pending: %s", gate.name)
			}
		}
		t.Fatalf("entry conflict render: %v", ctx.Err())
	}
	result, err := o.collectResult(ctx, runErr)
	t.Cleanup(result.Close)
	assert.NoError(t, err)
	assert.Diff(t, published, []string{"./entry", "./elsewhere"})
	assert.Equal(t, o.entryBinding.Producer, manifest.NamedResource{})
	assert.Equal(t, losingSyncPublished, true)
	assert.Equal(t, ownerBeforeWinningSync, winner)
	before, ok := objectBeforeWinningSync.(*manifest.RawObject)
	assert.FatalIf(t, !ok, "winner before the winning sync: %T", objectBeforeWinningSync)
	beforeApplication, valid := before.EntryApplication()
	assert.Equal(t, valid, true)
	assert.Equal(t, beforeApplication.Path, "./elsewhere")
	assert.Equal(t, o.store.EmissionOwner(id), winner)
	final := o.store.GetObject(id)
	obj, ok := final.(*manifest.RawObject)
	assert.FatalIf(t, !ok, "winner after drain: %T", final)
	application, valid := obj.EntryApplication()
	assert.Equal(t, valid, true)
	assert.Equal(t, application.Path, "./elsewhere")
	assertEntryApplicationConflicts(t, result, id, winner)
	return result
}

func completedInventorySignal(target manifest.NamedResource, ready chan<- struct{}) func(manifest.NamedResource, any) {
	signal := sync.OnceFunc(func() { close(ready) })
	return func(id manifest.NamedResource, payload any) {
		emission, ok := payload.(*store.Emission)
		if id == target && ok && emission != nil && emission.Complete {
			signal()
		}
	}
}

func TestCompletedInventorySignal_WaitsForCompleteEmission(t *testing.T) {
	t.Parallel()
	id := testutil.KustomizationID("apps", "self")
	ready := make(chan struct{})
	listener := completedInventorySignal(id, ready)
	listener(id, &store.Emission{})
	select {
	case <-ready:
		t.Fatal("partial apps/self emission opened the publication gate")
	default:
	}
	listener(id, &store.Emission{Complete: true})
	select {
	case <-ready:
	default:
		t.Fatal("complete apps/self emission left the publication gate closed")
	}
}

type entryPublicationController struct {
	reconcileController

	target manifest.NamedResource
	before func(context.Context) bool
	after  func(*base.Execution)
}

func (c *entryPublicationController) ReconcileNode(
	ctx context.Context,
	id manifest.NamedResource,
	level manifest.DrainLevel,
	previous schedule.Result,
) *base.Execution {
	if id != c.target {
		return c.reconcileController.ReconcileNode(ctx, id, level, previous)
	}
	if !c.before(ctx) {
		return nil
	}
	result := c.reconcileController.ReconcileNode(ctx, id, level, previous)
	if c.after != nil {
		c.after(result)
	}
	return result
}

func assertEntryApplicationConflicts(t *testing.T, result *Result, id, winner manifest.NamedResource) {
	t.Helper()
	for _, docs := range outputByParent(result.Manifests) {
		for _, doc := range docs {
			metadata := manifest.DocMetadata(doc)
			name := metadata.Name
			assert.ErrorIf(
				t,
				manifest.DocKind(doc) == manifest.KindConfigMap && name == "literal",
				"%v",
				"retired application admitted the literal root document",
			)
		}
	}
	warnings := result.Warnings
	if len(warnings) != 1 {
		t.Errorf("warnings for %s: %+v", id, warnings)
	}
	if len(warnings) == 1 {
		warning := warnings[0]
		assert.Equal(t, warning.Resource, id)
		assert.Equal(t, warning.Category, manifest.WarnConflictingProducers)
		assert.Equal(t, warning.Count, 1)
		assert.Equal(t, warning.Message, "conflicting producers; using "+winner.String())
		loser := winner
		loser.Name = "a"
		assert.Diff(t, warning.Detail, []string{loser.String(), winner.String()})
	}
}
