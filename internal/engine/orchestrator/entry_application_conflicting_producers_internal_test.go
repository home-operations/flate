package orchestrator

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/home-operations/flate/internal/engine/schedule"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_EntryApplicationConflictingProducers(t *testing.T) {
	t.Parallel()
	run := func() *Result {
		t.Helper()
		root := t.TempDir()
		const url = "https://example.test/entry/conflicts"
		testutil.WriteFile(
			t,
			root,
			"entry/source.yaml",
			"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: self, namespace: apps}\nspec: {url: "+url+"}\n",
		)
		testutil.WriteFile(
			t,
			root,
			"entry/literal.yaml",
			"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: literal, namespace: apps}\n",
		)
		testutil.WriteFile(
			t,
			root,
			"entry/workload.yaml",
			testutil.KustomizationYAML("workload", "apps", "  path: ./workload\n"),
		)
		testutil.WriteFile(t, root, "workload/kustomization.yaml", "resources: []\n")
		testutil.WriteFile(t, root, "elsewhere/kustomization.yaml", "resources: []\n")
		for _, producer := range []struct{ name, path string }{
			{name: "a", path: "./entry"},
			{name: "z", path: "./elsewhere"},
		} {
			testutil.WriteFile(
				t,
				root,
				"entry/"+producer.name+".yaml",
				fmt.Sprintf(`apiVersion: fluxcd.controlplane.io/v1
kind: ResourceSet
metadata: {name: %s, namespace: apps}
spec:
  inputs: [{name: one}]
  resources:
    - apiVersion: fluxcd.controlplane.io/v1
      kind: FluxInstance
      metadata: {name: flux, namespace: apps}
      spec:
        sync: {name: self, kind: GitRepository, url: '%s', ref: refs/heads/main, path: %s}
`, producer.name, url, producer.path),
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
			Kind:      "FluxInstance",
			Namespace: "apps",
			Name:      "flux",
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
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
		losingSyncReconciled := make(chan struct{})
		var losingSyncPublished bool
		var ownerBeforeWinningSync manifest.NamedResource
		var objectBeforeWinningSync manifest.BaseManifest
		o.controllers.ResourceSet = &entryPublicationController{
			reconcileController: o.rsc,
			target:              winner,
			before: func(ctx context.Context) {
				o.tasks.YieldSlot(func() {
					select {
					case <-losingSyncReconciled:
					case <-ctx.Done():
					}
				})
			},
		}
		o.controllers.Kustomization = &entryPublicationController{
			reconcileController: o.ksc,
			target:              syncID,
			before: func(context.Context) {
				syncObject, ok := o.store.GetObject(syncID).(*manifest.Kustomization)
				if ok && syncObject.Path == "./elsewhere" && objectBeforeWinningSync == nil {
					ownerBeforeWinningSync = o.store.EmissionOwner(id)
					objectBeforeWinningSync = o.store.GetObject(id)
				}
			},
			after: sync.OnceFunc(func() {
				losingSyncPublished = o.store.HasInventory(syncID)
				close(losingSyncReconciled)
			}),
		}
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
		result, err := o.collectResult(ctx, o.run(ctx))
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
	first, second := run(), run()
	assert.Diff(t, outputByParent(first.Manifests), outputByParent(second.Manifests))
	assert.Diff(t, first.Warnings, second.Warnings)
}

type entryPublicationController struct {
	reconcileController

	target manifest.NamedResource
	before func(context.Context)
	after  func()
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
	c.before(ctx)
	result := c.reconcileController.ReconcileNode(ctx, id, level, previous)
	if c.after != nil {
		c.after()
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
