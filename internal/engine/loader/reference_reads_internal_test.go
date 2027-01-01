package loader

import (
	"context"
	"testing"
	"testing/fstest"
	"testing/synctest"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPreparedLocalReads_ReusesAcceptedMaterial(t *testing.T) {
	t.Parallel()
	loader := &Loader{}
	spec := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "app"}
	source := &store.SourceArtifact{Content: "input", FS: fstest.MapFS{}}
	captured := &kustomizeinput.LocalInputs{Source: source, Spec: spec, Usable: true}
	loader.footprints().readFootprint(t.Context(),
		&referenceFootprint{key: referenceFootprintKey{reader: spec.Named()}, input: source, spec: spec},
		func(context.Context, *store.SourceArtifact, *manifest.Kustomization, string) *kustomizeinput.LocalInputs {
			return captured
		},
	)
	st := store.New()
	sourceID := manifest.BootstrapSourceID
	st.SetArtifact(sourceID, source)
	var requester store.ReadSet
	requester.Init(st, spec.Named(), nil)
	defer requester.Retire()
	requester.GetArtifact(sourceID, store.ArtifactContent)
	request := source.WithReads(&requester)
	declaration := spec.Clone()
	assert.Equal(t, loader.PreparedLocalReads(declaration, request), captured)
	declaration.Labels = map[string]string{
		manifest.FluxKustomizeDomain + "/name":      "parent",
		manifest.FluxKustomizeDomain + "/namespace": "apps",
	}
	assert.Equal(t, loader.PreparedLocalReads(declaration, request), captured)
	changed := declaration.Clone()
	changed.Labels["team"] = "apps"
	assert.Equal(t, loader.PreparedLocalReads(changed, request), nil)

	st.SetArtifact(sourceID, &store.SourceArtifact{Content: "replacement", FS: source.FS})
	assert.Equal(t, requester.Valid(), false)
	assert.Equal(t, loader.PreparedLocalReads(declaration, request), nil)
	assert.Equal(t, loader.PreparedLocalReads(spec, source), captured)
}

type localWalkCase struct {
	name             string
	differentKey     bool
	differentSpec    bool
	cancelWaiter     bool
	cancelOwner      bool
	mutable          bool
	invalidateOwner  bool
	invalidateWaiter bool
}

func TestReadFootprint_ConcurrentLocalWalks(t *testing.T) {
	t.Parallel()
	for _, tc := range []localWalkCase{
		{name: "matching immutable captures"},
		{name: "matching mutable wrappers", mutable: true},
		{name: "distinct keys", differentKey: true},
		{name: "unequal declarations", differentSpec: true},
		{name: "canceled waiter", cancelWaiter: true},
		{name: "canceled owner", cancelOwner: true},
		{name: "invalidated owner", invalidateOwner: true},
		{name: "invalidated waiter", invalidateWaiter: true, differentSpec: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				testConcurrentLocalWalk(t, tc)
			})
		})
	}
}

func testConcurrentLocalWalk(t *testing.T, tc localWalkCase) {
	t.Helper()
	st := store.New()
	l := New(st)
	defer l.Close()
	input := &store.SourceArtifact{Content: "input", FS: fstest.MapFS{}}
	firstInput, secondInput := input, input
	source := manifest.BootstrapSourceID
	invalidate := tc.invalidateOwner || tc.invalidateWaiter
	switch {
	case tc.mutable:
		input.Content = ""
		firstInput, secondInput = input.WithReads(nil), input.WithReads(nil)
	case invalidate:
		st.SetArtifact(source, input)
		reads := new(store.ReadSet)
		reads.Init(st, manifest.NamedResource{}, nil)
		defer reads.Retire()
		reads.GetArtifact(source, store.ArtifactContent)
		if tc.invalidateOwner {
			firstInput = input.WithReads(reads)
		} else {
			secondInput = input.WithReads(reads)
		}
	}
	owner := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "first"}
	waiter := owner.Clone()
	if tc.differentKey {
		waiter.Name = "other"
	}
	if tc.differentSpec || tc.differentKey {
		waiter.Path = "second"
	}
	ownerCtx, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	waiterCtx, cancelWaiter := context.WithCancel(t.Context())
	defer cancelWaiter()
	walks := make(chan string, 2)
	release := make(chan struct{})
	capture := func(
		_ context.Context, input *store.SourceArtifact, spec *manifest.Kustomization, path string,
	) *kustomizeinput.LocalInputs {
		walks <- path
		<-release
		return &kustomizeinput.LocalInputs{
			Source: input, Spec: spec, Files: []string{path}, Usable: true, Complete: true,
		}
	}
	read := func(
		ctx context.Context, obj *manifest.Kustomization, artifact *store.SourceArtifact,
	) selection.SourceReadPaths {
		return l.footprints().readFootprint(ctx, &referenceFootprint{
			key: referenceFootprintKey{reader: obj.Named()}, spec: obj, input: artifact,
		}, capture)
	}
	first, second := make(chan selection.SourceReadPaths, 1), make(chan selection.SourceReadPaths, 1)
	go func() { first <- read(ownerCtx, owner, firstInput) }()
	assert.Equal(t, <-walks, owner.Path)
	go func() { second <- read(waiterCtx, waiter, secondInput) }()
	synctest.Wait()
	assert.Equal(t, len(walks), 1)
	assert.Equal(t, <-walks, waiter.Path)
	incomplete := selection.SourceReadPaths{Handled: true}
	switch {
	case tc.cancelWaiter:
		cancelWaiter()
	case tc.cancelOwner:
		cancelOwner()
	case invalidate:
		st.SetArtifact(source, &store.SourceArtifact{Content: "replacement", FS: fstest.MapFS{}})
		assert.Equal(t, firstInput.Available(), !tc.invalidateOwner)
		assert.Equal(t, secondInput.Available(), !tc.invalidateWaiter)
	}
	close(release)

	wantFirst := selection.SourceReadPaths{Files: []string{owner.Path}, Handled: true, Complete: true}
	if tc.cancelOwner || tc.invalidateOwner {
		wantFirst = incomplete
	}
	wantSecond := selection.SourceReadPaths{Files: []string{waiter.Path}, Handled: true, Complete: true}
	if tc.cancelWaiter || tc.invalidateWaiter {
		wantSecond = incomplete
	}
	assert.Diff(t, <-first, wantFirst)
	assert.Diff(t, <-second, wantSecond)
	assert.Equal(t, len(walks), 0)

	if tc.invalidateWaiter {
		assert.Diff(t, read(t.Context(), waiter, input), selection.SourceReadPaths{
			Files: []string{waiter.Path}, Handled: true, Complete: true,
		})
		assert.Equal(t, len(walks), 1)
		return
	}

	winner := waiter
	if tc.cancelWaiter {
		winner, wantSecond = owner, wantFirst
	}
	assert.Diff(t, read(t.Context(), winner, input), wantSecond)
	if tc.mutable {
		assert.Equal(t, len(walks), 1)
		assert.Equal(t, <-walks, winner.Path)
	}
	assert.Equal(t, len(walks), 0)
}
