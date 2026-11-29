package selection

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_RebuildsGenerationIndexAfterInterruptedRefresh(t *testing.T) {
	t.Parallel()
	st := store.New()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	st.AddObject(parent)
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{parent.Named()}})
	child := &manifest.ConfigMap{Name: "child", Namespace: "apps"}
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	request := PrepareRequest{
		Owner: parent.Named(), Generation: []store.Child{{Obj: child}}, Preparation: &preparation,
	}
	first, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	defer first.Retire()
	closure := &preparation.closure
	assert.Equal(t, closure.nextGeneration[child.Named()], 1)
	observation := closure.productionObservation
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := &orderingPublicationContext{Context: ctx, beforeCommit: func() {
		if closure.productionObservation != observation {
			cancel()
		}
	}}
	_, err = session.prepareTest(interrupted, request)
	assert.Equal(t, err, context.Canceled)
	assert.Equal(t, closure.nextGeneration == nil, true)
	retry, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	defer retry.Retire()
	assert.Equal(t, closure.nextGeneration[child.Named()], 1)
	assert.Equal[manifest.BaseManifest](t, closure.incoming(child.Named()).Obj, child)
}

//nolint:paralleltest,tparallel // Transition cases MUST share retained generation and evidence.
func TestAdmission_OneCapturePerGeneration(t *testing.T) {
	t.Parallel()
	st := store.New()
	root := t.TempDir()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
	)
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	st.AddObject(parent)
	changes := detectChanges(t, nil, nil)
	session := newSolverSession(t, st, changes, Request{Roots: []manifest.NamedResource{parent.Named()}, Changed: true})
	_, retry := publishDecision(t, session, new(Admission{
		Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
		Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
	}), 0)
	assert.Equal(t, retry, false)
	generation := make([]store.Child, 4)
	for i := range generation {
		generation[i].Obj = &manifest.ConfigMap{Name: fmt.Sprintf("sibling-%d", i), Namespace: "apps"}
	}
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var evidence *store.ReadSet
	var observation uint64
	for i := range generation {
		var reads store.ReadSet
		reads.Init(st, parent.Named(), nil)
		proposal, err := session.prepareTest(t.Context(), PrepareRequest{
			Changes:    changes,
			Generation: generation, Owner: parent.Named(), Reads: &reads, Preparation: &preparation,
		})
		assert.NoError(t, err)
		if i == 0 {
			evidence = proposal.reads
			observation = preparation.closure.productionObservation
		}
		assert.Equal(t, preparation.closure.productionObservation, observation)
		assert.Equal(t, proposal.reads, evidence)
		assert.Equal(t, proposal.reused, i != 0)
		inputs := slices.Collect(proposal.reads.Inputs())
		assert.Equal(t, len(inputs), 5)
		for _, child := range generation {
			assert.Equal(t, slices.Contains(inputs, child.Obj.Named()), true)
			assert.Equal(t, slices.Contains(proposal.Needed, child.Obj.Named()), true)
			assert.Equal(t, len(child.Productions), 0)
		}
		_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
		reads.Close()
	}
	for _, change := range []string{"new generation", "new declarations", "new input", "new source"} {
		t.Run(change, func(t *testing.T) {
			var guard store.ReadSet
			guard.Init(st, parent.Named(), nil)
			var retired []store.Child
			switch change {
			case "new generation":
				generation = slices.Clone(generation)
			case "new declarations":
				retired = generation
				generation = make([]store.Child, len(generation))
				for i := range generation {
					generation[i].Obj = &manifest.ConfigMap{Name: fmt.Sprintf("replacement-%d", i), Namespace: "apps"}
				}
			case "new input":
				guard.RequireData(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "late"})
			case "new source":
				st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
					Provider:  store.ProviderInput,
					LocalPath: root, FS: fstest.MapFS{}, Key: "replacement", Content: "replacement",
				})
			}
			proposal, err := session.prepareTest(t.Context(), PrepareRequest{
				Changes:    changes,
				Generation: generation, Owner: parent.Named(), Reads: &guard, Preparation: &preparation,
			})
			assert.NoError(t, err)
			for _, child := range retired {
				_, retained := preparation.closure.states[child.Obj.Named()]
				assert.Equal(t, retained, false)
			}
			assert.Equal(t, proposal.reused, false)
			assert.Equal(t, proposal.reads == evidence, false)
			observation++
			assert.Equal(t, preparation.closure.productionObservation, observation)
			for _, child := range generation {
				state := preparation.closure.states[child.Obj.Named()]
				assert.Equal(t, state.productionObservation, observation+1)
			}
			evidence = proposal.reads
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			guard.Retire()
		})
	}
	var stale store.ReadSet
	stale.Init(st, parent.Named(), nil)
	stale.GetObject(parent.Named())
	replacement := parent.Clone()
	replacement.Path = "changed"
	st.AddObject(replacement)
	proposal, err := session.prepareTest(t.Context(), PrepareRequest{
		Changes:    changes,
		Generation: generation, Owner: parent.Named(), Reads: &stale, Preparation: &preparation,
	})
	assert.NoError(t, err)
	assert.Equal(t, proposal.reused, false)
	_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, false)
	stale.Retire()
}
