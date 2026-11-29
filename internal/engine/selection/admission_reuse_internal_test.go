package selection

import (
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmit_ReusesAcceptedEmission(t *testing.T) {
	t.Parallel()
	t.Run("source facts", func(t *testing.T) {
		t.Parallel()
		testAdmitRefreshChangedEvidence(t, true)
	})
	t.Run("required role", func(t *testing.T) {
		t.Parallel()
		testAdmitRefreshChangedEvidence(t, false)
	})
	t.Run("generation", testAdmitReuseAcceptedGeneration)
}

func testAdmitReuseAcceptedGeneration(t *testing.T) {
	t.Helper()
	t.Parallel()
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{},
	})
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	child := &manifest.ConfigMap{Name: "child", Namespace: "apps", Data: map[string]any{"key": "first"}}
	st.AddObject(parent)
	changes := detectChanges(t, nil, nil)
	session := newSolverSession(t, st, changes, Request{
		Changed: true, Roots: []manifest.NamedResource{parent.Named()},
	})
	_, retry := publishDecision(t, session, &Admission{
		Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
		Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
	}, 0)
	assert.Equal(t, retry, false)
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	defer reads.Close()
	var work manifest.WorkRecorder
	reads.SetWork(&work)
	options := AdmissionOptions{
		Stage: Execution, Authority: &reads, Request: PrepareRequest{
			Owner: parent.Named(), Preparation: &preparation, AwaitEmission: true, CompleteGeneration: true,
			Generation: []store.Child{{Obj: child}},
		},
	}
	_, accepted, err := session.admitTest(t.Context(), options)
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	completed := preparation.completed
	first := &store.Emission{Children: options.Request.Generation, Complete: true}
	st.RecordEmitted(parent.Named(), first, nil)
	assert.Equal(t, st.GetObject(child.Named()), manifest.BaseManifest(child))
	for i, generation := range [][]store.Child{options.Request.Generation, {{Obj: new(*child)}}} {
		options.Request.Generation = generation
		evidence := preparation.evidence
		if i != 0 {
			st.SetPreflight(child.Named(), store.PreflightFailure{Message: "temporary"})
			st.SetPreflight(child.Named(), store.PreflightFailure{})
			assert.Equal(t, evidence.Valid(), false)
		}
		_, accepted, err = session.admitTest(t.Context(), options)
		assert.NoError(t, err)
		assert.Equal(t, accepted, true)
		assert.Equal(t, preparation.completed == completed, true)
		if i != 0 {
			assert.Equal(t, preparation.evidence == evidence, false)
			assert.Equal(t, preparation.evidence.Valid(), true)
		}
		st.RecordEmitted(parent.Named(), &store.Emission{Children: generation, Complete: true}, nil)
	}
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, uint64(1))
	changed := new(*child)
	changed.Data = map[string]any{"key": "second"}
	for _, generation := range [][]store.Child{{{Obj: changed}}, nil} {
		options.Request.Generation = generation
		_, accepted, err = session.admitTest(t.Context(), options)
		assert.NoError(t, err)
		assert.Equal(t, accepted, true)
		assert.Equal(t, preparation.completed == completed, false)
		completed = preparation.completed
		st.RecordEmitted(parent.Named(), &store.Emission{Children: generation, Complete: true}, nil)
	}
	assert.Equal(t, st.GetObject(child.Named()), nil)
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, uint64(2))
}

func testAdmitRefreshChangedEvidence(t *testing.T, sourceChange bool) {
	t.Helper()
	st := store.New()
	source := manifest.BootstrapSourceID
	st.SetArtifact(source, &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{},
	})
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	child := &manifest.ConfigMap{Name: "child", Namespace: parent.Namespace}
	required := &manifest.ConfigMap{Name: "required", Namespace: parent.Namespace}
	st.AddObject(parent)
	st.AddObject(required)
	session := newSolverSession(t, st, detectChanges(t, nil, nil), Request{
		Changed: true, Roots: []manifest.NamedResource{parent.Named()},
	})
	_, retry := publishDecision(t, session, &Admission{
		Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
		Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
	}, 0)
	assert.Equal(t, retry, false)

	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	defer reads.Close()
	reads.RequireQualification(required.Named())
	generation := []store.Child{{Obj: child}}
	options := AdmissionOptions{
		Stage: Execution, Authority: &reads, Request: PrepareRequest{
			Owner: parent.Named(), Preparation: &preparation, AwaitEmission: true, CompleteGeneration: true,
			Generation: generation,
		},
	}
	_, accepted, err := session.admitTest(t.Context(), options)
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	st.RecordEmitted(parent.Named(), &store.Emission{Children: generation, Complete: true}, nil)
	_, accepted, err = session.admitTest(t.Context(), options)
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	completed, evidence := preparation.completed, preparation.evidence
	assert.Equal(t, evidence.Valid(), true)
	assert.Equal(t, session.Snapshot().Reconcile(required.Named()), true)
	assert.Equal(t, session.Snapshot().OrdinaryDemand(required.Named()), false)
	if sourceChange {
		assert.Equal(t, preparation.closure.sourceReads == evidence, true)
		assert.Equal(t, preparation.closure.sourceFacts[source].Pinned, false)
		facts := session.facts.(*solverFacts)
		facts.sources = map[manifest.NamedResource]SourceFacts{source: {Pinned: true}}
		st.SetPreflight(child.Named(), store.PreflightFailure{Message: "temporary"})
		st.SetPreflight(child.Named(), store.PreflightFailure{})
		assert.Equal(t, evidence.Valid(), false)
	} else {
		reads.RequireData(required.Named())
		assert.Equal(t, evidence.Valid(), true)
	}
	_, accepted, err = session.admitTest(t.Context(), options)
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	assert.Equal(t, preparation.completed == completed, false)
	assert.Equal(t, session.Snapshot().OrdinaryDemand(required.Named()), !sourceChange)
}
