package selection

import (
	"slices"
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type countedPrerequisiteReads struct {
	*store.ReadSet

	id                     manifest.NamedResource
	reads, productionReads int
}

func (r *countedPrerequisiteReads) GetObject(id manifest.NamedResource) manifest.BaseManifest {
	if id == r.id {
		r.reads++
	}
	return r.ReadSet.GetObject(id)
}

func (r *countedPrerequisiteReads) Productions(
	id manifest.NamedResource,
	index *manifest.DiscoveryIndex,
) []manifest.Production {
	if id == r.id {
		r.productionReads++
	}
	return r.ReadSet.Productions(id, index)
}

func TestAdmission_RecapturedProductionsFollowPrerequisites(t *testing.T) {
	t.Parallel()
	st := store.New()
	object := &manifest.ConfigMap{Name: "input", Namespace: "apps"}
	id := object.Named()
	st.AddObject(object)
	facts := &solverFacts{store: st}
	c := solverClosure(t, st, facts)
	c.context.Frozen, c.frozen = true, true
	var previous store.ReadSet
	previous.Init(st, id, nil)
	defer previous.Retire()
	c.objects, c.proposal.reads = &previous, &previous
	c.states[id] = admissionState{initialKnown: true}
	c.capturePrerequisites(id)
	c.prerequisitesComplete = true

	var current store.ReadSet
	current.Init(st, id, nil)
	defer current.Retire()
	counted := &countedPrerequisiteReads{ReadSet: &current, id: id}
	c.objects, c.proposal.reads = counted, &current
	assert.NoError(t, c.refreshPrerequisites(t.Context(), &previous, &PrepareRequest{}))
	assert.Equal(t, c.prerequisitesMatched, true)
	assert.Diff(t, c.currentProductions(id), c.states[id].observedProductions)
	assert.Equal(t, counted.productionReads, 0)

	st.AddObject(&manifest.ConfigMap{
		Name: object.Name, Namespace: object.Namespace, Data: map[string]any{"new": "value"},
	})
	assert.Equal(t, current.Valid(), false)
	var next store.ReadSet
	next.Init(st, id, nil)
	defer next.Retire()
	counted.ReadSet = &next
	c.objects, c.proposal.reads = counted, &next
	c.prerequisitesComplete = true
	assert.NoError(t, c.refreshPrerequisites(t.Context(), &current, &PrepareRequest{}))
	assert.Equal(t, c.prerequisitesMatched, false)
	c.currentProductions(id)
	assert.Equal(t, counted.productionReads, 1)
	assert.Equal(t, next.Valid(), true)
}

func TestAdmission_SourceObservationKeepsPreparedComparison(t *testing.T) {
	t.Parallel()
	stores := [2]*store.Store{store.New(), store.New()}
	releases := [2]*manifest.HelmRelease{}
	for side, st := range stores {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
		)
		releases[side] = &manifest.HelmRelease{
			Name:       "demo",
			Namespace:  "apps",
			Values:     map[string]any{"message": "before"},
			ValuesFrom: []helmv2.ValuesReference{{Kind: "Secret", Name: "extra-values"}},
		}
		st.AddObject(releases[side])
	}
	changes, err := change.Qualify(
		t.Context(),
		detectChanges(t, []string{"hr.yaml"}, []string{"hr.yaml"}),
		change.SourcePair{Stores: stores},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	changes, err = changes.WithDeclarations(t.Context(), &change.DeclarationInputs{Stores: stores})
	assert.NoError(t, err)
	st, original := stores[0], releases[0]
	observed := original.Clone()
	document, err := manifest.ObjectDocument(observed.Named(), observed)
	assert.NoError(t, err)
	var previous, current store.ReadSet
	previous.Init(st, original.Named(), nil)
	defer previous.Retire()
	previous.GetDeclaration(original.Named())
	previous.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
	current.Init(st, original.Named(), nil)
	defer current.Retire()
	current.GetDeclaration(original.Named())
	current.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
	facts := &solverFacts{
		store:   st,
		changes: changes,
		sources: map[manifest.NamedResource]SourceFacts{manifest.BootstrapSourceID: {Paired: true}},
		index: manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				original.Named(): {Declaration: observed, Builder: "kustomization.yaml", Inputs: []string{"hr.yaml"}},
			},
		},
	}
	facts.context.SideKnown, facts.context.Side = true, manifest.TreeBase
	previous.GetObject(original.Named())
	previous.Productions(original.Named(), &facts.index)
	previous.GetObject(manifest.BootstrapSourceID)
	previous.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent|store.ArtifactRevision)
	for ref := range manifest.References(observed, manifest.ReferenceRelations) {
		previous.GetObject(ref.NamedResource)
	}
	c := solverClosure(t, st, facts)
	c.context = facts.context
	counted := &countedPrerequisiteReads{ReadSet: &current, id: original.Named()}
	c.objects = counted
	c.proposal.reads = &current
	c.proposal.Request.Changes = changes
	c.changes = changes
	c.children = map[manifest.NamedResource]store.Child{
		original.Named(): {Obj: observed, Doc: document, SourceSupport: manifest.BootstrapSourceID},
	}
	c.states[original.Named()] = admissionState{initialKnown: true, affectedKnown: true}
	ref := manifest.Reference{NamedResource: original.Named()}
	assert.Equal(t, manifest.Equal(observed, original), true)
	assert.Equal(
		t,
		changes.OutputChanged(manifest.TreeBase, manifest.BootstrapSourceID, ref, original),
		change.Comparison{Known: true},
	)
	assert.Equal(t, changes.OutputChanged(manifest.TreeBase, manifest.BootstrapSourceID, ref, observed).Known, false)
	assert.Equal(t, current.MatchesContent(&previous, manifest.BootstrapSourceID), true)
	assert.Equal(t, current.MatchesContent(&previous, original.Named()), true)
	assert.Equal(t, c.outputChanged(original.Named(), &ref, observed).Known, false)
	state := c.states[original.Named()]
	assert.Equal(
		t,
		c.matchesPrerequisites(original.Named(), &state, &previous, &PrepareRequest{Changes: changes}),
		false,
	)
	assert.Equal(t, counted.reads, 1)
	c.states[original.Named()] = state
	assert.NoError(t, c.finishPreparation(t.Context(), nil))
	assert.Equal(t, counted.productionReads, 1)

	c.sideKnown, c.side = true, manifest.TreeBase
	c.states[original.Named()] = admissionState{
		initialKnown: true, affectedKnown: true, affected: true, directKnown: true, direct: true,
	}
	preparation := &Preparation{closure: c, evidence: &previous}
	defer func() { preparation.Retire() }()
	accepted, committed, err := c.session.admitTest(t.Context(), AdmissionOptions{
		Request: PrepareRequest{
			Changes:     changes,
			Preparation: &preparation,
			Missing:     &solverMissingPolicy{allowed: true},
		},
		Stage: Execution,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, slices.Contains(accepted.Dirty, original.Named()), false)
	assert.Equal(t, preparation.closure.children[original.Named()].Obj, nil)
}
