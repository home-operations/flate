package store

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func testRefreshIncomingProductions(t *testing.T) {
	t.Helper()
	t.Parallel()
	st := New()
	source := projectionSource(t, st, "selected")
	publisher := projectionOwner(st, "publisher", source)
	contributor := projectionOwner(st, "contributor", source)
	child := emissionChild("input", "incoming")
	raw := child.Obj.Named()
	raw.Namespace = ""
	proof := manifest.Production{
		Owner: contributor.Named(), Source: source, Authored: raw, File: "input.yaml", Path: "/selected/input.yaml",
	}
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		raw: {Productions: []manifest.Production{proof}},
	}}
	child.Productions = []manifest.Production{{Owner: publisher.Named(), Source: source}}

	var previous ReadSet
	previous.Init(st, publisher.Named(), nil)
	previous.TrackEmission()
	t.Cleanup(previous.Retire)
	previous.GetObject(publisher.Named())
	assert.Equal(t, len(previous.IncomingProductions(child, nil)), 1)
	assert.Equal(t, previous.Valid(), true)
	st.SetDiscoveryIndex(index)
	st.SetPreflight(publisher.Named(), PreflightFailure{Message: "temporary"})
	st.SetPreflight(publisher.Named(), PreflightFailure{})
	assert.Equal(t, len(st.IncomingProductions(child, nil)), 2)
	assertEmissionRefresh(t, &previous, false)
}

func testRefreshSourceAdmission(t *testing.T) {
	t.Helper()
	t.Parallel()
	st := New()
	owner := &manifest.Kustomization{Name: "publisher", Namespace: "apps", Path: "publisher"}
	target := emissionChild("input", "initial").Obj.Named()
	source := manifest.BootstrapSourceID
	st.AddObject(owner)
	st.SetArtifact(source, &SourceArtifact{Key: "bootstrap", Content: "head"})
	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		target: {Productions: []manifest.Production{{Owner: owner.Named()}}},
	}})

	var previous ReadSet
	previous.Init(st, ownerID("reader"), nil)
	previous.TrackEmission()
	t.Cleanup(previous.Retire)
	assert.Equal(t, previous.SourceAdmission(target, source), true)
	assert.Equal(t, len(previous.EmissionChildren(owner.Named())), 0)
	_, _, output := st.GetEmission(owner.Named())
	defer output.Finish()
	output.Complete = true
	st.RecordEmitted(owner.Named(), &output, nil)
	assert.Equal(t, st.SourceAdmission(target, source), false)
	assertEmissionRefresh(t, &previous, false)
}

func testRefreshProductionCandidates(t *testing.T) {
	t.Helper()
	t.Parallel()
	st := New()
	owner := ownerID("publisher")
	child := &manifest.Kustomization{Name: "child", Namespace: owner.Namespace}
	st.AddObject(child)
	var previous ReadSet
	previous.Init(st, ownerID("reader"), nil)
	previous.TrackEmission()
	t.Cleanup(previous.Retire)
	group, kind := manifest.FluxKustomizeDomain, manifest.KindKustomization
	assert.Equal(t, len(previous.MaterializerObjects(group, kind)), 1)
	assert.Equal(t, len(previous.ListProductionCandidates(group, kind, nil, nil)), 0)
	assert.Equal(t, previous.Valid(), true)

	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		child.Named(): {Productions: []manifest.Production{{Owner: owner}}},
	}})
	// An unrelated bucket change expires the stamp without altering its observed contents.
	sibling := &manifest.Kustomization{Name: "sibling", Namespace: owner.Namespace}
	st.AddObject(sibling)
	st.DeleteObject(sibling.Named())
	candidates := st.ListProductionCandidates(group, kind, nil, nil)
	assert.Equal(t, len(candidates), 1)
	assert.Equal(t, candidates[0].Named(), child.Named())
	assertEmissionRefresh(t, &previous, false)
}

func testRefreshEmissionOutputReads(t *testing.T) {
	t.Helper()
	t.Parallel()
	st := New()
	owner := ownerID("publisher")
	st.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
	child := emissionChild("child", "output")
	source := manifest.BootstrapSourceID
	st.SetArtifact(source, &SourceArtifact{Content: "before"})
	var outputReads ReadSet
	outputReads.Init(st, owner, nil)
	t.Cleanup(outputReads.Retire)
	outputReads.GetArtifact(source, ArtifactContent)
	_, _, output := outputReads.GetEmission(owner)
	defer output.Finish()
	output.Children, output.Complete = []Child{child}, true
	outputReads.Bind(&output)
	st.RecordEmitted(owner, &output, nil)

	var previous ReadSet
	previous.Init(st, ownerID("reader"), nil)
	previous.TrackEmission()
	t.Cleanup(previous.Retire)
	assert.Equal(t, previous.EmissionChildren(owner)[0].Obj, child.Obj)
	assert.Equal(t, previous.Valid(), true)
	inventory := st.shardFor(owner).slots[owner].current.Load()
	st.SetArtifact(source, &SourceArtifact{Content: "after"})
	assert.Equal(t, st.shardFor(owner).slots[owner].current.Load() == inventory, true)
	assert.Equal(t, inventory.OutputReads.Valid(), false)
	assert.Equal(t, len(st.EmissionChildren(owner)), 0)
	assertEmissionRefresh(t, &previous, false)
}

func testRefreshIncomingPublication(t *testing.T, same bool) {
	t.Helper()
	st := New()
	owner := ownerID("publisher")
	st.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
	child := emissionChild("new", "incoming")
	target := child.Obj.Named()
	var previous ReadSet
	previous.Init(st, owner, nil)
	previous.TrackEmission()
	t.Cleanup(previous.Retire)
	assert.Equal(t, previous.GetDeclaration(target), nil)
	st.RecordEmitted(owner, &Emission{Children: []Child{child}}, nil)
	assert.Equal(t, st.GetDeclaration(target), child.Obj)
	assert.Equal(t, previous.Valid(), false)
	if !same {
		child = emissionChild("new", "changed")
	}
	current, matched := previous.RefreshEmission(func(id manifest.NamedResource) *Child {
		if id == target {
			return &child
		}
		return nil
	})
	t.Cleanup(current.Retire)
	assert.Equal(t, matched, same)
}

func assertEmissionRefresh(t *testing.T, previous *ReadSet, want bool) {
	t.Helper()
	assert.Equal(t, previous.Valid(), false)
	current, matched := previous.RefreshEmission(func(manifest.NamedResource) *Child { return nil })
	t.Cleanup(current.Retire)
	assert.Equal(t, matched, want)
}
