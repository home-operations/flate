package store

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReadSet_AdmissionPreservesAbsentDemand(t *testing.T) {
	t.Parallel()
	st := New()
	source := manifest.BootstrapSourceID
	st.SetArtifact(source, &SourceArtifact{Provider: ProviderInput, Content: "source"})
	child := emissionChild("target", "content")
	child.SourceSupport = source
	id := child.Obj.Named()
	var proposal, observer ReadSet
	st.SetIncluded(id, true, DemandReadiness)
	proposal.Init(st, id, nil)
	observer.Init(st, ownerID("observer"), nil)
	t.Cleanup(proposal.Close)
	t.Cleanup(observer.Close)
	assert.Equal(t, proposal.GetDeclaration(id), nil)
	assert.Equal(t, proposal.ControllerDemand(id), true)
	assert.Equal(t, observer.GetDeclaration(id), nil)

	proposal.Admit(child, source, manifest.NamedResource{})
	assert.Equal(t, st.GetDeclaration(id), child.Obj)
	assert.Equal(t, proposal.input(id).object.consumed.Load(), true)
	assert.Equal(t, proposal.input(id).object.current(), true)
	assert.Equal(t, proposal.Valid(), true)
	assert.Equal(t, observer.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{observer.ID()})

	st.SetIncluded(id, true, 0)
	assert.Equal(t, proposal.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{proposal.ID()})
	assert.Equal(t, st.GetDeclaration(id), child.Obj)
}

func TestReadSet_AdmissionTarget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                  string
		seed, retire, producer, parked, valid bool
	}{
		{name: "missing", valid: true},
		{name: "retired", seed: true, retire: true, valid: true},
		{name: "retired producer", seed: true, retire: true, producer: true, valid: true},
		{name: "consumed content", seed: true},
		{name: "parked declaration", parked: true, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := New()
			st.SetArtifact(manifest.BootstrapSourceID, &SourceArtifact{Provider: ProviderInput, Content: "source"})
			previous, next := emissionChild("input", "previous"), emissionChild("input", "next")
			id := next.Obj.Named()
			if tc.seed {
				st.AddObject(previous.Obj, previous.Doc)
			}
			if tc.producer {
				st.RecordEmitted(id, &Emission{Complete: true}, nil)
			}
			if tc.retire {
				assert.Equal(t, st.DeleteObject(id), true)
			}
			if tc.parked {
				st.SetDiscoveryIndex(
					&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
						id: {
							BuilderOwner: ownerID("builder"),
							File:         "kustomization.yaml",
							Builder:      "kustomization.yaml",
						},
					}},
				)
				var initial ReadSet
				initial.Init(st, ownerID("initial"), nil)
				initial.Admit(previous, manifest.BootstrapSourceID, manifest.NamedResource{})
				initial.Retire()
				assert.Equal(t, st.GetObject(id), previous.Obj)
			}
			var proposal, observer ReadSet
			proposal.Init(st, ownerID("proposal"), nil)
			observer.Init(st, ownerID("observer"), nil)
			t.Cleanup(proposal.Close)
			t.Cleanup(observer.Close)
			captured := proposal.GetDeclaration(id)
			assert.Equal(t, observer.GetDeclaration(id), captured)
			assert.Equal(t, captured == nil, tc.valid)
			next.SourceSupport = manifest.BootstrapSourceID
			proposal.Admit(next, manifest.BootstrapSourceID, manifest.NamedResource{})
			assert.Equal(t, proposal.Valid(), tc.valid)
			assert.Equal(t, observer.Valid(), false)
			assert.Equal(t, st.GetObject(id), next.Obj)
			if !tc.parked {
				assert.Equal(t, st.GetDeclaration(id), next.Obj)
			}
		})
	}
}
