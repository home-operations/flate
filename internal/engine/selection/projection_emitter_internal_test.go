package selection

import (
	"fmt"
	"hash/maphash"
	"testing"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestProject_ChangedEntryDeclarations(t *testing.T) {
	t.Parallel()
	entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
	reader := &manifest.Kustomization{Name: "reader", Namespace: "apps"}
	publisher := &manifest.Kustomization{Name: "publisher", Namespace: "apps"}
	payload := &manifest.ConfigMap{Name: "output", Namespace: "apps"}
	fact := func(obj manifest.BaseManifest) DocumentFact {
		return DocumentFact{Document: testutil.ObjectDocument(obj), Identity: obj.Named()}
	}
	declarations := []DocumentFact{fact(reader), fact(publisher)}
	output := fact(payload)
	for _, tc := range []struct {
		name        string
		materialize bool
		edit        bool
	}{
		{name: "only reader payload"},
		{name: "ordering requires entry", materialize: true},
		{name: "entry and reader payload", materialize: true, edit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.AddObject(entry)
			st.AddObject(reader)
			st.AddObject(publisher)
			admission := &Admission{
				Ordinary: []manifest.NamedResource{entry.Named(), publisher.Named()},
				Selected: []manifest.NamedResource{reader.Named()},
				Dirty:    []manifest.NamedResource{reader.Named()},
			}
			if tc.materialize {
				admission.materializers = []manifest.NamedResource{entry.Named()}
			}
			want := []map[string]any{output.Document}
			if tc.edit {
				admission.Dirty = append(admission.Dirty, entry.Named())
				want = append(want, declarations[0].Document, declarations[1].Document)
			}
			decision, _ := (&Decision{seed: maphash.MakeSeed(), changedOnly: true}).include(admission, true)
			run := Snapshot{Store: st, Complete: true, Decision: decision, Emissions: []EmissionFacts{
				{Emitter: entry, Parent: entry, Documents: declarations},
				{Emitter: reader, Parent: reader, Documents: []DocumentFact{output}},
			}}
			run.CollectEmissions(nil)
			assert.FatalIf(t, len(run.Manifests) != 2, "expected entry and reader batches, got %d", len(run.Manifests))
			assert.Diff(t, run.Manifests[0].Documents, []map[string]any{
				declarations[0].Document, declarations[1].Document,
			})
			assert.Diff(t, run.Manifests[1].Documents, []map[string]any{output.Document})
			results, errs := Project([]Snapshot{run}, nil, Request{
				Roots: []manifest.NamedResource{testutil.KustomizationID("", "")},
			})
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			var got []map[string]any
			for _, batch := range results[0].Manifests {
				got = append(got, batch.Documents...)
			}
			assert.Diff(t, got, want)
		})
	}
}

func TestProject_ScopedEmitterOutput(t *testing.T) {
	t.Parallel()
	for _, selected := range []bool{false, true} {
		t.Run(fmt.Sprintf("emitter selected %t", selected), func(t *testing.T) {
			t.Parallel()
			parent := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
			applier := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
			emitter := &manifest.ResourceSet{Name: "emitter", Namespace: "apps"}
			child := &manifest.ConfigMap{Name: "required", Namespace: "apps"}
			raw := &manifest.ConfigMap{Name: "raw", Namespace: "apps"}
			st := store.New()
			for _, object := range []manifest.BaseManifest{parent, applier, emitter, child} {
				st.AddObject(object)
			}
			index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				child.Named(): {Parent: emitter.Named()},
			}}
			admission := &Admission{Needed: []manifest.NamedResource{child.Named()}}
			admission.Selected = append(admission.Selected, parent.Named())
			if selected {
				admission.Selected = append(admission.Selected, emitter.Named())
			}
			decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
			document := testutil.ObjectDocument(child)
			snapshot := Snapshot{
				Store: st, Index: index, Decision: decision, Complete: true,
				Entry: EntryIdentity{Producer: applier.Named(), Key: parent.Named()},
				Emissions: []EmissionFacts{
					{
						Emitter:   emitter,
						Parent:    parent,
						Documents: []DocumentFact{{Document: document, Identity: child.Named()}},
					},
					{
						Emitter: parent, Parent: parent,
						Documents: []DocumentFact{{Document: testutil.ObjectDocument(raw), Identity: raw.Named()}},
					},
				},
			}
			results, failures := Project([]Snapshot{snapshot}, nil, Request{Roots: []manifest.NamedResource{{
				Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps",
			}}})
			assert.NoError(t, failures.Selected)
			assert.NoError(t, failures.Remaining)
			assert.Equal(t, len(results), 1)
			if selected {
				assert.Equal(t, len(results[0].Manifests), 1)
				assert.Diff(t, results[0].Manifests[0].Documents, []map[string]any{document})
			} else {
				assert.Equal(t, len(results[0].Manifests), 0)
			}
			assert.Equal(t, decision.Reconcile(child.Named()), true)
		})
	}
}
