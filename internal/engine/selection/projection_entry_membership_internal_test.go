package selection

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func testProjectEntryBatchMembership(t *testing.T) {
	t.Helper()
	t.Parallel()
	reporting := &manifest.Kustomization{Name: "reporting", Namespace: "apps"}
	emitter := &manifest.ResourceSet{Name: "entry", Namespace: "apps"}
	inside := &manifest.HelmRelease{Name: "inside", Namespace: "apps"}
	outside := &manifest.HelmRelease{Name: "outside", Namespace: "apps"}
	insideDoc, outsideDoc := testutil.ObjectDocument(inside), testutil.ObjectDocument(outside)
	st := store.New()
	st.AddObject(reporting)
	st.AddObject(emitter)
	st.RecordEmitted(emitter.Named(), &store.Emission{
		Children: []store.Child{{Obj: inside}, {Obj: outside}}, Complete: true,
	}, nil)
	snapshot := Snapshot{
		Store: st, Complete: true,
		Index: &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			reporting.Named(): {File: "entry/reporting.yaml", Productions: []manifest.Production{
				{Source: manifest.BootstrapSourceID, File: "entry/reporting.yaml"},
			}},
		}},
		Entry: EntryIdentity{
			Producer: emitter.Named(), Descendant: "entry",
			Documents: map[manifest.NamedResource]struct{}{inside.Named(): {}, outside.Named(): {}},
		},
		EntryScopes: &EntryScopes{emitter.Named(): {
			Support: new(store.ReadSet), Children: map[manifest.NamedResource]bool{inside.Named(): true},
		}},
		Emissions: []EmissionFacts{{
			Emitter: emitter, Parent: reporting,
			Documents: []DocumentFact{
				{Document: insideDoc, Identity: inside.Named(), Child: inside.Named()},
				{Document: outsideDoc, Identity: outside.Named(), Child: outside.Named()},
			},
		}},
	}
	results, errs := Project([]Snapshot{snapshot, snapshot}, nil, Request{
		Roots: []manifest.NamedResource{testutil.KustomizationID("", "")},
	})
	assert.NoError(t, errs.Selected)
	assert.NoError(t, errs.Remaining)
	assert.Equal(t, len(results), 2)
	for _, result := range results {
		assert.FatalIf(t, len(result.Manifests) != 1, "got %d batches, want 1", len(result.Manifests))
		batch := result.Manifests[0]
		assert.Equal(t, batch.Parent, manifest.BaseManifest(reporting))
		assert.Diff(t, batch.Documents, []map[string]any{insideDoc})
		assert.Diff(t, batch.Identities, []manifest.NamedResource{inside.Named()})
	}
}
