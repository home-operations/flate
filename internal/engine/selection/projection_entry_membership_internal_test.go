package selection

import (
	"encoding/json"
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

func TestProject_MixedBatchIdentities(t *testing.T) {
	t.Parallel()
	entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "clusters/test", manifest.NamedResource{})
	parent := &manifest.Kustomization{
		Name:            "report",
		Namespace:       "apps",
		TargetNamespace: "reporting",
		Labels:          map[string]string{"selected": "yes"},
	}
	implicitParent := &manifest.Kustomization{
		Name:            "unowned",
		Namespace:       "apps",
		TargetNamespace: "derived",
		Labels:          parent.Labels,
	}
	implicit := map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "implicit"},
	}
	kept := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":      "kept",
			"namespace": "apps",
			"labels":    map[string]any{"selected": "yes"},
		},
	}
	excluded := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "kept", "namespace": "other"},
	}
	emitted := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "emitted"},
	}
	keptID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "kept"}
	emitterID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "emitter", Name: "emitted"}
	excludedID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "other", Name: "kept"}
	includedWarning := manifest.Warning{
		Category: manifest.WarnOmittedValues,
		Resource: manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "sources", Name: "missing"},
		Related:  []manifest.NamedResource{keptID, emitterID},
	}
	excludedWarning := manifest.Warning{
		Category: manifest.WarnOmittedValues,
		Resource: manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "sources", Name: "excluded"},
		Related:  []manifest.NamedResource{excludedID},
	}
	implicitWarning := manifest.Warning{
		Category: manifest.WarnOmittedValues,
		Resource: manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "sources", Name: "implicit"},
		Related:  []manifest.NamedResource{{Kind: manifest.KindConfigMap, Namespace: "derived", Name: "implicit"}},
	}
	st := store.New()
	st.AddObject(entry)
	st.AddObject(parent)
	st.AddObject(implicitParent)
	runs := []Snapshot{{
		Store: st, Complete: true, HasResult: true,
		Warnings: []manifest.Warning{includedWarning, excludedWarning, implicitWarning},
		Manifests: []manifest.DocumentBatch{
			{Parent: entry, Documents: []map[string]any{kept, excluded}},
			{Parent: parent, Documents: []map[string]any{emitted}, Identities: []manifest.NamedResource{emitterID}},
			{Parent: implicitParent, Documents: []map[string]any{implicit}},
		},
		owners: batchOwners{entry.Named(): {
			0: {projection: documentScopedProjection},
			1: {projection: documentScopedProjection},
		}},
	}}
	before, err := json.Marshal(runs[0].Manifests)
	assert.NoError(t, err)
	results, errs := Project(
		runs,
		nil,
		Request{
			Roots:  []manifest.NamedResource{testutil.KustomizationID("apps", "")},
			Labels: map[string]string{"selected": "yes"},
		},
	)
	assert.NoError(t, errs.Selected)
	assert.NoError(t, errs.Remaining)
	assert.FatalIf(t, len(results[0].Manifests) != 3, "got %d batches, want 3", len(results[0].Manifests))
	assert.Diff(t, results[0].Manifests[0].Documents, []map[string]any{emitted})
	assert.Diff(t, results[0].Manifests[0].Identities, []manifest.NamedResource{emitterID})
	assert.Diff(t, results[0].Manifests[1].Documents, []map[string]any{implicit})
	assert.Equal(t, len(results[0].Manifests[1].Identities), 0)
	assert.Diff(t, results[0].Manifests[2].Documents, []map[string]any{kept})
	assert.Diff(t, results[0].Manifests[2].Identities, []manifest.NamedResource{keptID})
	assert.Diff(t, results[0].Warnings, []manifest.Warning{includedWarning, implicitWarning})
	after, err := json.Marshal(runs[0].Manifests)
	assert.NoError(t, err)
	assert.Diff(t, after, before)
}

func testProjectBatchWarningMembership(t *testing.T) {
	t.Helper()
	t.Parallel()
	root := &manifest.Kustomization{Name: "app", Namespace: "apps"}
	related := &manifest.ResourceSet{Name: "reader", Namespace: "apps"}
	warning := manifest.Warning{
		Category: manifest.WarnOmittedValues,
		Resource: manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "sources", Name: "missing"},
		Related:  []manifest.NamedResource{related.Named()},
	}
	st := store.New()
	st.AddObject(root)
	snapshot := Snapshot{Store: st, Complete: true, HasResult: true, Warnings: []manifest.Warning{warning}}
	runs := []Snapshot{snapshot, snapshot}
	runs[0].Manifests = []manifest.DocumentBatch{{
		Parent: root, Documents: []map[string]any{testutil.ObjectDocument(related)},
		Identities: []manifest.NamedResource{related.Named()},
	}}
	results, errs := Project(runs, nil, Request{Roots: []manifest.NamedResource{root.Named()}})
	assert.NoError(t, errs.Selected)
	assert.NoError(t, errs.Remaining)
	assert.Equal(t, len(results[0].Manifests), 1)
	assert.Equal(t, len(results[1].Manifests), 0)
	assert.Diff(t, results[0].Warnings, []manifest.Warning{warning})
	assert.Equal(t, len(results[1].Warnings), 0)
}
