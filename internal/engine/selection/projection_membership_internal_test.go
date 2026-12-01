package selection

import (
	"encoding/json"
	"hash/maphash"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type peerDocumentScopeCase struct {
	name       string
	wantPeer   bool
	incomplete bool
}

func TestProject_PeerDocumentScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []peerDocumentScopeCase{
		{name: "different parent without a roster row", wantPeer: true},
		{name: "selected emitter under an unselected parent", wantPeer: true},
		{name: "selected entry emitter under an unselected parent", wantPeer: true},
		{name: "named root"},
		{name: "other namespace"},
		{name: "other namespace under unselected parent"},
		{name: "other label"},
		{name: "outside entry"},
		{name: "absent"},
		{name: "incomplete", incomplete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testProjectPeerDocumentScope(t, &tc)
		})
	}

	t.Run("reporting parent selected through its peer", func(t *testing.T) {
		t.Parallel()
		parent := &manifest.HelmRelease{Name: "parent", Namespace: "apps"}
		emitter := &manifest.ResourceSet{Name: "emitter", Namespace: "apps"}
		request := Request{Roots: []manifest.NamedResource{testutil.HelmReleaseID("apps", "")}}
		var runs [2]Snapshot
		var children [2]manifest.NamedResource
		needed := []manifest.NamedResource{emitter.Named(), parent.Named()}
		selected := [2][]manifest.NamedResource{nil, {parent.Named()}}
		for i, name := range [2]string{"local", "peer"} {
			child := &manifest.ConfigMap{Name: name, Namespace: "apps"}
			doc := testutil.ObjectDocument(child)
			children[i] = child.Named()
			st := store.New()
			st.AddObject(parent)
			st.AddObject(emitter)
			st.RecordEmitted(emitter.Named(), &store.Emission{
				Children: []store.Child{{Obj: child, Doc: doc}}, Complete: true,
			}, nil)
			admission := &Admission{Needed: needed, Selected: selected[i]}
			decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
			runs[i] = Snapshot{
				Store: st, Decision: decision, Complete: true,
				Emissions: []EmissionFacts{{
					Emitter: emitter, Parent: parent, ParentAttributed: true,
					Documents: []DocumentFact{{Document: doc, Identity: child.Named(), Child: child.Named()}},
				}},
			}
		}
		assert.Equal(t, runs[0].Decision.Output(parent.Named()), false)
		assert.Equal(t, runs[1].Decision.Output(parent.Named()), true)
		results, errs := Project(runs[:], nil, request)
		assert.NoError(t, errs.Selected)
		assert.NoError(t, errs.Remaining)
		assert.FatalIf(t, len(results) != len(runs), "got %d results, want %d", len(results), len(runs))
		for i, result := range results {
			assert.FatalIf(t, len(result.Manifests) != 1, "side %d has %d batches, want 1", i, len(result.Manifests))
			assert.Equal(t, result.Manifests[0].Parent.Named(), parent.Named())
			assert.Diff(t, result.Manifests[0].Identities, []manifest.NamedResource{children[i]})
			assert.Equal(t, result.DocumentMetadata[0][0].Producer.ID, emitter.Named())
		}
	})

	t.Run("paired parent admits a selected emitter's extra-namespace document", func(t *testing.T) {
		t.Parallel()
		parent := &manifest.HelmRelease{Name: "parent", Namespace: "apps"}
		emitter := &manifest.ResourceSet{Name: "emitter", Namespace: "apps"}
		needed := []manifest.NamedResource{parent.Named(), emitter.Named()}
		var runs [2]Snapshot
		for i, namespace := range [2]string{"extra", "apps"} {
			child := &manifest.ConfigMap{Name: "child", Namespace: namespace}
			doc := testutil.ObjectDocument(child)
			st := store.New()
			st.AddObject(parent)
			st.AddObject(emitter)
			st.RecordEmitted(emitter.Named(), &store.Emission{
				Children: []store.Child{{Obj: child, Doc: doc}}, Complete: true,
			}, nil)
			admission := &Admission{Needed: needed, Selected: []manifest.NamedResource{emitter.Named()}}
			if i == 1 {
				admission.Selected = append(admission.Selected, parent.Named())
			}
			decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
			runs[i] = Snapshot{
				Store: st, Decision: decision, Complete: true,
				Emissions: []EmissionFacts{{
					Emitter: emitter, Parent: parent, ParentAttributed: true,
					Documents: []DocumentFact{{Document: doc, Identity: child.Named(), Child: child.Named()}},
				}},
			}
		}
		request := Request{Roots: []manifest.NamedResource{testutil.HelmReleaseID("apps", "")}}
		results, errs := Project(runs[:], nil, request)
		assert.NoError(t, errs.Selected)
		assert.NoError(t, errs.Remaining)
		for i := range runs {
			assert.FatalIf(t, len(results[i].Manifests) != 1, "side %d lost the reporting batch", i)
			assert.Diff(t, results[i].Manifests[0].Identities, []manifest.NamedResource{
				runs[i].Emissions[0].Documents[0].Identity,
			})
		}
	})

	t.Run("peer_reporting_label_controls_paired_identity", testProjectPeerReportingLabel)

	t.Run("peer absence excludes output outside the local scope", testProjectPeerAbsence)

	t.Run("scoped document label rejection with a matching peer", func(t *testing.T) {
		t.Parallel()
		id := (&manifest.ConfigMap{Name: "moved", Namespace: "apps"}).Named()
		side := selectionSide{
			run:        Snapshot{Store: store.New(), Decision: &Decision{}},
			namespaces: map[string]struct{}{"apps": {}},
		}
		peer := selectionCollection{local: map[manifest.NamedResource]struct{}{id: {}}}
		collection := selectionCollection{
			side:       &side,
			other:      &side,
			intent:     Request{Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "")}},
			labels:     map[string]string{"slot": "local"},
			peer:       &peer,
			indexed:    true,
			structural: true,
		}
		batch := batchSelection{collection: &collection, namespaced: true}
		owner := documentOwner{projection: documentScopedProjection}
		doc := map[string]any{"metadata": map[string]any{"labels": map[string]any{"slot": "peer"}}}
		assert.Equal(t, side.run.Decision.Output(id), false)
		assert.Equal(t, batch.includesDocument(doc, id, &owner), false)
		doc = map[string]any{"metadata": map[string]any{"labels": map[string]any{"slot": "local"}}}
		assert.Equal(t, batch.includesDocument(doc, id, &owner), true)
		owner.peerOnly = true
		assert.Equal(t, batch.includesDocument(doc, id, &owner), true)
		batch.local = true
		assert.Equal(t, batch.includesDocument(doc, id, &owner), false)
	})

	t.Run("mixed roots and document scopes across batches", func(t *testing.T) {
		t.Parallel()
		st := store.New()
		parent := &manifest.Kustomization{Name: "report", Namespace: "apps"}
		entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
		regular := &manifest.ResourceSet{Name: "regular", Namespace: "apps"}
		release := &manifest.HelmRelease{Name: "release", Namespace: "apps"}
		for _, object := range []manifest.BaseManifest{parent, entry, regular, release} {
			st.AddObject(object)
		}
		first := &manifest.ConfigMap{Name: "entry-output", Namespace: "other"}
		second := &manifest.ConfigMap{Name: "regular-output", Namespace: "other"}
		scoped := &manifest.ConfigMap{Name: "entry-in-scope", Namespace: "apps"}
		chart := &manifest.ConfigMap{Name: "chart-output", Namespace: "other"}
		snapshot := Snapshot{
			Store: st, Complete: true,
			Emissions: []EmissionFacts{
				{Emitter: entry, Parent: parent, Documents: []DocumentFact{
					{Document: testutil.ObjectDocument(first), Identity: first.Named()},
					{Document: testutil.ObjectDocument(scoped), Identity: scoped.Named()},
				}},
				{Emitter: regular, Parent: parent, Documents: []DocumentFact{
					{Document: testutil.ObjectDocument(second), Identity: second.Named()},
				}},
				{Emitter: release, Parent: release, Documents: []DocumentFact{
					{Document: testutil.ObjectDocument(chart), Identity: chart.Named()},
				}},
			},
		}
		request := Request{Roots: []manifest.NamedResource{
			testutil.HelmReleaseID("apps", ""), testutil.KustomizationID("apps", ""),
		}}
		results, errs := Project([]Snapshot{snapshot}, nil, request)
		assert.NoError(t, errs.Selected)
		assert.FatalIf(t, len(results[0].Manifests) != 2, "want both reporting batches")
		for i, batch := range results[0].Manifests {
			if batch.Parent.Named() == release.Named() {
				assert.Diff(t, batch.Identities, []manifest.NamedResource{chart.Named()})
				continue
			}
			assert.Equal(t, batch.Parent.Named(), parent.Named())
			assert.Diff(t, batch.Identities, []manifest.NamedResource{scoped.Named(), second.Named()})
			assert.Equal(t, results[0].DocumentMetadata[i][1].Producer.ID, regular.Named())
		}
	})
	t.Run("restricted declaration distinguishes opposite presence", testProjectRestrictedDeclarationPeer)

	t.Run("peer index includes locally selected documents", testProjectPeerIndexOutput)

	t.Run("ordinary ownership stays sparse", func(t *testing.T) {
		t.Parallel()
		emitter := &manifest.HelmRelease{Name: "local", Namespace: "apps"}
		child := &manifest.ConfigMap{Name: "child", Namespace: "apps"}
		snapshot := Snapshot{Store: store.New(), Complete: true, Emissions: []EmissionFacts{{
			Emitter: emitter, Parent: emitter, Documents: []DocumentFact{{
				Document: testutil.ObjectDocument(child), Identity: child.Named(),
			}},
		}}}
		snapshot.CollectEmissions(nil)
		assert.Equal(t, len(snapshot.Manifests), 1)
		assert.Equal(t, snapshot.owners == nil, true)
	})

	t.Run("plain input leaves document identities implicit", func(t *testing.T) {
		t.Parallel()
		emitter := &manifest.HelmRelease{Name: "local", Namespace: "apps"}
		child := &manifest.ConfigMap{Name: "child", Namespace: "apps"}
		doc := testutil.ObjectDocument(child)
		st := store.New()
		st.AddObject(emitter)
		snapshot := Snapshot{Store: st, Complete: true, Manifests: []manifest.DocumentBatch{{
			Parent: emitter, Documents: []map[string]any{doc},
		}}}
		request := Request{Roots: []manifest.NamedResource{testutil.HelmReleaseID("apps", "")}}
		results, errs := Project([]Snapshot{snapshot}, nil, request)
		assert.NoError(t, errs.Selected)
		assert.NoError(t, errs.Remaining)
		assert.FatalIf(t, len(results[0].Manifests) != 1, "want one unfiltered reporting batch")
		assert.Diff(t, results[0].Manifests[0].Documents, []map[string]any{doc})
		assert.Equal(t, results[0].Manifests[0].Identities == nil, true)
	})

	t.Run("completed documents defer projection", func(t *testing.T) {
		t.Parallel()
		emitter := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
		child := &manifest.ConfigMap{Name: "child", Namespace: "apps"}
		snapshot := Snapshot{Store: store.New(), Complete: true, Emissions: []EmissionFacts{{
			Emitter: emitter, Parent: emitter, Documents: []DocumentFact{{
				Document: testutil.ObjectDocument(child), Identity: child.Named(),
			}},
		}}}
		snapshot.CollectEmissions(nil)
		assert.Equal(t, len(snapshot.Manifests), 1)
		assert.Equal(t, snapshot.owners == nil, true)
	})

	t.Run("independent document uses initial root evidence", testProjectIndependentDocumentRoot)

	t.Run("mapped slot requires an accepted peer", testProjectMappedPeerSlot)
}

func testProjectRestrictedDeclarationPeer(t *testing.T) {
	t.Parallel()
	emitter := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	doc := testutil.ObjectDocument(child)
	decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(
		&Admission{Selected: []manifest.NamedResource{emitter.Named()}}, true,
	)
	req := Request{Roots: []manifest.NamedResource{testutil.KustomizationID("", "")}}
	st := store.New()
	st.AddObject(emitter)
	local := Snapshot{
		Store: st, Complete: true, Decision: decision,
		Index: &manifest.DiscoveryIndex{ProducerKeys: map[manifest.NamedResource]manifest.NamedResource{
			emitter.Named(): testutil.KustomizationID("apps", "comparison-slot"),
		}},
		Emissions: []EmissionFacts{{
			Emitter: emitter, Parent: emitter,
			Documents: []DocumentFact{{Document: doc, Identity: child.Named()}},
		}},
	}
	for _, tc := range []struct {
		name string
		peer *Snapshot
		want int
	}{
		{name: "no counterpart", want: 1},
		{name: "absent counterpart", peer: &Snapshot{Store: store.New(), Complete: true, Absent: true}, want: 1},
		{name: "present without declaration", peer: &Snapshot{
			Store: store.New(), Complete: true,
			Index:    &manifest.DiscoveryIndex{},
			Decision: &Decision{seed: maphash.MakeSeed()},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runs := []Snapshot{local}
			if tc.peer != nil {
				runs = append(runs, *tc.peer)
			}
			results, errs := Project(runs, nil, req)
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			assert.FatalIf(t, len(results[0].Manifests) != tc.want,
				"restricted declaration produced %d batches, want %d", len(results[0].Manifests), tc.want)
		})
	}
}

func testProjectPeerIndexOutput(t *testing.T) {
	t.Parallel()
	moved := &manifest.RawObject{APIVersion: "v1", Kind: manifest.KindConfigMap, Name: "moved", Namespace: "apps"}
	doc := DocumentFact{Document: map[string]any{
		"apiVersion": "v1",
		"kind":       manifest.KindConfigMap,
		"metadata": map[string]any{
			"name":      moved.Name,
			"namespace": moved.Namespace,
			"labels":    map[string]any{"slot": "keep"},
		},
	}, Identity: moved.Named()}
	left := &manifest.HelmRelease{Name: "left", Namespace: "apps", Labels: map[string]string{"slot": "keep"}}
	request := Request{
		Roots:  []manifest.NamedResource{testutil.HelmReleaseID("apps", ""), testutil.KustomizationID("apps", "")},
		Labels: map[string]string{"slot": "keep"},
	}
	for _, tc := range []struct {
		name  string
		right manifest.BaseManifest
	}{
		{name: "scoped document labels", right: manifest.NewEntryKustomization(
			manifest.BootstrapSourceID, "entry", manifest.NamedResource{},
		)},
		{name: "unscoped producer output", right: &manifest.HelmRelease{
			Name: "right", Namespace: "apps", Labels: map[string]string{"slot": "keep"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var runs [2]Snapshot
			for i, emitter := range []manifest.BaseManifest{left, tc.right} {
				st := store.New()
				st.AddObject(emitter)
				admission := &Admission{Needed: []manifest.NamedResource{emitter.Named()}}
				if i == 1 {
					admission.Selected = admission.Needed
				}
				decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
				runs[i] = Snapshot{Store: st, Complete: true, Decision: decision, Emissions: []EmissionFacts{{
					Emitter: emitter, Parent: emitter, Documents: []DocumentFact{doc},
				}}}
			}
			results, errs := Project(runs[:], nil, request)
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			assert.FatalIf(t, len(results[0].Manifests) != 1, "opposite tree lost the moved document")
			assert.Diff(t, results[0].Manifests[0].Identities, []manifest.NamedResource{doc.Identity})
		})
	}
}

func testProjectPeerAbsence(t *testing.T) {
	t.Parallel()
	doc := map[string]any{"metadata": map[string]any{"labels": map[string]any{"slot": "keep"}}}
	for _, tc := range []struct {
		name   string
		absent bool
		local  bool
		want   bool
	}{
		{name: "present", want: true},
		{name: "absent", absent: true},
		{name: "local index", local: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			collection := selectionCollection{
				side: &selectionSide{namespaces: map[string]struct{}{"local": {}}},
				other: &selectionSide{
					run:        Snapshot{Absent: tc.absent},
					namespaces: map[string]struct{}{"peer": {}},
				},
				labels: map[string]string{"slot": "keep"},
			}
			batch := batchSelection{collection: &collection, local: tc.local}
			assert.Equal(t, batch.selectOutput(doc, "peer"), tc.want)
		})
	}
}

func testProjectPeerReportingLabel(t *testing.T) {
	t.Parallel()
	request := Request{
		Roots:  []manifest.NamedResource{testutil.HelmReleaseID("apps", "")},
		Labels: map[string]string{"slot": "keep"},
	}
	moved := &manifest.ConfigMap{Name: "moved", Namespace: "apps"}
	doc := DocumentFact{Document: testutil.ObjectDocument(moved), Identity: moved.Named()}
	for _, tc := range []struct {
		name   string
		label  string
		absent bool
		want   []manifest.NamedResource
	}{
		{name: "matching_peer", label: "keep", want: []manifest.NamedResource{doc.Identity}},
		{name: "mismatched_peer", label: "drop"},
		{name: "absent_peer", label: "keep", absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			local := &manifest.HelmRelease{
				Name: "local", Namespace: "apps", Labels: map[string]string{"slot": "keep"},
			}
			peer := &manifest.HelmRelease{
				Name: "peer", Namespace: "other", Labels: map[string]string{"slot": tc.label},
			}
			entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
			localStore, peerStore := store.New(), store.New()
			localStore.AddObject(local)
			peerStore.AddObject(peer)
			peerStore.AddObject(entry)
			localDecision, _ := (&Decision{seed: maphash.MakeSeed()}).include(
				&Admission{Needed: []manifest.NamedResource{local.Named()}}, true,
			)
			peerDecision, _ := (&Decision{seed: maphash.MakeSeed()}).include(
				&Admission{
					Needed: []manifest.NamedResource{
						peer.Named(),
					},
					Selected: []manifest.NamedResource{doc.Identity},
				}, true,
			)
			runs := []Snapshot{
				{
					Store: localStore, Complete: true, Decision: localDecision,
					Emissions: []EmissionFacts{{Emitter: local, Parent: local, Documents: []DocumentFact{doc}}},
				},
				{
					Store: peerStore, Complete: true, Decision: peerDecision, Absent: tc.absent,
					Emissions: []EmissionFacts{{Emitter: entry, Parent: peer, Documents: []DocumentFact{doc}}},
				},
			}
			results, errs := Project(runs, nil, request)
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			var identities []manifest.NamedResource
			for _, batch := range results[0].Manifests {
				assert.Equal(t, batch.Parent.Named(), local.Named())
				identities = append(identities, batch.Identities...)
			}
			assert.Diff(t, identities, tc.want)
		})
	}
}

func testProjectIndependentDocumentRoot(t *testing.T) {
	t.Parallel()
	emitter := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
	child := &manifest.HelmRelease{Name: "release", Namespace: "apps"}
	id := child.Named()
	record := RootRecord{Authored: id, Path: "release.yaml"}
	facts := &solverFacts{roots: map[manifest.NamedResource]RootEvidence{id: {
		Identity: id, Record: record, StaticRecord: &record,
		Occurrence: OccurrenceFacts{Declaration: OccurrenceID{File: record.Path}},
		Scope:      RootScopeFacts{Initial: true, NamespaceEligible: true},
	}}}
	snapshot := Snapshot{
		Store: store.New(), Index: facts.SelectionIndex(), Facts: facts, Complete: true,
		Emissions: []EmissionFacts{{Emitter: emitter, Parent: emitter, Documents: []DocumentFact{{
			Document: testutil.ObjectDocument(child), Identity: id,
		}}}},
	}
	request := Request{Roots: []manifest.NamedResource{testutil.HelmReleaseID("apps", "")}}
	side := &prepareProjectionSides([]Snapshot{snapshot}, request)[0]
	defer side.reads.Retire()
	owners := side.run.owners[emitter.Named()]
	assert.FatalIf(t, len(owners) != 1, "want one projected document")
	assert.Equal(t, owners[0].projection&documentRootExcluded, documentRootExcluded)
	assert.Diff(t, slices.Collect(side.reads.Inputs()), []manifest.NamedResource(nil))

	for _, tc := range []struct {
		name  string
		child manifest.BaseManifest
		want  int
	}{
		{name: "independent runnable root", child: child},
		{name: "independent nonrunnable document", child: &manifest.ConfigMap{Name: "data", Namespace: "apps"}, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			childID := tc.child.Named()
			record := RootRecord{Authored: childID, Path: "operand.yaml"}
			evidence := RootEvidence{
				Identity: childID, Record: record, StaticRecord: &record,
				Occurrence: OccurrenceFacts{Declaration: OccurrenceID{File: record.Path}},
				Scope:      RootScopeFacts{Initial: true, NamespaceEligible: true},
			}
			assert.Equal(t, Root(evidence).InitialIndependent, true)
			facts := &solverFacts{roots: map[manifest.NamedResource]RootEvidence{childID: evidence}}
			st := store.New()
			st.AddObject(emitter)
			run := Snapshot{
				Store:    st,
				Complete: true,
				Index:    facts.SelectionIndex(),
				Facts:    facts,
				Emissions: []EmissionFacts{{
					Emitter: emitter, Parent: emitter, Documents: []DocumentFact{{
						Document: testutil.ObjectDocument(tc.child), Identity: childID,
					}},
				}},
			}
			results, errs := Project(
				[]Snapshot{run},
				nil,
				Request{Roots: []manifest.NamedResource{testutil.KustomizationID("", "")}},
			)
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			assert.FatalIf(t, len(results[0].Manifests) != tc.want,
				"entry emitted %d batches for %s, want %d", len(results[0].Manifests), childID, tc.want)
		})
	}

	producer := &manifest.ResourceSet{Name: "producer", Namespace: "apps"}
	captured := snapshot
	captured.Emissions = []EmissionFacts{{
		Emitter: producer, Parent: emitter, Documents: snapshot.Emissions[0].Documents,
	}}
	for _, tc := range []struct {
		name string
		run  *Snapshot
		want bool
	}{
		{name: "captured emitter identity", run: &captured, want: true},
		{name: "reporting parent is the emitter", run: &snapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			filter := Request{Roots: []manifest.NamedResource{testutil.KustomizationID("", "")}}
			projected := &prepareProjectionSides([]Snapshot{*tc.run}, filter)[0]
			defer projected.reads.Retire()
			collection := projected.collect(filter, nil, false, true)
			batch := batchSelection{
				collection: &collection, object: emitter, batch: projected.run.Manifests[0],
				owners: projected.run.owners[emitter.Named()],
			}
			batch.prepare(false)
			owner := batch.owners[0]
			assert.Equal(t, batch.includesDocument(batch.batch.Documents[0], id, &owner), tc.want)
		})
	}
}

func testProjectMappedPeerSlot(t *testing.T) {
	t.Parallel()
	emitter := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
	id := emitter.Named()
	doc := testutil.ObjectDocument(&manifest.ConfigMap{Name: "shared", Namespace: "apps"})
	member := manifest.DocIdentity(doc)
	slot := testutil.KustomizationID("apps", "slot")
	first := testutil.KustomizationID("apps", "a")
	second := testutil.KustomizationID("apps", "b")
	local, _ := (&Decision{seed: maphash.MakeSeed()}).include(
		&Admission{Needed: []manifest.NamedResource{id}},
		true,
	)
	peer, _ := (&Decision{seed: maphash.MakeSeed()}).include(
		&Admission{Selected: []manifest.NamedResource{slot, first}},
		true,
	)
	runs := [2]Snapshot{
		{
			Store:    store.New(),
			Complete: true,
			Decision: local,
			Index: &manifest.DiscoveryIndex{
				ProducerKeys: map[manifest.NamedResource]manifest.NamedResource{id: slot},
			},
			Emissions: []EmissionFacts{{
				Emitter: emitter, Parent: emitter,
				Documents: []DocumentFact{{Document: doc, Identity: member}},
			}},
		},
		{
			Store:    store.New(),
			Complete: true,
			Decision: peer,
			Index: &manifest.DiscoveryIndex{
				ProducerKeys: map[manifest.NamedResource]manifest.NamedResource{second: slot, first: slot},
			},
		},
	}
	request := Request{Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "")}}
	withPeer := prepareProjectionSides(runs[:], request)[0].run
	bound := withPeer.owners[id][0].projection
	assert.Equal(t, bound&documentLocallyExcluded != 0, true)
	assert.Equal(t, bound&(documentPeerExcluded|documentDeclarationUnpaired), documentProjection(0))

	runs[0].CollectEmissions(&runs[1])
	runs[1].Decision, _ = (&Decision{seed: maphash.MakeSeed()}).include(
		&Admission{Selected: []manifest.NamedResource{slot}}, true,
	)
	unselected := prepareProjectionSides(runs[:], request)[0].run
	assert.Equal(t, unselected.owners[id][0].projection&documentDeclarationUnpaired != 0, true)

	runs[1].Index, runs[1].Decision = &manifest.DiscoveryIndex{}, nil
	withoutPeer := prepareProjectionSides(runs[:], request)[0].run
	missing := withoutPeer.owners[id][0].projection
	assert.Equal(t, missing&documentPeerExcluded != 0, true)
	assert.Equal(t, missing&documentDeclarationUnpaired != 0, true)
	assert.Equal(t, runs[0].owners[id][0].projection, bound)
}

func testProjectPeerDocumentScope(t *testing.T, tc *peerDocumentScopeCase) {
	t.Helper()
	root := manifest.NamedResource{Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: "apps"}
	if tc.name == "named root" {
		root.Name = "local"
	}
	namespace := "apps"
	if tc.name == "other namespace" || tc.name == "other namespace under unselected parent" {
		namespace = "other"
	}
	doc := map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "moved", "namespace": namespace},
	}
	id := manifest.DocIdentity(doc)
	request := Request{Roots: []manifest.NamedResource{root}}
	if tc.name == "other label" {
		request.Labels = map[string]string{"slot": "local"}
	}
	var runs [2]Snapshot
	for i, name := range [2]string{"local", "peer"} {
		runs[i] = peerDocumentScopeSnapshot(tc, name, i == 1, doc)
	}
	runs[1].Absent = tc.name == "absent"
	runs[1].Complete = !tc.incomplete
	results, errs := Project(runs[:], nil, request)
	assert.Equal(t, errs.Selected != nil, tc.incomplete)
	assert.Equal(t, errs.Remaining != nil, tc.incomplete)
	assert.FatalIf(t, len(results) != 2, "got %d results, want 2", len(results))
	assert.Equal(t, len(results[0].Objects), 0)
	assert.Equal(t, len(results[0].Counts), 0)
	if !tc.wantPeer {
		assert.Equal(t, len(results[0].Manifests), 0)
		if tc.name == "other namespace under unselected parent" {
			assert.Equal(t, len(results[1].Manifests), 0)
		}
		return
	}
	assert.Equal(t, len(results[1].Objects), 0)
	for i, result := range results {
		assert.FatalIf(t, len(result.Manifests) != 1, "side %d has %d batches, want 1", i, len(result.Manifests))
		assert.Diff(t, result.Manifests[0].Identities, []manifest.NamedResource{id})
	}
}

func peerDocumentScopeSnapshot(tc *peerDocumentScopeCase, name string, peer bool, doc map[string]any) Snapshot {
	id := manifest.DocIdentity(doc)
	parent := &manifest.HelmRelease{
		Name: name, Namespace: "apps", Labels: map[string]string{"slot": name},
	}
	st := store.New()
	st.AddObject(parent)
	var emitter manifest.BaseManifest = parent
	admission := &Admission{Needed: []manifest.NamedResource{parent.Named()}}
	if peer {
		admission.Selected = []manifest.NamedResource{id}
		if tc.name == "selected emitter under an unselected parent" ||
			tc.name == "selected entry emitter under an unselected parent" ||
			tc.name == "other namespace under unselected parent" {
			emitter = &manifest.ResourceSet{Name: "driver", Namespace: "apps"}
			st.AddObject(emitter)
			admission.Selected, admission.Needed = []manifest.NamedResource{emitter.Named()}, nil
		}
	}
	decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
	snapshot := Snapshot{
		Store: st, Complete: true, Decision: decision,
		Emissions: []EmissionFacts{{
			Emitter: emitter, Parent: parent, Documents: []DocumentFact{{Document: doc, Identity: id}},
		}},
	}
	if peer && tc.name == "outside entry" {
		snapshot.Entry = EntryIdentity{Producer: parent.Named(), Descendant: "entry"}
	}
	if peer && tc.name == "selected entry emitter under an unselected parent" {
		snapshot.Entry = EntryIdentity{
			Producer: emitter.Named(), Descendant: "entry", Documents: map[manifest.NamedResource]struct{}{id: {}},
		}
	}
	return snapshot
}

func TestProject_BatchIdentityMembership(t *testing.T) {
	t.Parallel()
	t.Run("entry membership follows the emitter on both sides", testProjectEntryBatchMembership)
	t.Run("data warning follows its own side", testProjectBatchWarningMembership)
	t.Run("descendant entry owns the document through a different batch", func(t *testing.T) {
		t.Parallel()
		reporting := &manifest.Kustomization{Name: "reporting", Namespace: "apps"}
		producer := &manifest.ResourceSet{Name: "producer", Namespace: "apps"}
		child := &manifest.HelmRelease{Name: "child", Namespace: "apps"}
		st := store.New()
		st.AddObject(reporting)
		st.AddObject(producer)
		st.RecordEmitted(producer.Named(), &store.Emission{
			Children: []store.Child{{Obj: child}}, Complete: true,
		}, nil)
		decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(
			&Admission{Needed: []manifest.NamedResource{reporting.Named(), producer.Named()}}, true,
		)
		request := Request{Roots: []manifest.NamedResource{
			testutil.KustomizationID("", ""), testutil.HelmReleaseID("", ""),
		}}
		side := selectionSide{run: Snapshot{
			Store: st, Decision: decision, Entry: EntryIdentity{Producer: producer.Named(), Descendant: "entry"},
		}}
		collection := selectionCollection{side: &side, intent: request, structural: true}
		batch := batchSelection{collection: &collection, object: reporting}
		owner := documentOwner{projection: documentScopedProjection}
		doc := testutil.ObjectDocument(child)
		assert.Equal(t, batch.includesDocument(doc, child.Named(), &owner), true)
		owner.projection |= documentDeclarationUnpaired
		assert.Equal(t, batch.includesDocument(doc, child.Named(), &owner), false)

		owner.projection = documentScopedProjection
		collection.structural = false
		collection.intent.Roots = []manifest.NamedResource{testutil.HelmReleaseID("", "")}
		assert.Equal(t, batch.includesDocument(doc, child.Named(), &owner), false)

		collection.structural = true
		collection.intent.Roots = []manifest.NamedResource{reporting.Named(), testutil.HelmReleaseID("", "")}
		assert.Equal(t, batch.includesDocument(doc, child.Named(), &owner), false)
	})
	for _, tc := range []struct {
		name            string
		targetNamespace string
		selectedSide    int
		supplied        bool
		count           int
	}{
		{name: "orig counterpart omitted", targetNamespace: "apps", selectedSide: 0, count: 2},
		{name: "current counterpart omitted", targetNamespace: "apps", selectedSide: 1, count: 2},
		{name: "supplied emitter under reporting parent", targetNamespace: "reporting", selectedSide: 1, supplied: true, count: 2},
		{name: "restricted membership", targetNamespace: "apps", count: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			documents := []map[string]any{
				{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "kept"}},
				{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "excluded"}},
			}
			identities := []manifest.NamedResource{
				{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "kept"},
				{Kind: manifest.KindSecret, Namespace: "apps", Name: "excluded"},
			}
			runs := make([]Snapshot, tc.count)
			for i := range runs {
				parent := &manifest.Kustomization{
					Name:            [2]string{"original", "current"}[i],
					Namespace:       "reporting",
					TargetNamespace: tc.targetNamespace,
				}
				admission := &Admission{Needed: []manifest.NamedResource{parent.Named()}}
				if i == tc.selectedSide {
					admission.Selected = identities[:1]
				}
				decision, _ := (&Decision{seed: maphash.MakeSeed()}).include(admission, true)
				st := store.New()
				st.AddObject(parent)
				batch := manifest.DocumentBatch{Parent: parent, Documents: documents, Identities: identities}
				if !tc.supplied && i == tc.selectedSide {
					batch.Identities = nil
				}
				runs[i] = Snapshot{
					Store:     st,
					Complete:  true,
					Decision:  decision,
					Manifests: []manifest.DocumentBatch{batch},
					owners: batchOwners{parent.Named(): {
						0: {projection: documentLocallyExcluded | documentPeerExcluded},
						1: {projection: documentLocallyExcluded | documentPeerExcluded},
					}},
				}
			}
			before := make([][]byte, tc.count)
			for i := range runs {
				var err error
				before[i], err = json.Marshal(runs[i].Manifests)
				assert.NoError(t, err)
			}
			results, errs := Project(
				runs,
				nil,
				Request{Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "")}},
			)
			assert.NoError(t, errs.Selected)
			assert.NoError(t, errs.Remaining)
			assert.Equal(t, len(results), tc.count)
			for i, result := range results {
				assert.FatalIf(
					t,
					len(result.Manifests) != 1,
					"side %d has %d batches, want 1",
					i,
					len(result.Manifests),
				)
				assert.Diff(t, result.Manifests[0].Documents, documents[:1])
				assert.Diff(t, result.Manifests[0].Identities, identities[:1])
				assert.Diff(t, result.Manifests[0].Parent.Named(), runs[i].Manifests[0].Parent.Named())
				after, err := json.Marshal(runs[i].Manifests)
				assert.NoError(t, err)
				assert.Diff(t, after, before[i])
			}
		})
	}
}
