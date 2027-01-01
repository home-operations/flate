package selection

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ReferenceRecordWithoutBuilder(t *testing.T) {
	t.Parallel()
	candidate := &manifest.Kustomization{
		Name: "consumer", Namespace: "apps",
		DependsOn: []kustomizev1.DependencyReference{{Name: "candidate"}},
	}
	id := candidate.Named()
	recordRef := (&manifest.Kustomization{Name: "record", Namespace: "apps"}).Named()
	st := store.New()
	facts := &solverFacts{
		index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			id: {Refs: []manifest.NamedResource{recordRef}},
		}},
		candidates: map[manifest.NamedResource]store.Child{id: {Obj: candidate}},
	}
	closure := admissionClosure{session: &Session{store: st}, objects: st, facts: facts}
	refs := slices.Collect(closure.references(id, closure.object(id)))
	assert.FatalIf(t, len(refs) != 1, "got %d references, want one", len(refs))
	assert.Equal(t, refs[0].NamedResource, recordRef)
	assert.Equal(t, refs[0].Content, true)
}

func TestAdmission_RecordInitialEntry(t *testing.T) {
	t.Parallel()
	sourceID := manifest.BootstrapSourceID
	source := &manifest.GitRepository{Name: sourceID.Name, Namespace: sourceID.Namespace}
	entry := manifest.NewEntryKustomization(sourceID, ".", manifest.NamedResource{})
	st := store.New()
	st.AddObject(entry)
	st.AddObject(source)
	closure := admissionClosure{objects: st}

	var selected manifest.NamedResource
	closure.recordInitialEntry(entry.Named(), &selected)
	assert.Equal(t, selected, entry.Named())
	closure.recordInitialEntry(source.Named(), &selected)
	assert.Equal(t, selected, entry.Named())
}

func TestAdmission_ConsumedSourceReplacementInvalidatesPreparation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"consumer.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "consumer",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./app",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{
								{Kind: "ConfigMap", Name: "absent", Optional: true},
							},
						},
					},
				},
			),
			"open.yaml": manifesttest.ManifestFile(
				&fluxopv1.ResourceSet{
					Name:      "open",
					Namespace: "apps",
					Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{}},
				},
			),
			"index.yaml": manifesttest.ManifestFile(
				&sourcev1.HelmRepository{
					Name:      "index",
					Namespace: "apps",
					Spec:      sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts"},
				},
			),
		}},
	)
	consumer := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "consumer",
	}
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{consumer}})
	declaration := &manifest.Kustomization{
		Name:      consumer.Name,
		Namespace: consumer.Namespace,
		Path:      "app",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "absent", Optional: true},
			},
		},
	}
	facts := session.facts.(*solverFacts)
	input := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	record := manifest.DiscoveryRecord{
		File:        "consumer.yaml",
		Path:        filepath.Join(root, "consumer.yaml"),
		Declaration: declaration,
	}
	occurrence := OccurrenceFacts{
		Identity:     consumer,
		Authored:     consumer,
		Object:       declaration,
		Catalog:      declaration,
		Declaration:  OccurrenceID{Source: root, File: record.File},
		Mounted:      input,
		Located:      true,
		CatalogKnown: true,
	}
	facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{consumer: record}
	facts.candidates = map[manifest.NamedResource]store.Child{consumer: {Obj: declaration}}
	facts.occurrences = map[manifest.NamedResource]OccurrenceFacts{consumer: occurrence}
	facts.roots = map[manifest.NamedResource]RootEvidence{
		consumer: {
			Identity:   consumer,
			Record:     RootRecordFrom(&record),
			Occurrence: occurrence,
			Scope: RootScopeFacts{
				Path:              record.Path,
				Eligibility:       RootEligible,
				Initial:           true,
				Bootstrap:         true,
				NamespaceEligible: true,
				Candidate:         true,
			},
		},
	}
	var seeded store.ReadSet
	seeded.Init(st, consumer, nil)
	seeded.Admit(
		store.Child{Obj: declaration, SourceSupport: manifest.BootstrapSourceID},
		manifest.BootstrapSourceID,
		manifest.NamedResource{},
	)
	st.Retire(&seeded)
	st.AddObject(&manifest.ResourceSet{Name: "open", Namespace: "apps"})
	st.AddObject(&manifest.HelmRepository{Name: "index", Namespace: "apps"})

	requester := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmRepository,
		Namespace: "apps",
		Name:      "index",
	}
	var reads store.ReadSet
	reads.Init(st, requester, nil)
	defer reads.Retire()
	reads.RequireData(consumer)
	missing := &solverMissingPolicy{allowed: true}
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var work manifest.WorkRecorder
	reads.SetWork(&work)
	proposal, err := prepareSolver(
		t.Context(),
		t,
		session,
		PrepareRequest{Missing: missing, Reads: &reads, Preparation: &preparation},
	)
	assert.NoError(t, err)
	producer := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      fluxopv1.ResourceSetKind,
		Namespace: "apps",
		Name:      "open",
	}
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, reads.Valid(), true)
	_, committed, err := session.commitSolver(t.Context(), t, proposal, Construction)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, proposal.reads == nil && proposal.preparation == nil, true)
	before := work.Scope().Admission().Counts.OwnerPrepares
	for range st.Sweep() {
	}
	st.SetArtifact(requester, &store.SourceArtifact{LocalPath: root + "/acquired", FS: fstest.MapFS{}})
	if !reads.Valid() {
		t.Fatal("an unrelated source publication invalidated the consumer's materializer proof")
	}
	st.UpdateStatus(requester, store.StatusInfo{Status: store.StatusReady})
	var fresh store.ReadSet
	fresh.Init(st, requester, nil)
	fresh.SetWork(&work)
	defer fresh.Close()
	fresh.RequireData(consumer)
	proposal, err = prepareSolver(
		t.Context(),
		t,
		session,
		PrepareRequest{Missing: missing, Reads: &fresh, Preparation: &preparation},
	)
	assert.NoError(t, err)
	assert.Equal(t, proposal.reads != preparation.evidence, false)
	_, committed, err = session.commitSolver(t.Context(), t, proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, session.Snapshot().Reconcile(consumer), true)
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, fresh.Valid(), true)
	assert.Equal(t, before, uint64(1))
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, before)

	for _, policy := range []*solverMissingPolicy{missing, {allowed: true}} {
		var policyReads store.ReadSet
		policyReads.Init(st, requester, nil)
		policyReads.SetWork(&work)
		policyReads.RequireData(consumer)
		policyProposal, policyErr := prepareSolver(t.Context(), t, session, PrepareRequest{
			Missing: policy, Reads: &policyReads, Preparation: &preparation,
		})
		assert.NoError(t, policyErr)
		assert.Equal(t, policyProposal.reused, policy == missing)
		policyProposal.Retire()
		policyReads.Close()
	}
	missing = preparation.closure.missing.(*solverMissingPolicy)
	before = work.Scope().Admission().Counts.OwnerPrepares
	old := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	replacement := *old
	replacement.Content = manifest.Fingerprint("replaced consumed source")
	st.SetArtifact(manifest.BootstrapSourceID, &replacement)
	var changedReads store.ReadSet
	changedReads.Init(st, requester, nil)
	changedReads.SetWork(&work)
	defer changedReads.Close()
	changedReads.RequireData(consumer)
	proposal, err = prepareSolver(
		t.Context(),
		t,
		session,
		PrepareRequest{Missing: missing, Reads: &changedReads, Preparation: &preparation},
	)
	assert.NoError(t, err)
	defer proposal.Retire()
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, before+1)
	assert.Equal(t, slices.Contains(proposal.Needed, consumer), true)
	t.Run("indexed ordering evidence", testUnlocatedOrderingSourceReplacement)
}

func testUnlocatedOrderingSourceReplacement(t *testing.T) {
	t.Parallel()
	st := store.New()
	input := &store.SourceArtifact{Provider: store.ProviderInput, FS: fstest.MapFS{}}
	st.SetArtifact(manifest.BootstrapSourceID, input)
	reader := &manifest.Kustomization{Name: "reader", Namespace: "apps"}
	reader.DependsOn = []kustomizev1.DependencyReference{{Name: "prerequisite"}}
	id := reader.Named()
	target := id
	target.Name = "prerequisite"
	var indexedReads store.ReadSet
	indexedReads.Init(st, target, nil)
	t.Cleanup(indexedReads.Retire)
	t.Cleanup(indexedReads.ReleaseCapture)
	indexedReads.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{id}})
	facts := session.facts.(*solverFacts)
	facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{id: {File: "reader.yaml"}}
	facts.occurrences = map[manifest.NamedResource]OccurrenceFacts{
		id:     {Identity: id, Object: reader},
		target: {Identity: target, Located: true, Mounted: input.WithReads(&indexedReads)},
	}
	changed, err := New(st, facts, Request{Changed: true, Roots: []manifest.NamedResource{id}})
	assert.NoError(t, err)
	decision, _ := changed.Snapshot().include(&Admission{
		Needed:   []manifest.NamedResource{id},
		ordering: map[manifest.NamedResource][]store.OrderingEdge{id: {{Target: target}}},
	}, false)
	changed.decision.Store(decision)
	assert.Equal(t, decision.Reconcile(id), true)
	assert.Equal(t, decision.OrdinaryDemand(id), false)
	assert.Equal(t, decision.ReadinessDemand(id), false)
	assert.Equal(t, decision.Output(id), false)
	assert.Equal(t, st.HasDeclaration(target), false)

	for _, replace := range []bool{false, true} {
		if replace {
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
				Provider: store.ProviderInput, FS: fstest.MapFS{}, Content: manifest.Fingerprint("replacement"),
			})
		}
		for _, current := range []*Session{session, changed} {
			var ordering store.ReadSet
			ordering.Init(st, manifest.NamedResource{}, nil)
			current.CaptureLookupOrdering(&ordering, nil)
			got := ordering.RequiresOrdering(target)
			ordering.Retire()
			if got != replace {
				t.Errorf("changed-only=%t, source replaced=%t: requires ordering = %t, want %t",
					current.request.Changed, replace, got, replace)
			}
		}
	}
}

func TestAdmission_UnrelatedParentPublicationKeepsPreparation(t *testing.T) {
	t.Parallel()
	st := store.New()
	root := t.TempDir()
	source := &manifest.GitRepository{Name: "source", Namespace: "sources"}
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "."}
	for _, object := range []manifest.BaseManifest{source, parent} {
		st.AddObject(object)
	}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
	)

	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{parent.Named()}})
	missing := &solverMissingPolicy{}
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var work manifest.WorkRecorder
	_, retry := publishDecision(t, session, new(Admission{
		Needed: []manifest.NamedResource{source.Named()}, Ordinary: []manifest.NamedResource{source.Named()},
	}), 0)
	assert.Equal(t, retry, false)
	generation := []store.Child{{Obj: source}}
	prepare := func(t *testing.T, reused bool) {
		t.Helper()
		var reads store.ReadSet
		reads.Init(st, source.Named(), nil)
		reads.SetWork(&work)
		defer reads.Close()
		proposal, err := session.prepareTest(
			t.Context(),
			PrepareRequest{Missing: missing, Generation: generation, Reads: &reads, Preparation: &preparation},
		)
		assert.NoError(t, err)
		assert.Equal(t, proposal.reused, reused)
		_, committed, err := session.commitSolver(t.Context(), t, proposal, Execution)
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
		assert.Equal(t, slices.Contains(proposal.Needed, source.Named()), true)
		assert.Equal(t, slices.Contains(proposal.Needed, parent.Named()), false)
	}
	prepared, published := make(chan struct{}), make(chan struct{})
	tasks := task.NewBounded(2)
	tasks.Go(t.Context(), "publish unrelated parent", func(context.Context) {
		<-prepared
		st.RecordEmitted(parent.Named(), &store.Emission{Complete: true, Children: []store.Child{
			{Obj: &manifest.Kustomization{Name: "late", Namespace: "apps", Path: "late"}},
		}}, nil)
		close(published)
	})
	prepare(t, false)
	before := work.Scope().Admission().Counts
	assert.Equal(t, before.Attempts, uint64(1))
	assert.Equal(t, before.OwnerPrepares, uint64(1))
	close(prepared)
	<-published
	tasks.BlockTillDone()
	for range st.Sweep() {
	}
	prepare(t, true)
	assert.Diff(t, work.Scope().Admission().Counts, before)
	assert.Equal(t, st.GetObject(source.Named()), manifest.BaseManifest(source))
	missing = &solverMissingPolicy{}
	prepare(t, false)
}

func TestAdmission_NewGenerationUsesCurrentProducer(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"productions", "owner"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			previous := &manifest.Kustomization{Name: "previous", Namespace: "apps"}
			selected := &manifest.Kustomization{Name: "selected", Namespace: "apps"}
			child := &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "app"}
			document := manifesttest.Document(manifesttest.Kustomization(child.Namespace, child.Name, child.Path))
			for _, object := range []manifest.BaseManifest{previous, selected} {
				st.AddObject(object)
			}
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
			)

			changes := detectChanges(t, nil, nil)
			session := newSolverSession(t, st, changes, Request{Changed: true})
			_, retry := publishDecision(t, session, new(Admission{
				Needed:   []manifest.NamedResource{selected.Named()},
				Selected: []manifest.NamedResource{selected.Named()},
				Dirty:    []manifest.NamedResource{selected.Named()},
				Ordinary: []manifest.NamedResource{selected.Named()},
			}), 0)
			assert.Equal(t, retry, false)
			var preparation *Preparation
			defer func() { preparation.Retire() }()
			for i, parent := range []*manifest.Kustomization{previous, selected} {
				request := PrepareRequest{
					Preparation: &preparation,
					Generation:  []store.Child{{Obj: child, Doc: document}},
				}
				if route == "productions" {
					request.Generation[0].Productions = []manifest.Production{{Owner: parent.Named()}}
				} else {
					request.Owner = parent.Named()
				}
				proposal, err := prepareSolver(t.Context(), t, session, request)
				assert.NoError(t, err)
				assert.Equal(t, slices.Contains(proposal.Needed, child.Named()), i == 1)
				assert.Equal(t, slices.Contains(proposal.Selected, child.Named()), i == 1)
				_, committed, err := session.commitSolver(t.Context(), t, proposal, Execution)
				assert.NoError(t, err)
				assert.Equal(t, committed, true)
			}
			assert.Equal(t, session.Snapshot().Output(child.Named()), true)
		})
	}
}

func TestAdmission_UnrelatedSourcePublicationPreservesProof(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"consumer.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "consumer",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./app",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{
								{Kind: "ConfigMap", Name: "absent", Optional: true},
							},
						},
					},
				},
			),
			"open.yaml": manifesttest.ManifestFile(
				&fluxopv1.ResourceSet{
					Name:      "open",
					Namespace: "apps",
					Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{}},
				},
			),
			"index.yaml": manifesttest.ManifestFile(
				&sourcev1.HelmRepository{
					Name:      "index",
					Namespace: "apps",
					Spec:      sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts"},
				},
			),
		}},
	)
	consumer := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "consumer",
	}
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{consumer}})
	st.AddObject(
		&manifest.Kustomization{
			Name:      consumer.Name,
			Namespace: consumer.Namespace,
			Path:      "app",
			PostBuild: &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: "absent", Optional: true},
				},
			},
		},
	)
	st.AddObject(&manifest.ResourceSet{Name: "open", Namespace: "apps"})
	st.AddObject(&manifest.HelmRepository{Name: "index", Namespace: "apps"})

	requester := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindHelmRepository,
		Namespace: "apps",
		Name:      "index",
	}
	var reads store.ReadSet
	reads.Init(st, requester, nil)
	defer reads.Retire()
	reads.RequireData(consumer)
	missing := &solverMissingPolicy{allowed: true}
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var work manifest.WorkRecorder
	reads.SetWork(&work)
	proposal, err := prepareSolver(
		t.Context(),
		t,
		session,
		PrepareRequest{Missing: missing, Reads: &reads, Preparation: &preparation},
	)
	assert.NoError(t, err)
	producer := manifest.NamedResource{
		Group:     fluxopv1.GroupVersion.Group,
		Kind:      fluxopv1.ResourceSetKind,
		Namespace: "apps",
		Name:      "open",
	}
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, reads.Valid(), true)
	_, committed, err := session.commitSolver(t.Context(), t, proposal, Construction)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, proposal.reads == nil && proposal.preparation == nil, true)
	before := work.Scope().Admission().Counts.OwnerPrepares
	for range st.Sweep() {
	}
	st.SetArtifact(requester, &store.SourceArtifact{LocalPath: root + "/acquired", FS: fstest.MapFS{}})
	if !reads.Valid() {
		t.Fatal("an unrelated source publication invalidated the consumer's materializer proof")
	}
	st.UpdateStatus(requester, store.StatusInfo{Status: store.StatusReady})
	unrelated := &manifest.ConfigMap{Name: "unrelated", Namespace: "apps", Data: map[string]any{"value": "runtime"}}
	st.AddObject(unrelated)
	var fresh store.ReadSet
	fresh.Init(st, requester, nil)
	fresh.SetWork(&work)
	defer fresh.Close()
	fresh.RequireData(consumer)
	proposal, err = prepareSolver(
		t.Context(),
		t,
		session,
		PrepareRequest{Missing: missing, Reads: &fresh, Preparation: &preparation},
	)
	assert.NoError(t, err)
	assert.Equal(t, proposal.reads != preparation.evidence, false)
	_, derived := preparation.closure.states[unrelated.Named()]
	assert.Equal(t, derived, false)
	_, committed, err = session.commitSolver(t.Context(), t, proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, session.Snapshot().Reconcile(consumer), true)
	assert.Equal(t, slices.Contains(proposal.Needed, producer), false)
	assert.Equal(t, fresh.Valid(), true)
	assert.Equal(t, before, uint64(1))
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, before)
}

func TestAdmission_InvalidatedWhileCapturingRoots(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		invalid, replace bool
	}{
		{name: "invalid selector", invalid: true},
		{name: "replaced selector", invalid: true, replace: true},
		{name: "replaced input", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			set := &manifest.ResourceSet{Name: "matrix", Namespace: "apps"}
			if tc.invalid {
				selector := &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "role", Operator: "invalid"}},
				}
				set.InputsFrom = []fluxopv1.InputProviderReference{{Selector: selector}}
			}
			st.AddObject(set)
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{},
			})
			session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{set.Named()}})
			before := session.Snapshot()
			var preparation *Preparation
			defer func() { preparation.Retire() }()
			if tc.replace {
				facts := &countedAdmissionFacts{census: session.facts, roots: map[manifest.NamedResource]int{}}
				facts.onRoot = func() {
					proposal := preparation.closure.proposal
					if tc.invalid {
						proposal.reads.GetObject(set.Named())
						st.AddObject(&manifest.ResourceSet{Name: set.Name, Namespace: set.Namespace})
						return
					}
					input := &manifest.ConfigMap{Namespace: "apps", Name: "values"}
					proposal.reads.GetObject(input.Named())
					st.AddObject(input)
				}
				session.facts = facts
			}
			request := PrepareRequest{Invocation: true, Preparation: &preparation}
			proposal, err := session.prepareTest(t.Context(), request)
			if !tc.replace {
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, session.guardCurrent(proposal), false)
			_, current := proposal.EntryPrerequisites()
			assert.Equal(t, current, false)
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, false)
			assert.Equal(t, session.Snapshot() == before, true)
			proposal, err = session.prepareTest(t.Context(), request)
			assert.NoError(t, err)
			_, committed, err = session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			assert.Equal(t, session.Snapshot().Output(set.Named()), true)
		})
	}
}
