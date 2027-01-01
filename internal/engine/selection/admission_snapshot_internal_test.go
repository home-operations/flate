package selection

import (
	"fmt"
	"iter"
	"maps"
	"slices"
	"testing"
	"testing/fstest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type countedAdmissionFacts struct {
	census

	roots       map[manifest.NamedResource]int
	occurrences map[manifest.NamedResource]int
	sources     map[manifest.NamedResource]int
	rootPaths   map[manifest.NamedResource]int
	onRoot      func()
}

func TestAdmission_ClosureFactsFollowEmits(t *testing.T) {
	t.Parallel()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
	)
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	st.AddObject(parent)
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{parent.Named()}})
	evidence := session.facts.(*solverFacts)
	evidence.roots = make(map[manifest.NamedResource]RootEvidence)
	facts := &countedAdmissionFacts{
		census: session.facts, roots: map[manifest.NamedResource]int{}, sources: map[manifest.NamedResource]int{},
	}
	session.facts = facts
	_, retry := publishDecision(t, session, new(Admission{
		Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
		Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
	}), session.Snapshot().version())
	assert.Equal(t, retry, false)
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	defer reads.Close()
	var work manifest.WorkRecorder
	reads.SetWork(&work)
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	const emits = 32
	for i := range emits {
		child := &manifest.Kustomization{Name: fmt.Sprintf("child-%d", i), Namespace: "apps"}
		evidence.roots[child.Named()] = RootEvidence{
			Identity: child.Named(), Captured: true,
			Scope: RootScopeFacts{NamespaceEligible: true, Candidate: true},
		}
		request := PrepareRequest{
			Preparation: &preparation, Owner: parent.Named(), Reads: &reads,
			Generation: []store.Child{{Obj: child}},
		}
		proposal, err := session.prepareTest(t.Context(), request)
		assert.NoError(t, err)
		_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
		assert.Equal(t, session.Snapshot().Output(child.Named()), true)
		assert.Equal(t, facts.roots[child.Named()], 1)
		assert.Equal(t, len(preparation.closure.states) <= 4, true)
		assert.Equal(t, facts.sources[manifest.BootstrapSourceID], 1)
		clear(facts.roots)
		proposal, err = session.prepareTest(t.Context(), request)
		assert.NoError(t, err)
		assert.Equal(t, proposal.reused, true)
		assert.Equal(t, len(facts.roots), 0)
		proposal.Retire()
		clear(facts.sources)
	}
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, uint64(emits))
}

func (f *countedAdmissionFacts) RootEvidence(
	id manifest.NamedResource,
	reads *store.ReadSet,
) RootEvidence {
	f.roots[id]++
	if f.onRoot != nil {
		onRoot := f.onRoot
		f.onRoot = nil
		onRoot()
	}
	return f.census.RootEvidence(id, reads)
}

func TestAdmission_MembershipChangeUsesSuccessorSnapshot(t *testing.T) {
	t.Parallel()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
	)
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	st.AddObject(parent)
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{parent.Named()}})
	_, retry := publishDecision(t, session, new(Admission{
		Needed:   []manifest.NamedResource{parent.Named(), child.Named()},
		Ordinary: []manifest.NamedResource{parent.Named()},
	}), session.Snapshot().version())
	assert.Equal(t, retry, false)
	before := session.Snapshot()
	facts := &countedAdmissionFacts{census: session.facts, roots: map[manifest.NamedResource]int{}}
	facts.onRoot = func() {
		_, retry := publishDecision(t, session, new(Admission{
			Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
			Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
		}), session.Snapshot().version())
		assert.Equal(t, retry, false)
	}
	session.facts = facts
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	reads.RequireQualification(child.Named())
	defer reads.Close()
	proposal, err := session.prepareTest(t.Context(), PrepareRequest{
		Preparation: &preparation, Owner: parent.Named(), Reads: &reads,
		Generation: []store.Child{{Obj: child}},
	})
	assert.NoError(t, err)
	assert.Equal(t, facts.onRoot == nil, true)
	assert.Equal(t, proposal.Revision, before.version())
	assert.Equal(t, slices.Contains(proposal.Selected, parent.Named()), false)
	_, committed, err := session.commitSolver(t.Context(), t, proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, session.Snapshot().Output(child.Named()), true)
}

func TestAdmission_UnchangedClosureReusesSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		mode   string
		frozen bool
	}{
		{mode: "required"},
		{mode: "emitted"},
		{mode: "required", frozen: true},
		{mode: "emitted", frozen: true},
	} {
		t.Run(fmt.Sprintf("%s/frozen_%t", tc.mode, tc.frozen), func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
			)
			object := &manifest.Kustomization{Name: "app", Namespace: "apps", Path: "app"}
			st.AddObject(object)
			session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{object.Named()}})
			session.facts.(*solverFacts).context.Frozen = tc.frozen
			facts := &countedAdmissionFacts{census: session.facts, roots: map[manifest.NamedResource]int{}}
			session.facts = facts
			var preparation *Preparation
			defer func() { preparation.Retire() }()
			var reads store.ReadSet
			reads.Init(st, object.Named(), nil)
			defer reads.Close()
			request := PrepareRequest{Preparation: &preparation, Reads: &reads}
			switch tc.mode {
			case "required":
				reads.RequireData(object.Named())
			case "emitted":
				request.Generation = []store.Child{{Obj: object}}
			}
			observation := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "observed"}
			facts.onRoot = func() { preparation.closure.proposal.reads.GetObject(observation) }
			proposal, err := session.prepareTest(t.Context(), request)
			assert.NoError(t, err)
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			assert.Equal(t, session.Snapshot().Output(object.Named()), tc.mode != "required")
			assert.Equal(t, facts.roots[object.Named()], 1)
			clear(facts.roots)
			_, retry := publishDecision(t, session, new(Admission{
				Needed: []manifest.NamedResource{{Kind: manifest.KindConfigMap, Name: "unrelated"}},
			}), session.Snapshot().version())
			assert.Equal(t, retry, false)
			proposal, err = session.prepareTest(t.Context(), request)
			assert.NoError(t, err)
			assert.Equal(t, proposal.reused, true)
			assert.Equal(t, len(facts.roots), 0)
			assert.Equal(t, slices.Contains(proposal.Needed, object.Named()), true)
			_, committed, err = session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			if !tc.frozen {
				return
			}
			previousReads := preparation.evidence
			consumed := slices.Collect(previousReads.Inputs())
			request.History = map[manifest.NamedResource]struct {
				Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
				Complete bool
			}{object.Named(): {Records: maps.All(map[manifest.NamedResource]manifest.DiscoveryRecord{
				object.Named(): {
					ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"history"}},
				},
			})}}
			input, _ := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
			request.Missing = preparation.closure.missing
			request.Acquired = []Acquisition{{
				Demand: Demand{Source: manifest.BootstrapSourceID, Root: "history", History: true, Artifact: input},
				Root:   "resolved", Available: true, Reads: &reads,
			}}
			proposal, err = session.Prepare(t.Context(), request)
			assert.NoError(t, err)
			defer proposal.Retire()
			assert.Equal(t, proposal.reused, false)
			assert.Equal(t, proposal.reads != previousReads, true)
			assert.Equal(t, proposal.reads.Valid(), true)
			assert.Diff(t, facts.roots, map[manifest.NamedResource]int{object.Named(): 1})
			assert.Equal(t, slices.Contains(consumed, observation), true)
			fresh := slices.Collect(proposal.reads.Inputs())
			for _, id := range consumed {
				assert.Equal(t, slices.Contains(fresh, id), true)
			}
			assert.Equal(t, len(proposal.demands), 0)
			assert.Diff(t, preparation.closure.accepted[object.Named()][object.Named()].ContentRoots,
				map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"resolved"}})
		})
	}
}

func TestAdmission_RootSnapshotRetainsCurrentDemand(t *testing.T) {
	t.Parallel()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
	)
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "child", Namespace: "apps"}
	facts := &solverFacts{store: st, roots: map[manifest.NamedResource]RootEvidence{
		id: {Identity: id, Captured: true, Scope: RootScopeFacts{NamespaceEligible: true, Candidate: true}},
	}}
	c := solverClosure(t, st, facts)
	reads := &admissionArtifactReads{admissionReader: st}
	c.objects = reads
	assert.Equal(t, c.rootEvidence(id).Entry, false)
	before := reads.calls
	c.add(id, admissionRole{needed: true})
	assert.Equal(t, c.rootEvidence(id).Entry, true)
	assert.Equal(t, reads.calls, before)
}

func TestAdmission_InvocationSeesNewObjects(t *testing.T) {
	t.Parallel()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
	)
	first := &manifest.Kustomization{Name: "first", Namespace: "apps"}
	st.AddObject(first)
	session := newSolverSession(t, st, nil, Request{Changed: true})
	var preparation *Preparation
	defer func() { preparation.Retire() }()
	request := PrepareRequest{Preparation: &preparation, Invocation: true}
	proposal, err := session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	late := &manifest.Kustomization{Name: "late", Namespace: "apps"}
	st.AddObject(late)
	proposal, err = session.prepareTest(t.Context(), request)
	assert.NoError(t, err)
	assert.Equal(t, proposal.reused, false)
	assert.Equal(t, slices.Contains(proposal.Selected, late.Named()), true)
	_, committed, err = session.publishProposal(t.Context(), proposal, Execution)
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	proposal, err = session.prepareTest(t.Context(), PrepareRequest{Preparation: &preparation})
	assert.NoError(t, err)
	defer proposal.Retire()
	assert.Equal(t, proposal.reused, false)
	assert.Equal(t, len(proposal.Needed), 0)
}

func TestAdmission_IncomingDeclarationKeepsAcceptedProducer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		incoming, changed bool
	}{
		{name: "stored"},
		{name: "arriving", incoming: true},
		{name: "changed", incoming: true, changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
			)
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
			child := &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "app"}
			st.AddObject(parent)
			_, _, output := st.GetEmission(parent.Named())
			output.Children, output.Complete = []store.Child{{Obj: child}}, true
			st.RecordEmitted(parent.Named(), &output, nil)
			output.Finish()
			session := newSolverSession(
				t,
				st,
				nil,
				Request{Changed: true, Roots: []manifest.NamedResource{child.Named()}},
			)
			_, retry := publishDecision(t, session, new(Admission{
				Needed: []manifest.NamedResource{parent.Named(), child.Named()},
			}), session.Snapshot().version())
			assert.Equal(t, retry, false)
			incoming := child.Clone()
			if tc.changed {
				incoming.Path = "changed"
			}
			var reads store.ReadSet
			reads.Init(st, manifest.NamedResource{}, nil)
			reads.RequireQualification(child.Named())
			defer reads.Close()
			request := PrepareRequest{Reads: &reads}
			if tc.incoming {
				request.Generation = []store.Child{{Obj: incoming}}
			}
			proposal, err := session.prepareTest(t.Context(), request)
			assert.NoError(t, err)
			defer proposal.Retire()
			evidence := proposal.preparation.closure.declarationEvidence(child.Named(), nil)
			assert.Equal(t, evidence.accepted, !tc.changed)
			assert.Equal(t, slices.Contains(proposal.Ordinary, parent.Named()), tc.changed)
		})
	}
}

func (f *countedAdmissionFacts) Occurrence(id manifest.NamedResource) (OccurrenceFacts, bool) {
	if f.occurrences != nil {
		f.occurrences[id]++
	}
	return f.census.Occurrence(id)
}

func (f *countedAdmissionFacts) SourceFacts(id manifest.NamedResource, reads *store.ReadSet) SourceFacts {
	if reads != nil && f.sources != nil {
		f.sources[id]++
	}
	return f.census.SourceFacts(id, reads)
}

func TestAdmission_FrozenCatalogSharedAcrossEmits(t *testing.T) {
	t.Parallel()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
	)
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
	st.AddObject(parent)
	session := newSolverSession(t, st, nil, Request{Roots: []manifest.NamedResource{parent.Named()}})
	evidence := session.facts.(*solverFacts)
	evidence.context.Frozen = true
	evidence.index.Records = make(map[manifest.NamedResource]manifest.DiscoveryRecord)
	evidence.occurrences = make(map[manifest.NamedResource]OccurrenceFacts)
	for i := range 64 {
		obj := &manifest.ConfigMap{Name: fmt.Sprintf("unrelated-%d", i), Namespace: "apps"}
		record := manifest.DiscoveryRecord{Declaration: obj}
		evidence.index.Records[obj.Named()] = record
		evidence.occurrences[obj.Named()] = OccurrenceFacts{
			Identity: obj.Named(), Authored: obj.Named(), Catalog: obj, CatalogKnown: true,
		}
	}
	facts := &countedAdmissionFacts{
		census: evidence, roots: map[manifest.NamedResource]int{},
		occurrences: map[manifest.NamedResource]int{}, sources: map[manifest.NamedResource]int{},
	}
	session.facts = facts
	_, retry := publishDecision(t, session, new(Admission{
		Needed: []manifest.NamedResource{parent.Named()}, Selected: []manifest.NamedResource{parent.Named()},
		Dirty: []manifest.NamedResource{parent.Named()}, Ordinary: []manifest.NamedResource{parent.Named()},
	}), session.Snapshot().version())
	assert.Equal(t, retry, false)
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	defer reads.Close()
	for i := range 4 {
		child := &manifest.Kustomization{Name: fmt.Sprintf("child-%d", i), Namespace: "apps"}
		proposal, err := session.prepareTest(t.Context(), PrepareRequest{
			Owner: parent.Named(), Reads: &reads, Generation: []store.Child{{Obj: child}},
		})
		assert.NoError(t, err)
		assert.Equal(t, facts.sources[manifest.BootstrapSourceID], 1)
		clear(facts.sources)
		_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
		assert.NoError(t, err)
		assert.Equal(t, committed, true)
	}
	closure := admissionClosure{session: session, facts: facts, catalog: session.catalog.Load()}
	for id := range evidence.index.Records {
		assert.Equal(t, len(closure.contentRecord(id).ContentRoots), 0)
		assert.Equal(t, facts.occurrences[id], 1)
	}
}

func TestAdmission_QualificationPromotionPreservesInputChange(t *testing.T) {
	t.Parallel()
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed_%t", changed), func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
			)
			source := &manifest.OCIRepository{Name: "chart", Namespace: "apps"}
			consumer := &manifest.HelmRelease{Name: "consumer", Namespace: "apps"}
			consumer.ChartRef = &helmv2.CrossNamespaceSourceReference{
				Kind: manifest.KindOCIRepository, Name: source.Name,
			}
			st.AddObject(source)
			st.AddObject(consumer)
			session := newSolverSession(t, st, nil, Request{Changed: true})
			_, retry := publishDecision(t, session, new(Admission{
				Needed: []manifest.NamedResource{source.Named(), consumer.Named()},
			}), session.Snapshot().version())
			assert.Equal(t, retry, false)
			update := &Admission{Ordinary: []manifest.NamedResource{source.Named()}}
			if changed {
				update.Dirty = []manifest.NamedResource{source.Named()}
			}
			_, retry = publishDecision(t, session, update, session.Snapshot().version())
			assert.Equal(t, retry, false)
			assert.Equal(t, session.Snapshot().Changed(source.Named()), true)
			proposal, err := session.prepareTest(
				t.Context(),
				PrepareRequest{Generation: []store.Child{{Obj: consumer}}},
			)
			assert.NoError(t, err)
			defer proposal.Retire()
			assert.Equal(t, slices.Contains(proposal.Selected, consumer.Named()), changed)
			assert.Equal(t, slices.Contains(proposal.Dirty, consumer.Named()), changed)
		})
	}
}

func TestAdmission_HistoryRefreshReleasesUnsupportedRouteDemand(t *testing.T) {
	t.Parallel()
	session := newPublicationSession(t)
	st := session.store
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}}
	st.SetArtifact(manifest.BootstrapSourceID, input)
	producer := &manifest.HelmRelease{Name: "generator", Namespace: "apps"}
	st.AddObject(producer)
	application := &manifest.EntryApplication{Source: manifest.BootstrapSourceID, Path: "entry"}
	previous := &AdmissionResult{
		Needed: []manifest.NamedResource{producer.Named()},
		entry:  &EntryRoute{Application: application},
	}
	var support store.ReadSet
	support.Init(st, manifest.BootstrapSourceID, nil)
	support.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
	defer support.Close()
	session.PublishEntry(&EntryRoute{
		Application: application, Producer: producer.Named(), Root: producer.Named(), Reads: &support, Bound: true,
	})
	proposal, err := session.refreshHistoryTest(
		t.Context(), previous, PrepareRequest{
			Invocation: true, Changes: detectChanges(t, nil, nil),
			HistoryOwners: map[manifest.NamedResource][]manifest.SourceEvidence{
				producer.Named(): {{Source: input.HistoryIdentity()}},
			},
		},
	)
	assert.NoError(t, err)
	defer proposal.Retire()
	assert.Equal(t, proposal.entrySupported(), true)
	assert.Equal(t, slices.Contains(proposal.Needed, producer.Named()), false)
}

func TestAdmission_EntrySourceRefreshPrecedesMaterialization(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"pending", "unchanged", "changed", "failed"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			input := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				Content:   "chart",
				FS:        fstest.MapFS{},
			}
			st.SetArtifact(manifest.BootstrapSourceID, input)
			source := &manifest.GitRepository{Name: "self", Namespace: "apps"}
			producer := &manifest.HelmRelease{Name: "producer", Namespace: "apps"}
			credentials := &manifest.Secret{Name: "credentials", Namespace: "apps"}
			for _, object := range []manifest.BaseManifest{source, producer, credentials} {
				st.AddObject(object)
			}
			var fetchReads store.ReadSet
			fetchReads.Init(st, source.Named(), nil)
			fetchReads.GetObject(credentials.Named())
			defer fetchReads.Close()
			st.SetArtifact(source.Named(), input.WithReads(&fetchReads))
			st.UpdateStatus(source.Named(), store.StatusInfo{Status: store.StatusReady})
			var guard store.ReadSet
			guard.Init(st, manifest.BootstrapSourceID, nil)
			guard.GetArtifact(source.Named(), store.ArtifactContent)
			defer guard.Close()
			replacement := *credentials
			replacement.Data = map[string]any{"token": "new"}
			st.AddObject(&replacement)
			assert.Equal(t, fetchReads.Valid(), false)
			switch state {
			case "unchanged", "changed":
				refreshed := *input
				if state == "changed" {
					refreshed.Content = "changed"
				}
				st.SetArtifact(source.Named(), &refreshed)
			case "failed":
				st.UpdateStatus(source.Named(), store.StatusInfo{Status: store.StatusFailed})
			}
			facts := &solverFacts{
				store: st, context: SourceContext{Root: root},
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					producer.Named(): {},
				}},
				occurrences: map[manifest.NamedResource]OccurrenceFacts{
					producer.Named(): applicationOccurrence(producer, root),
				},
			}
			closure := solverClosure(t, st, facts)
			closure.context = facts.context
			closure.proposal.reads = &closure.proposal.owned
			closure.proposal.reads.Init(st, manifest.NamedResource{}, nil)
			defer closure.proposal.reads.Close()
			closure.objects = closure.proposal.reads
			closure.proposal.entry = &EntryRoute{
				Application: &manifest.EntryApplication{Source: manifest.BootstrapSourceID, Path: "entry"},
				Producer:    producer.Named(), Reads: &guard,
			}
			closure.proposal.preparation = &Preparation{}
			if !closure.proposal.entrySupported() {
				assert.Equal(t, closure.acquireEntryPath(), true)
			}
			if state == "changed" || state == "failed" {
				assert.FatalIf(t, len(closure.proposal.demands) != 1, "expected one entry qualification demand")
				demand := &closure.proposal.demands[0]
				assert.Equal(t, demand.Root, "entry")
				assert.Equal(t, demand.Source, manifest.BootstrapSourceID)
			} else {
				assert.Equal(t, len(closure.proposal.demands), 0)
			}
			assert.Equal(t, closure.role(producer.Named()).needed, false)
			assert.Equal(t, closure.role(source.Named()).needed, state == "pending")
			assert.Equal(t, closure.role(source.Named()).ordinary, state == "pending")
		})
	}
}

func TestAdmission_DocumentComparisonSkipsMembershipCapture(t *testing.T) {
	t.Parallel()
	st := store.New()
	session := newSolverSession(t, st, nil, Request{Changed: true})
	facts := session.facts.(*solverFacts)
	object := &manifest.ConfigMap{Name: "built", Namespace: "apps"}
	child := store.Child{Obj: object, Doc: map[string]any{"data": map[string]any{"value": "built"}}}
	facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{
		object.Named(): {Builder: "parent/kustomization.yaml", Declaration: object},
	}
	facts.roots = map[manifest.NamedResource]RootEvidence{object.Named(): {BuiltChild: child, BuiltCurrent: true}}
	counted := &countedAdmissionFacts{census: facts, roots: map[manifest.NamedResource]int{}}
	closure := solverClosure(t, st, facts)
	closure.facts = counted
	prepared := closure.preparedObject(object.Named())
	assert.Equal(t, prepared.Obj, child.Obj)
	assert.Diff(t, prepared.Doc, child.Doc)
	assert.Equal(t, len(counted.roots), 0)
}

func TestAdmission_ComparePreparedPackageDeclaration(t *testing.T) {
	t.Parallel()
	st := store.New()
	raw := &manifest.OCIRepository{Name: "chart", Namespace: "apps"}
	id := raw.Named()
	prepared := &manifest.OCIRepository{
		Name: raw.Name, Namespace: raw.Namespace, Labels: map[string]string{"team": "apps"},
	}
	parent := (&manifest.Kustomization{Name: "parent", Namespace: raw.Namespace}).Named()
	record := manifest.DiscoveryRecord{
		Authored: id, Builder: "parent/kustomization.yaml", File: "parent/chart.yaml",
		Declaration: prepared, BuilderOwner: parent, Parent: parent,
		Productions: []manifest.Production{{Owner: parent, Authored: id, Source: manifest.BootstrapSourceID}},
	}
	facts := &solverFacts{
		store:      st,
		index:      manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: record}},
		candidates: map[manifest.NamedResource]store.Child{id: {Obj: prepared}},
	}
	st.SetDiscoveryIndex(&facts.index)
	st.AddObject(raw)
	assert.Equal(t, st.GetObject(id), manifest.BaseManifest(raw))
	assert.Equal(t, st.GetDeclaration(id), nil)
	closure := solverClosure(t, st, facts)
	object, _, _ := closure.prepareInitialIdentity(id)
	assert.Equal(t, object, manifest.BaseManifest(prepared))

	closure.generation = []store.Child{{Obj: raw}}
	closure.captureIncoming()
	object, _, _ = closure.prepareInitialIdentity(id)
	assert.Equal(t, object, manifest.BaseManifest(raw))
}

func TestAdmission_CatalogUsesIndexedRecord(t *testing.T) {
	t.Parallel()
	for _, indexedRoots := range []bool{false, true} {
		t.Run(fmt.Sprintf("indexed_roots_%t", indexedRoots), func(t *testing.T) {
			t.Parallel()
			session := newSolverSession(t, store.New(), nil, Request{Changed: true})
			facts := session.facts.(*solverFacts)
			object := &manifest.Kustomization{Name: "producer", Namespace: "apps", Path: "./derived"}
			id := object.Named()
			record := manifest.DiscoveryRecord{Declaration: object, Builder: "package"}
			want := map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"derived"}}
			if indexedRoots {
				want = map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"indexed"}}
				record.ContentRoots = want
			}
			facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{id: record}
			facts.occurrences = map[manifest.NamedResource]OccurrenceFacts{id: {
				Identity: id, Authored: id, CatalogKnown: true, Roots: []string{"derived"},
			}}
			facts.candidates = map[manifest.NamedResource]store.Child{id: {Obj: object}}
			counted := &countedAdmissionFacts{census: facts, occurrences: map[manifest.NamedResource]int{}}
			closure := admissionClosure{session: session, facts: counted}
			assert.Diff(t, closure.contentRecord(id).ContentRoots, want)
			assert.Equal(t, counted.occurrences[id], 0)
			assert.Equal(t, closure.preparedObject(id).Obj, manifest.BaseManifest(object))
			assert.Equal(t, counted.occurrences[id], 0)
			assert.Equal(t, closure.catalogWitness(id), manifest.BaseManifest(object))
			closure.catalog = session.catalogSnapshot(nil)
			assert.Equal(t, closure.catalogObject(id), manifest.BaseManifest(object))
			assert.Diff(t, closure.contentRecord(id).ContentRoots, want)
		})
	}
}

//nolint:gocritic // The fixture implements the census method exactly.
func (f *countedAdmissionFacts) OccurrenceRoots(id manifest.NamedResource) (manifest.NamedResource, []string) {
	if f.rootPaths != nil {
		f.rootPaths[id]++
	}
	return f.census.OccurrenceRoots(id)
}

func TestAdmission_RecordProjectsOnlyConsumedContentRoots(t *testing.T) {
	t.Parallel()
	for _, use := range []string{"chart", "artifact"} {
		t.Run(use, func(t *testing.T) {
			t.Parallel()
			source := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Name:      "first",
				Namespace: "apps",
			}
			other := source
			other.Name = "second"
			var obj manifest.BaseManifest = &manifest.HelmRelease{
				Name: "consumer", Namespace: "apps",
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: source.Kind, Name: source.Name},
			}
			if use == "artifact" {
				obj = &manifest.RawObject{
					APIVersion: watcherv1.GroupVersion.String(),
					Kind:       watcherv1.ArtifactGeneratorKind,
					Name:       "consumer",
					Namespace:  "apps",
					Spec: map[string]any{"sources": []any{
						map[string]any{"kind": source.Kind, "name": source.Name},
						map[string]any{"kind": other.Kind, "name": other.Name},
					}},
				}
			}
			st := store.New()
			c := solverClosure(t, st, &solverFacts{store: st})
			c.generation = []store.Child{{Obj: obj}}
			c.states[obj.Named()] = admissionState{incoming: 1}
			record := manifest.DiscoveryRecord{Refs: []manifest.NamedResource{other}}
			assert.Equal(t, c.objectSource(c.object(obj.Named()), &record), source)
			assert.Equal(t, c.objectSource(obj, &record), source)
			assert.Equal(t, c.objectSource(nil, &record), other)
			assert.Equal(t, c.objectSource(c.object(manifest.NamedResource{}), &record), other)
		})
	}

	st := store.New()
	id := (&manifest.Kustomization{Name: "child", Namespace: "apps"}).Named()
	parent := (&manifest.Kustomization{Name: "parent", Namespace: "apps"}).Named()
	source := (&manifest.GitRepository{Name: "declared", Namespace: "apps"}).Named()
	facts := &solverFacts{store: st, occurrences: map[manifest.NamedResource]OccurrenceFacts{
		id: {Identity: id, Authored: id, CatalogKnown: true, Source: source, Roots: []string{"apps/red"}},
	}}
	facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{id: {Parent: parent}}
	c := solverClosure(t, st, facts)
	counted := &countedAdmissionFacts{census: facts, rootPaths: map[manifest.NamedResource]int{}}
	c.facts = counted
	assert.Equal(t, c.record(id).Parent, parent)
	assert.Equal(t, counted.rootPaths[id], 0)
	record := c.contentRecord(id)
	assert.Equal(t, record.Parent, parent)
	assert.Diff(t, record.ContentRoots[source], []string{"apps/red"})
	assert.Equal(t, counted.rootPaths[id], 1)
	assert.Diff(t, slices.Collect(c.sources(id)), []manifest.NamedResource{source})
	c.accepted = map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord{
		parent: {id: {ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"apps/blue"}}}},
	}
	assert.Diff(t, slices.SortedFunc(c.sources(id), manifest.NamedResource.Compare),
		[]manifest.NamedResource{source, manifest.BootstrapSourceID})
	assert.Equal(t, counted.rootPaths[id], 3)
	c.generation = []store.Child{{Obj: &manifest.Kustomization{Name: "child", Namespace: "apps"}}}
	c.states[id] = admissionState{incoming: 1}
	assert.Diff(t, slices.Collect(c.sources(id)), []manifest.NamedResource{manifest.BootstrapSourceID})
	assert.Equal(t, counted.rootPaths[id], 3)
}

func TestDecision_ReadinessDemand(t *testing.T) {
	t.Parallel()
	id := testutil.KustomizationID("apps", "candidate")
	for _, changed := range []bool{false, true} {
		name := "full"
		if changed {
			name = "changed"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, err := New(
				store.New(),
				&publicationFacts{},
				Request{Changed: changed, Roots: []manifest.NamedResource{id}},
			)
			assert.NoError(t, err)
			reader := testutil.KustomizationID("apps", "reader")
			decision, included := session.Snapshot().include(&Admission{
				Ordinary: []manifest.NamedResource{reader},
				ordering: map[manifest.NamedResource][]store.OrderingEdge{reader: {{Target: id}}},
			}, true)
			assert.Diff(t, included, []manifest.NamedResource{id, reader})
			assert.Equal(t, decision.Reconcile(id), !changed)
			assert.Equal(t, decision.ReadinessDemand(id), true)
			assert.Equal(t, decision.OrdinaryDemand(id), false)
			assert.Equal(t, decision.Output(id), false)
			assert.Equal(t, decision.reportsFailure(id), false)

			want := store.DemandReadiness
			if changed {
				want = 0
			}
			assert.Equal(t, decision.demand(id), want)
			assert.Equal(t, decision.demand(id).AuthorizesController(), !changed)
			assert.Equal(t, decision.EvaluationOnly(id), changed)
			assert.Equal(t, (admissionRole{readiness: true}).evaluationOnly(changed), changed)
			assert.Equal(t, decision.ProjectsOrdering(reader), false)
			assert.Equal(t, decision.ProjectsOrdering(testutil.KustomizationID("apps", "unrequested")), changed)
			combined, _ := decision.include(&Admission{Ordinary: []manifest.NamedResource{id}}, true)
			assert.Equal(t, combined.ReadinessDemand(id), true)
			assert.Equal(t, combined.OrdinaryDemand(id), true)
			assert.Equal(t, combined.EvaluationOnly(id), false)
			assert.Equal(t, (admissionRole{readiness: true, ordinary: true}).evaluationOnly(changed), false)
			assert.Equal(t, combined.demand(id), store.DemandReadiness|store.DemandOrdinary)
			assert.Equal(t, combined.demand(id).AuthorizesController(), true)
			withdrawal := &Admission{ordering: map[manifest.NamedResource][]store.OrderingEdge{reader: nil}}
			withdrawn, _ := combined.include(withdrawal, true)
			assert.Equal(t, withdrawn.ReadinessDemand(id), false)
			assert.Equal(t, withdrawn.OrdinaryDemand(id), true)
			assert.Equal(t, withdrawn.EvaluationOnly(id), false)
			assert.Equal(t, withdrawn.demand(id), store.DemandOrdinary)

			producer, _ := session.Snapshot().include(&Admission{
				Ordinary: []manifest.NamedResource{id, reader},
				ordering: map[manifest.NamedResource][]store.OrderingEdge{reader: {{Target: id}}},
			}, true)
			assert.Equal(t, producer.Changed(id), false)
			materialized, dispatched := producer.include(&Admission{materializers: []manifest.NamedResource{id}}, true)
			assert.Diff(t, dispatched, []manifest.NamedResource{id})
			assert.Equal(t, materialized.Changed(id), true)
			assert.Equal(t, materialized.ReadinessDemand(id), true)
			assert.Equal(t, materialized.OrdinaryDemand(id), true)
			assert.Equal(t, materialized.Output(id), false)
			direct, _ := materialized.include(&Admission{
				Dirty: []manifest.NamedResource{id}, materializers: []manifest.NamedResource{id},
			}, true)
			assert.Equal(t, direct.roles(id)&(dirty|promoted), dirty)

			next, _ := decision.include(&Admission{Fatal: []manifest.NamedResource{id}}, true)
			assert.Equal(t, next.reportsFailure(id), true)
			assert.Equal(t, next.Output(id), false)
		})
	}
}
