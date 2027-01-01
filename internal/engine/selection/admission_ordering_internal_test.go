package selection

import (
	"slices"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_OrderingOperandAuthority(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, operand, readyExpr string
		qualification, needOwner bool
	}{
		{name: "incoming", operand: "incoming", readyExpr: "dep.spec.path == './target'"},
		{name: "stored", operand: "stored", readyExpr: "dep.spec.path == './target'"},
		{name: "indexed expression", operand: "indexed", readyExpr: "dep.spec.path == './target'", needOwner: true},
		{name: "indexed qualification", operand: "indexed", qualification: true, needOwner: true},
		{name: "indexed ordinary", operand: "indexed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			owner := testutil.KustomizationID("apps", "owner")
			target := &manifest.Kustomization{Name: "target", Namespace: "apps", Path: "stored"}
			reader := &manifest.Kustomization{
				Name:      "reader",
				Namespace: "apps",
				DependsOn: []kustomizev1.DependencyReference{
					{Name: target.Name, ReadyExpr: tc.readyExpr},
				},
			}
			st.AddObject(reader)
			id := target.Named()
			facts := &solverFacts{store: st, index: manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: {Parent: owner, File: "target.yaml"}},
			}, occurrences: map[manifest.NamedResource]OccurrenceFacts{id: {
				Identity: id, Authored: id, CatalogKnown: true, Declaration: OccurrenceID{File: "target.yaml"},
			}}}
			c := solverClosure(t, st, facts)
			if tc.operand != "indexed" {
				st.AddObject(target)
			}
			expected := manifest.BaseManifest(target)
			switch tc.operand {
			case "incoming":
				earlier, incoming := target.Clone(), target.Clone()
				earlier.Path, incoming.Path = "prepared", "./target"
				c.children = map[manifest.NamedResource]store.Child{id: {Obj: earlier}}
				c.generation = []store.Child{{Obj: incoming}}
				c.captureIncoming()
				expected = incoming
			case "indexed":
				expected = nil
			}
			c.add(reader.Named(), admissionRole{needed: true, ordinary: !tc.qualification})
			assert.NoError(t, c.walkReferences(reader.Named(), reader, reader, c.materializers))
			object, _ := c.orderingDeclaration(id)
			assert.Equal(t, object, expected)
			assert.Equal(t, c.role(id).readiness, true)
			assert.Equal(t, c.role(owner).ordinary, tc.needOwner)
		})
	}
}

func TestAdmission_PreparedOrderingOperand(t *testing.T) {
	t.Parallel()
	target := &manifest.Kustomization{Name: "target", Namespace: "apps", Path: "./target"}
	reader := &manifest.Kustomization{
		Name: "reader", Namespace: target.Namespace,
		DependsOn: []kustomizev1.DependencyReference{{Name: target.Name}},
	}
	id := target.Named()
	for _, tc := range []struct {
		name          string
		first, second manifest.NamedResource
	}{
		{name: "reader first", first: reader.Named(), second: id},
		{name: "target first", first: id, second: reader.Named()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.AddObject(reader)
			c := solverClosure(t, st, &solverFacts{
				store: st,
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					id: {Builder: "apps/kustomization.yaml"},
				}},
				roots: map[manifest.NamedResource]RootEvidence{
					id: {BuiltCurrent: true, BuiltChild: store.Child{Obj: target}},
				},
			})
			c.add(tc.first, admissionRole{readiness: true})
			c.add(tc.second, admissionRole{readiness: true})
			assert.NoError(t, c.walk(t.Context(), c.materializers))
			assert.Equal(t, c.children[id].Obj, manifest.BaseManifest(target))
			assert.Equal(t, c.role(id).needed, false)
		})
	}
}

func TestFinishAdmission_WithdrawsOrdering(t *testing.T) {
	t.Parallel()
	session := newPublicationSession(t)
	reader := testutil.KustomizationID("apps", "reader")
	producer := testutil.KustomizationID("apps", "producer")
	_, retry := publishDecision(t, session, &Admission{
		Ordinary: []manifest.NamedResource{reader},
		ordering: map[manifest.NamedResource][]store.OrderingEdge{reader: {{Target: producer}}},
	}, session.Snapshot().version())
	assert.FatalIf(t, retry, "initial ordering publication did not commit")
	before := session.Snapshot()
	assert.FatalIf(t, !before.HasOrderingFor(reader), "initial reader ordering edge is missing")
	assert.FatalIf(t, !before.ReadinessDemand(producer), "initial producer readiness demand is missing")

	var reads store.ReadSet
	reads.Init(session.store, reader, nil)
	defer reads.Retire()
	reads.AssessOrdering()
	proposal := publicationProposal(session, &Admission{Request: PrepareRequest{Reads: &reads}}, before.version())
	closure := &proposal.preparation.closure
	closure.decision, closure.proposal = before, proposal
	finished, err := closure.finishAdmission(t.Context(), nil)
	assert.NoError(t, err)
	_, committed, err := session.publishProposal(t.Context(), finished, Execution)
	assert.NoError(t, err)
	assert.FatalIf(t, !committed, "withdrawal publication did not commit")
	after := session.Snapshot()
	assert.ErrorIf(t, after.HasOrderingFor(reader), "reader ordering edge remained after an empty admission assessment")
	assert.ErrorIf(
		t,
		after.ReadinessDemand(producer),
		"producer readiness demand remained after an empty admission assessment",
	)
}

//nolint:paralleltest,tparallel // Subtests must prime, reuse, and withdraw ordering in one preparation.
func TestAdmission_ReusesAcceptedOrdering(t *testing.T) {
	t.Parallel()
	session := newPublicationSession(t)
	reader := testutil.KustomizationID("apps", "reader")
	producer := testutil.KustomizationID("apps", "producer")
	edge := store.OrderingEdge{Target: producer}
	_, retry := publishDecision(t, session, &Admission{
		Ordinary: []manifest.NamedResource{reader},
		ordering: map[manifest.NamedResource][]store.OrderingEdge{reader: {edge}},
	}, session.Snapshot().version())
	assert.FatalIf(t, retry, "initial ordering publication did not commit")

	var preparation *Preparation
	defer func() { preparation.Retire() }()
	for _, tc := range []struct {
		name  string
		edges bool
		reuse bool
	}{
		{name: "prime", edges: true},
		{name: "matching", edges: true, reuse: true},
		{name: "withdrawn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads store.ReadSet
			reads.Init(session.store, reader, nil)
			defer reads.Retire()
			reads.AssessOrdering()
			if tc.edges {
				reads.RequireOrdering(&edge)
			}
			proposal, err := session.Prepare(t.Context(), PrepareRequest{Reads: &reads, Preparation: &preparation})
			assert.NoError(t, err)
			assert.Equal(t, proposal.reused, tc.reuse)
			_, committed, err := session.publishProposal(t.Context(), proposal, Execution)
			assert.NoError(t, err)
			assert.Equal(t, committed, true)
			assert.Equal(t, session.Snapshot().ReadinessDemand(producer), tc.edges)
		})
	}
}

func TestCaptureOrdering_WithdrawsIndexedOrdering(t *testing.T) {
	t.Parallel()
	reader := testutil.KustomizationID("apps", "reader")
	producer := testutil.KustomizationID("apps", "producer")
	withGate := &manifest.Kustomization{
		Name:      reader.Name,
		Namespace: reader.Namespace,
		DependsOn: []kustomizev1.DependencyReference{{Name: producer.Name}},
	}
	withoutGate := *withGate
	withoutGate.DependsOn = nil
	st := store.New()
	facts := &solverFacts{store: st, occurrences: map[manifest.NamedResource]OccurrenceFacts{}}
	closure := solverClosure(t, st, facts)
	closure.states[reader] = admissionState{role: admissionRole{ordinary: true}}
	root := t.TempDir()
	for _, step := range []struct {
		object     *manifest.Kustomization
		generation string
		ordered    bool
	}{
		{object: withGate, generation: "with-gate", ordered: true},
		{object: &withoutGate, generation: "without-gate"},
	} {
		input := &store.SourceArtifact{LocalPath: root, Content: step.generation}
		st.SetArtifact(manifest.BootstrapSourceID, input)
		facts.occurrences[reader] = OccurrenceFacts{
			Identity: reader, Authored: reader, CatalogKnown: true, Mounted: input, Parsed: step.object,
			Declaration: OccurrenceID{Source: root, File: "reader.yaml"},
		}
		occurrence, known := closure.catalogOccurrence(reader)
		assert.FatalIf(t, !known, "reader declaration is missing from the index")
		assert.FatalIf(t, st.GetDeclaration(reader) != nil, "reader must be an index-only declaration")
		closure.decision = closure.session.Snapshot()
		proposal := publicationProposal(closure.session, &Admission{
			Ordinary: []manifest.NamedResource{reader},
		}, closure.decision.version())
		closure.proposal = proposal
		declaration := closure.indexedOrderingDeclaration(t.Context(), manifest.NamedResource{}, &occurrence)
		assert.FatalIf(t, declaration.object != step.object, "effective indexed declaration is stale")
		proposal.orderingDeclarations = map[manifest.NamedResource]orderingDeclaration{reader: declaration}
		assert.NoError(t, closure.walkReferences(reader, nil, nil, nil))
		_, committed, err := closure.session.publishProposal(t.Context(), proposal, Execution)
		assert.NoError(t, err)
		assert.FatalIf(t, !committed, "indexed ordering publication did not commit")
		snapshot := closure.session.Snapshot()
		assert.ErrorIf(
			t,
			snapshot.HasOrderingFor(reader) != step.ordered,
			"reader ordering edge, want %t",
			step.ordered,
		)
		assert.ErrorIf(
			t,
			snapshot.ReadinessDemand(producer) != step.ordered,
			"producer readiness demand, want %t",
			step.ordered,
		)
	}

	t.Run("incoming overrides stored", func(t *testing.T) {
		t.Parallel()
		st := store.New()
		st.AddDeclaration(store.Declaration{Obj: withGate, Role: store.SuppliedDeclaration})
		assert.Equal(t, st.GetDeclaration(reader), manifest.BaseManifest(withGate))

		incomingTarget := testutil.KustomizationID("apps", "incoming-target")
		incoming := *withGate
		incoming.DependsOn = []kustomizev1.DependencyReference{{Name: incomingTarget.Name}}
		closure := solverClosure(t, st, &solverFacts{store: st})
		closure.generation = []store.Child{{Obj: &incoming}}
		closure.states[reader] = admissionState{incoming: 1, role: admissionRole{readiness: true}}
		closure.proposal.ordering = map[manifest.NamedResource][]store.OrderingEdge{
			reader: {{Target: producer}},
		}
		assert.NoError(t, closure.walkOrderingObject(t.Context(), reader, nil))
		assert.Equal(t, closure.role(producer).readiness, false)
		assert.Equal(t, closure.role(incomingTarget).readiness, true)
		assert.Diff(t, closure.proposal.ordering[reader], []store.OrderingEdge{{Target: incomingTarget}})
	})
}

func TestAdmission_UnrestrictedReadinessTraversal(t *testing.T) {
	t.Parallel()
	st := store.New()
	target := testutil.KustomizationID("apps", "prerequisite")
	reader := &manifest.Kustomization{
		Name: "reader", Namespace: target.Namespace,
		DependsOn: []kustomizev1.DependencyReference{{Name: target.Name}},
	}
	st.AddDeclaration(store.Declaration{Obj: reader, Role: store.SuppliedDeclaration})
	session, err := New(st, &solverFacts{store: st}, Request{})
	assert.NoError(t, err)

	var reads store.ReadSet
	reads.Init(st, manifest.NamedResource{}, nil)
	defer reads.Retire()
	reads.RequireOrdering(&store.OrderingEdge{Target: reader.Named()})
	result, committed, err := session.admitTest(t.Context(), AdmissionOptions{
		Request: PrepareRequest{Reads: &reads}, Stage: Construction,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, slices.Contains(result.Needed, target), true)
}

func TestCaptureLookupOrdering_AssessedReaderOverridesIndex(t *testing.T) {
	t.Parallel()
	st := store.New()
	reader := &manifest.Kustomization{
		Name: "reader", Namespace: "apps",
		DependsOn: []kustomizev1.DependencyReference{{Name: "old"}},
	}
	id := reader.Named()
	facts := &solverFacts{
		store: st,
		index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			id: {File: "reader.yaml"},
		}},
		occurrences: map[manifest.NamedResource]OccurrenceFacts{
			id: {Identity: id, Catalog: reader},
		},
	}
	session, err := New(st, facts, Request{})
	assert.NoError(t, err)
	capture := func() []store.OrderingEdge {
		var reads store.ReadSet
		reads.Init(st, manifest.NamedResource{}, nil)
		defer reads.Retire()
		session.CaptureLookupOrdering(&reads, func(manifest.NamedResource) bool { return true })
		return slices.Collect(reads.Ordering())
	}
	assert.Diff(t, capture(), []store.OrderingEdge{{Target: testutil.KustomizationID("apps", "old")}})

	replacement := *reader
	replacement.DependsOn = nil
	_, committed, err := session.admitTest(t.Context(), AdmissionOptions{
		Request: PrepareRequest{Generation: []store.Child{{Obj: &replacement}}},
		Stage:   Construction,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Equal(t, len(capture()), 0)
}
