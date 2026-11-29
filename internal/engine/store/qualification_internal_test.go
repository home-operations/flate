package store

import (
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReadSet_QualificationSettlementDemand(t *testing.T) {
	t.Parallel()
	st := New()
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	input := &manifest.ConfigMap{Name: "content", Namespace: "apps", Data: map[string]any{"value": "same"}}
	st.AddObject(producer)
	st.AddObject(input)
	st.SetIncluded(producer.Named(), true, 0)
	var settled ReadSet
	settled.Init(st, producer.Named(), nil)
	defer settled.Close()
	settled.GetObject(input.Named())
	assert.Equal(t, settled.ControllerDemand(producer.Named()), false)
	settled.Accept(AssessmentQualificationSettled)
	var frontier ReadSet
	frontier.Init(st, ownerID("frontier"), nil)
	defer frontier.Retire()
	assert.Equal(t, frontier.QualificationSettled(producer.Named()), true)
	assert.Equal(t, frontier.Valid(), true)
	var rendered ReadSet
	rendered.Init(st, producer.Named(), nil)
	defer rendered.Close()
	rendered.GetObject(producer.Named())
	var late ReadSet
	late.Init(st, producer.Named(), nil)
	defer late.Close()
	late.GetObject(producer.Named())
	st.SetIncluded(producer.Named(), true, DemandOrdinary)
	assert.Equal(t, rendered.Valid(), true)
	assert.Equal(t, settled.Valid(), false)
	assert.Equal(t, frontier.Valid(), false)
	for range st.Sweep() {
	}
	assert.Equal(t, late.Valid(), true)
	assert.Equal(t, late.ControllerDemand(producer.Named()), false)
	assert.Equal(t, late.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{late.ID()})
	var fresh ReadSet
	fresh.Init(st, producer.Named(), nil)
	defer fresh.Retire()
	assert.Equal(t, fresh.QualificationSettled(producer.Named()), false)
	assert.Equal(t, fresh.ControllerDemand(producer.Named()), true)
	assert.Equal(t, st.GetArtifact(producer.Named(), ArtifactContent), Artifact(nil))
	_, known := st.GetStatus(producer.Named())
	assert.Equal(t, known, false)
}

func TestReadSet_QualificationPurpose(t *testing.T) {
	t.Parallel()
	for _, demand := range []string{"qualification", "data", "readiness", "materializer"} {
		t.Run(demand, func(t *testing.T) {
			t.Parallel()
			st := New()
			id := ownerID("producer")
			var reads ReadSet
			reads.Init(st, ownerID("consumer"), nil)
			defer reads.Close()
			reads.RequireQualification(id)
			switch demand {
			case "data":
				reads.RequireData(id)
			case "readiness":
				reads.Require(manifest.DependencyRef{NamedResource: id})
			case "materializer":
				reads.RequireMaterializer(id)
			}
			reads.RequireQualification(id)
			assert.Diff(
				t,
				maps.Collect(reads.Required()),
				map[manifest.NamedResource]bool{id: demand == "qualification"},
			)
		})
	}
}

func TestReadSet_QualificationRejectsStaleCapture(t *testing.T) {
	t.Parallel()
	st := New()
	producer := &manifest.ResourceSet{Name: "producer", Namespace: "apps"}
	input := &manifest.ConfigMap{Name: "content", Namespace: "apps", Data: map[string]any{"value": "same"}}
	st.AddObject(producer)
	st.AddObject(input)
	st.SetIncluded(producer.Named(), true, 0)
	var settled ReadSet
	settled.Init(st, producer.Named(), nil)
	defer settled.Close()
	settled.GetObject(input.Named())
	settled.ControllerDemand(producer.Named())
	settled.Accept(AssessmentQualificationSettled)
	st.AddObject(
		&manifest.ConfigMap{Name: input.Name, Namespace: input.Namespace, Data: map[string]any{"value": "replaced"}},
	)
	st.AddObject(input)
	var frontier ReadSet
	frontier.Init(st, ownerID("frontier"), nil)
	defer frontier.Close()
	assert.Equal(t, settled.Valid(), false)
	assert.Equal(t, frontier.Matches(&settled), true)
	assert.Equal(t, frontier.QualificationSettled(producer.Named()), false)
}

func TestReadSet_ReadinessDemandRetiresAssessment(t *testing.T) {
	t.Parallel()
	st := New()
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	id := producer.Named()
	st.AddObject(producer)
	var unrestricted ReadSet
	unrestricted.Init(st, id, nil)
	defer unrestricted.Close()
	assert.Equal(t, unrestricted.ControllerDemand(id), true)
	assert.Equal(t, unrestricted.Valid(), true)

	st.SetIncluded(id, true, 0)
	assert.Equal(t, unrestricted.Valid(), false)

	var screened, dispatch ReadSet
	screened.Init(st, id, nil)
	defer screened.Close()
	dispatch.Init(st, id, nil)
	defer dispatch.Close()
	assert.Equal(t, screened.ControllerDemand(id), false)
	assert.Equal(t, dispatch.GetDeclaration(id), manifest.BaseManifest(producer))
	screened.Accept(AssessmentQualificationSettled)
	st.SetIncluded(id, true, DemandReadiness)
	assert.Equal(t, screened.Valid(), false)
	assert.Equal(t, dispatch.Valid(), true)

	var ready ReadSet
	ready.Init(st, id, nil)
	defer ready.Close()
	assert.Equal(t, ready.ReadinessDemand(id), true)
	assert.Equal(t, ready.ControllerDemand(id), true)
	assert.Equal(t, ready.Matches(&dispatch), true)
	ready.Accept(AssessmentReused)
	st.SetIncluded(id, true, DemandOrdinary|DemandReadiness)
	assert.Equal(t, ready.Valid(), false)

	var rendered ReadSet
	rendered.Init(st, id, nil)
	defer rendered.Close()
	assert.Equal(t, rendered.ReadinessDemand(id), true)
	st.SetIncluded(id, true, DemandOrdinary)
	assert.Equal(t, rendered.Valid(), false)
	var fresh ReadSet
	fresh.Init(st, id, nil)
	defer fresh.Close()
	assert.Equal(t, fresh.ControllerDemand(id), true)
	assert.Equal(t, fresh.ReadinessDemand(id), false)
	assert.Equal(t, fresh.Matches(&rendered), false)
}

func TestStore_SetIncluded_ResetsProjectedReadiness(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"direct", "withdrawn", "failed"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := New()
			producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			id := producer.Named()
			st.AddObject(producer)
			st.SetIncluded(id, true, 0)
			var evaluated ReadSet
			evaluated.Init(st, id, nil)
			defer evaluated.Close()
			assert.Equal(t, evaluated.ControllerDemand(id), false)
			evaluated.AcceptReadiness(nil, true)
			status, _ := st.GetStatus(id)
			assert.Equal(t, status.Status, StatusReady)

			if name != "direct" {
				var failure error
				if name == "withdrawn" {
					st.SetIncluded(id, false, 0)
				} else {
					failure = &manifest.DependencyFailedError{Parent: id}
				}
				var settled ReadSet
				settled.Init(st, id, nil)
				defer settled.Close()
				assert.Equal(t, settled.ControllerDemand(id), false)
				settled.AcceptReadiness(failure, false)
				_, observation := st.Snapshot(id, true)
				if failure != nil {
					assert.Equal(t, observation.Status, StatusFailed)
					assert.Diff(t, observation.Conditions, []Condition{
						readyCondition(StatusFailed, "", failure.Error()),
					})
				} else {
					assert.Equal(t, observation.Status, StatusReady)
				}
			}
			st.SetIncluded(id, true, DemandOrdinary)
			status, _ = st.GetStatus(id)
			assert.Equal(t, status.Status, StatusPending)
		})
	}
}

func TestReadSet_AcceptReadiness_FailureLifetime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want Status
	}{
		{name: "recover", want: StatusReady},
		{name: "withdraw", want: StatusPending},
		{name: "promote", want: StatusPending},
		{name: "ordinary-failure", want: StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := New()
			producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
			id := producer.Named()
			leaf := ownerID("missing")
			st.AddObject(producer)
			st.SetIncluded(id, true, 0)
			st.UpdateStatus(id, StatusInfo{Status: StatusPending})
			var events []StatusInfo
			defer st.AddListener(EventStatusUpdated, func(_ manifest.NamedResource, payload any) {
				events = append(events, payload.(StatusInfo))
			}, false)()

			var evaluated, settled ReadSet
			evaluated.Init(st, id, nil)
			defer evaluated.Close()
			assert.Equal(t, evaluated.ControllerDemand(id), false)
			failure := &manifest.DependencyFailedError{Parent: id, Failed: []manifest.NamedResource{leaf}}
			evaluated.AcceptReadiness(failure, false)
			_, before := st.Snapshot(id, true)
			assert.Equal(t, before.Status, StatusFailed)
			assert.Diff(t, before.Conditions, []Condition{readyCondition(StatusFailed, "", failure.Error())})
			assert.Diff(t, before.BlockedBy(), []manifest.NamedResource{leaf})
			assert.Equal(t, len(events), 1)
			if tc.name == "ordinary-failure" {
				st.UpdateStatus(id, before.StatusInfo)
				assert.Equal(t, len(events), 1)
			}

			switch tc.name {
			case "promote":
				st.SetIncluded(id, true, DemandOrdinary)
			default:
				settled.Init(st, id, nil)
				defer settled.Close()
				settled.AcceptReadiness(nil, tc.name == "recover")
			}
			info, _ := st.GetStatus(id)
			assert.Equal(t, info.Status, tc.want)
			if tc.name == "ordinary-failure" {
				st.SetIncluded(id, true, DemandOrdinary)
				after, _ := st.GetStatus(id)
				assert.Diff(t, after.BlockedBy(), []manifest.NamedResource{leaf})
				assert.Equal(t, after.Status, StatusFailed)
				assert.Equal(t, len(events), 1)
			} else {
				assert.Equal(t, len(events), 2)
			}
		})
	}
}

func TestReadSet_IndexedReadinessDemandWithdrawal(t *testing.T) {
	t.Parallel()
	st := New()
	reader := &manifest.Kustomization{Name: "indexed", Namespace: "apps"}
	id := reader.Named()
	leaf := (&manifest.Kustomization{Name: "leaf", Namespace: "apps"}).Named()
	st.SetIncluded(id, true, 0)
	st.SetIncluded(leaf, true, DemandReadiness)
	var absence, before, unrelated ReadSet
	absence.Init(st, leaf, nil)
	defer absence.Close()
	before.Init(st, id, nil)
	defer before.Close()
	unrelated.Init(st, leaf, nil)
	defer unrelated.Close()
	assert.Equal(t, absence.GetDeclaration(id), nil)
	assert.Equal(t, before.ControllerDemand(id), false)
	assert.Equal(t, unrelated.ReadinessDemand(leaf), true)
	assert.Equal(t, st.shardFor(id), st.shardFor(leaf))

	st.SetIncluded(id, true, DemandReadiness)
	assert.Equal(t, absence.Valid(), true)
	assert.Equal(t, before.Valid(), false)
	assert.Equal(t, unrelated.Valid(), true)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{id})

	st.SetIncluded(id, true, 0, InclusionEvidence{IndexedChanged: true})
	var assessed ReadSet
	assessed.Init(st, id, nil)
	defer assessed.Close()
	assert.Equal(t, assessed.ControllerDemand(id), false)
	assessed.AcceptReadiness(&manifest.DependencyFailedError{
		Parent: id, Failed: []manifest.NamedResource{leaf},
		Reasons: map[manifest.NamedResource]manifest.DiagnosticReason{leaf: {
			Subject: manifest.DiagnosticFor(leaf, nil), Message: "dependency not found",
		}},
	}, false)
	ids := slices.Values([]manifest.NamedResource{id})
	failed := st.FailedResources()
	st.ReadinessFailures(ids, failed)
	assert.Diff(t, failed[id].BlockedBy(), []manifest.NamedResource{leaf})
	assert.Equal(t, st.GetObject(id), nil)
	_, hasCondition := st.GetStatus(id)
	assert.Equal(t, hasCondition, false)

	failed[id] = StatusInfo{Status: StatusFailed, Message: "recorded status failure"}
	st.ReadinessFailures(ids, failed)
	assert.Equal(t, failed[id].Message, "recorded status failure")

	st.SetIncluded(id, false, 0, InclusionEvidence{IndexedChanged: true})
	assert.Equal(t, assessed.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{id})
	assert.Equal(t, absence.Valid(), true)
	assert.Equal(t, unrelated.Valid(), true)
	failed = st.FailedResources()
	st.ReadinessFailures(ids, failed)
	assert.Equal(t, len(failed), 0)
}

func TestReadSet_OwnDemandAcrossRetirement(t *testing.T) {
	t.Parallel()
	st := New()
	id := ownerID("missing")
	st.SetIncluded(id, true, DemandReadiness)
	var first, second ReadSet
	first.Init(st, id, nil)
	second.Init(st, id, nil)
	defer second.Close()
	start := make(chan struct{})
	var captures sync.WaitGroup
	for _, reads := range []*ReadSet{&first, &second} {
		captures.Go(func() {
			<-start
			reads.ControllerDemand(id)
		})
	}
	close(start)
	captures.Wait()
	assert.Equal(t, first.Valid(), true)
	assert.Equal(t, second.Valid(), true)
	first.Retire()
	assert.Equal(t, len(slices.Collect(st.Sweep())), 0)
	assert.Equal(t, second.Valid(), true)
	second.Retire()
	for range st.Sweep() {
	}

	first.Init(st, id, nil)
	defer first.Close()
	assert.Equal(t, first.ReadinessDemand(id), true)
	assert.Equal(t, first.Valid(), true)
	st.SetIncluded(id, true, 0)
	assert.Equal(t, first.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{id})
}

func TestReadSet_OwnDemandRacesWithdrawal(t *testing.T) {
	t.Parallel()
	st := New()
	id := ownerID("missing")
	st.SetIncluded(id, true, DemandReadiness)
	var first, second ReadSet
	first.Init(st, id, nil)
	second.Init(st, id, nil)
	t.Cleanup(first.Close)
	t.Cleanup(second.Close)
	start := make(chan struct{})
	var captures sync.WaitGroup
	for _, reads := range []*ReadSet{&first, &second} {
		assert.Equal(t, reads.GetDeclaration(id), nil)
		captures.Go(func() {
			<-start
			reads.ControllerDemand(id)
		})
	}
	captures.Go(func() {
		<-start
		st.SetIncluded(id, true, 0)
	})
	close(start)
	captures.Wait()
	assert.Equal(t, first.Valid(), false)
	assert.Equal(t, second.Valid(), false)
	assert.Diff(t, slices.Collect(st.Sweep()), []manifest.NamedResource{id, id})
}

func TestReadSet_AbsentDeclarationAfterExclusion(t *testing.T) {
	t.Parallel()
	st := New()
	id := (&manifest.Kustomization{Name: "absent", Namespace: "apps"}).Named()
	reader := (&manifest.Kustomization{Name: "reader", Namespace: "apps"}).Named()
	var before, after ReadSet
	before.Init(st, reader, nil)
	defer before.Close()
	assert.Equal(t, before.GetDeclaration(id), nil)
	st.SetIncluded(id, false, 0)
	assert.Equal(t, before.Valid(), true)

	after.Init(st, reader, nil)
	defer after.Close()
	assert.Equal(t, after.GetDeclaration(id), nil)
	assert.Equal(t, after.Valid(), true)
}

func TestReadSet_IndexedCaptureRetiresOnPublication(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"object", "reference"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := New()
			obj := &manifest.Kustomization{Name: "indexed", Namespace: "apps"}
			id := obj.Named()
			readers := []manifest.NamedResource{ownerID("before"), ownerID("between"), ownerID("last")}
			var reads [3]ReadSet
			for i, reader := range readers {
				reads[i].Init(st, reader, nil)
				t.Cleanup(reads[i].Close)
				assert.Equal(t, reads[i].GetDeclaration(id), nil)
				assert.Equal(t, reads[i].Valid(), true)
				if i < len(reads)-1 {
					st.SetIncluded(id, true, 0, InclusionEvidence{IndexedChanged: true})
					for j := range reads[:i+1] {
						assert.ErrorIf(t, !reads[j].Valid(), "%s expired on indexed refresh %d", readers[j], i+1)
					}
				}
			}

			if name == "object" {
				st.AddObject(obj)
			} else {
				st.AddConstructionDeclaration(obj, nil)
			}
			assert.Equal(t, st.GetObject(id), manifest.BaseManifest(obj))
			for i, reader := range readers {
				assert.ErrorIf(t, reads[i].Valid(), "%s stayed valid after publication", reader)
			}
			assert.Diff(t, slices.SortedFunc(st.Sweep(), manifest.NamedResource.Compare), readers)
		})
	}
}
