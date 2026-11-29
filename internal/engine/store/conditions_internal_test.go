package store

import (
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestStore_SetCondition_ReadyFiresStatusEvent(t *testing.T) {
	t.Parallel()
	s := New()
	id := testutil.KustomizationID("ns", "k")
	var events []StatusInfo
	s.AddListener(EventStatusUpdated, func(_ manifest.NamedResource, payload any) {
		events = append(events, payload.(StatusInfo))
	}, false)
	cond := Condition{Type: ConditionReady, Status: metav1.ConditionTrue, Reason: string(ReasonSkipped), Message: "ok"}
	s.setCondition(id, new(cond), 0, nil, nil)
	var observation Observation
	_, observation = s.Snapshot(id, true)
	snapshot := observation.Conditions
	cond.Reason = "Custom"
	s.setCondition(id, new(cond), 0, nil, nil)
	s.setCondition(id, new(cond), 0, nil, nil)
	assert.Equal(t, len(events), 2)
	assert.Equal(t, events[0].Reason, ReasonSkipped)
	assert.Equal(t, events[1].Reason, StatusReason("Custom"))
	info, ok := s.GetStatus(id)
	assert.FatalIf(t, !ok || info != events[1] || info.Outcome() != OutcomePassed, "projected status = %+v", info)
	assert.Equal(t, snapshot[0].Reason, string(ReasonSkipped))
}

func TestStore_SetCondition_RejectsStaleReadiness(t *testing.T) {
	t.Parallel()
	s := New()
	reader := &manifest.Kustomization{Name: "reader", Namespace: "apps"}
	input := &manifest.ConfigMap{Name: "input", Namespace: "apps", Data: map[string]any{"value": "original"}}
	id := reader.Named()
	s.AddObject(reader)
	s.AddObject(input)
	pending := StatusInfo{Status: StatusPending, Message: "waiting"}
	s.UpdateStatus(id, pending)
	pending, _ = s.GetStatus(id)

	var events []StatusInfo
	t.Cleanup(s.AddListener(EventStatusUpdated, func(added manifest.NamedResource, payload any) {
		assert.Equal(t, added, id)
		events = append(events, payload.(StatusInfo))
	}, false))

	var stale ReadSet
	stale.Init(s, id, nil)
	t.Cleanup(stale.Close)
	stale.GetObject(input.Named())
	stale.accept(AssessmentReadiness, nil)
	assert.Equal(t, stale.accepted.Load(), true)
	replacement := *input
	replacement.Data = map[string]any{"value": "replacement"}
	s.AddObject(&replacement)
	assert.Equal(t, stale.Valid(), false)

	failure := FailureStatus(&manifest.DependencyFailedError{
		Parent: id,
		Failed: []manifest.NamedResource{input.Named()},
	})
	failed := readyCondition(failure.Status, failure.Reason, failure.Message)
	s.setCondition(id, new(readyCondition(StatusReady, "", "")), 0, nil, &stale)
	s.setCondition(id, &failed, 0, failure.failure, &stale)
	status, known := s.GetStatus(id)
	assert.Equal(t, known, true)
	assert.Equal(t, status, pending)
	assert.Equal(t, len(events), 0)

	var superseded ReadSet
	superseded.Init(s, id, nil)
	t.Cleanup(superseded.Close)
	superseded.accept(AssessmentReadiness, &failure)
	assert.Equal(t, superseded.accepted.Load(), true)

	var fresh ReadSet
	fresh.Init(s, id, nil)
	t.Cleanup(fresh.Close)
	fresh.GetObject(input.Named())
	fresh.AcceptReadiness(nil, true)
	assert.Equal(t, superseded.Valid(), true)
	s.setCondition(id, &failed, 0, failure.failure, &superseded)
	status, known = s.GetStatus(id)
	assert.Equal(t, known, true)
	assert.Equal(t, status.Status, StatusReady)
	assert.FatalIf(t, len(events) != 1 || events[0] != status, "Ready events = %+v", events)

	for _, test := range []struct {
		name   string
		retire bool
	}{
		{name: "superseded-before-retirement"},
		{name: "retired-with-current-slot", retire: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			s := New()
			s.AddObject(reader)
			s.UpdateStatus(id, pending)
			before, _ := s.GetStatus(id)

			var delayed ReadSet
			delayed.Init(s, id, nil)
			defer delayed.Close()
			delayed.accept(AssessmentReadiness, &failure)
			assert.FatalIf(t, !delayed.accepted.Load(), "readiness failure was not accepted")

			slot := &delayed.originHead.assessments[0]
			if test.retire {
				delayed.Retire()
			} else {
				var next ReadSet
				next.Init(s, id, nil)
				defer next.Close()
				next.GetObject(id)
				// Pause replacement after the accepted-slot swap and before retirement.
				proposal := next.assessmentProposal(AssessmentReadiness, delayed.expected[0], nil)
				assert.FatalIf(t, !slot.CompareAndSwap(delayed.expected[0], proposal), "accepted slot did not change")
			}
			assert.Equal(t, slot.Load() == delayed.expected[0], test.retire)
			assert.Equal(t, delayed.retired.Load(), test.retire)
			assert.Equal(t, delayed.Valid(), true)

			statusEvents := 0
			defer s.AddListener(EventStatusUpdated, func(_ manifest.NamedResource, _ any) { statusEvents++ }, false)()
			s.setCondition(id, &failed, 0, failure.failure, &delayed)
			after, known := s.GetStatus(id)
			assert.Equal(t, known, true)
			assert.Equal(t, after, before)
			assert.Equal(t, statusEvents, 0)
		})
	}
}

func TestStore_SetCondition_IdenticalIsNoOp(t *testing.T) {
	t.Parallel()
	s := New()
	id := testutil.KustomizationID("ns", "k")
	statusEvents := 0
	s.AddListener(EventStatusUpdated, func(_ manifest.NamedResource, _ any) { statusEvents++ }, false)

	cond := Condition{Type: ConditionReady, Status: metav1.ConditionTrue, Reason: ReasonSucceeded}
	s.setCondition(id, new(cond), 0, nil, nil)
	s.setCondition(id, new(cond), 0, nil, nil)
	assert.Equal(t, statusEvents, 1) // identical condition write is a no-op
}

func TestStore_FailedResources(t *testing.T) {
	t.Parallel()
	s := New()
	assert.Equal(t, len(s.FailedResources()), 0) // empty store

	ks := &manifest.Kustomization{Name: "x", Namespace: ""}
	id := ks.Named()
	s.AddObject(ks)
	s.UpdateStatus(id, StatusInfo{Status: StatusFailed, Reason: "", Message: "boom"})
	assert.Equal(t, len(s.FailedResources()), 1)

	// Phantom guard: a condition write that races after DeleteObject must
	// not resurrect a failure entry for an id that no longer exists.
	s.DeleteObject(id)
	s.UpdateStatus(id, StatusInfo{Status: StatusFailed, Reason: "", Message: "phantom"}) // simulates the race
	assert.Equal(t, len(s.FailedResources()), 0)                                         // phantom entry must not leak
}

func TestStore_SetConditionLocked_StableSliceLength(t *testing.T) {
	t.Parallel()
	s := New()
	id := (&manifest.Kustomization{Name: "a", Namespace: "ns"}).Named()

	for i := range 100 {
		// Alternate status/message so every call is non-equal — the
		// no-op short-circuit must NOT kick in, forcing each call
		// through the overwrite branch.
		status := StatusPending
		if i%2 == 0 {
			status = StatusReady
		}
		s.UpdateStatus(id, StatusInfo{Status: status, Reason: "", Message: fmt.Sprintf("iter-%d", i)})
	}

	var observation Observation
	_, observation = s.Snapshot(id, true)
	conds := observation.Conditions
	assert.Equal(t, len(conds), 1)
}

func TestStore_SetConditionLocked_AppendsDistinctTypes(t *testing.T) {
	t.Parallel()
	s := New()
	id := (&manifest.Kustomization{Name: "a", Namespace: "ns"}).Named()

	s.UpdateStatus(id, StatusInfo{Status: StatusReady, Reason: "", Message: "ok"})
	healthy := Condition{
		Type:    "Healthy",
		Status:  metav1.ConditionTrue,
		Reason:  "Healthy",
		Message: "healthy",
	}
	s.setCondition(id, new(healthy), 0, nil, nil)

	var before Observation
	_, before = s.Snapshot(id, true)
	conds := before.Conditions
	{
		got := len(conds)
		assert.FatalIf(t, got != 2, "conditions length = %d, want 2 (Ready + Healthy)", got)
	}
	want := []Condition{
		{Type: ConditionReady, Status: metav1.ConditionTrue, Reason: ReasonSucceeded, Message: "ok"},
		healthy,
	}
	assert.Diff(t, conds, want)

	s.UpdateStatus(id, StatusInfo{Status: StatusFailed, Reason: "", Message: "boom"})
	assert.Diff(t, conds, want)
	conds[0].Message = "caller mutation"
	var after Observation
	_, after = s.Snapshot(id, true)
	conds = after.Conditions
	{
		got := len(conds)
		assert.ErrorIf(t, got != 2, "conditions length = %d after Ready transition, want 2", got)
	}
	want[0] = Condition{Type: ConditionReady, Status: metav1.ConditionFalse, Reason: ReasonFailed, Message: "boom"}
	assert.Diff(t, conds, want)
}
