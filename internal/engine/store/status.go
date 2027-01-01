package store

import (
	"errors"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/pkg/manifest"
)

// Status is the processing state of a resource as projected from its
// Ready condition. Kept as a high-level rollup for callers (depwait,
// `test` reporting) that don't need the full condition slice.
type Status string

// Possible Status values.
const (
	StatusPending Status = "Pending"
	StatusReady   Status = "Ready"
	StatusFailed  Status = "Failed"
)

// StatusInfo projects readiness, reason, message and failure provenance from a Ready condition.
type StatusInfo struct {
	Status          Status
	Reason          StatusReason
	Message         string
	failure         *dependencyFailure
	applyingObjects int
}

// StatusReason identifies a Ready condition's machine-readable reason.
type StatusReason string

// Special Ready condition reasons.
const (
	ReasonSkipped   StatusReason = "Skipped"
	ReasonUnchanged StatusReason = "Unchanged"
	ReasonSuspended StatusReason = "Suspended"
)

// Outcome classifies a resource's readiness and failure provenance.
type Outcome string

// Resource outcomes.
const (
	OutcomePending   Outcome = "Pending"
	OutcomePassed    Outcome = "Passed"
	OutcomeFailed    Outcome = "Failed"
	OutcomeBlocked   Outcome = "Blocked"
	OutcomeSkipped   Outcome = "Skipped"
	OutcomeUnchanged Outcome = "Unchanged"
	OutcomeSuspended Outcome = "Suspended"
)

// Outcome returns the semantic outcome independently of diagnostic text.
func (i StatusInfo) Outcome() Outcome {
	switch i.Status {
	case StatusFailed:
		if i.IsDependencyFailure() {
			return OutcomeBlocked
		}
		return OutcomeFailed
	case StatusReady:
		switch i.Reason {
		case ReasonSkipped:
			return OutcomeSkipped
		case ReasonUnchanged:
			return OutcomeUnchanged
		case ReasonSuspended:
			return OutcomeSuspended
		default:
			return OutcomePassed
		}
	case StatusPending:
	}
	return OutcomePending
}

// IsUnavailable reports whether a producer's output cannot be compared.
func (i StatusInfo) IsUnavailable() bool {
	switch i.Outcome() {
	case OutcomeFailed, OutcomeBlocked, OutcomeSkipped, OutcomeSuspended:
		return true
	case OutcomePending, OutcomePassed, OutcomeUnchanged:
	}
	return false
}

// IsDependencyFailure reports whether the Failed status came from failed dependencies.
func (i StatusInfo) IsDependencyFailure() bool {
	return i.failure != nil
}

// BlockedBy returns a copy of the immediate failed dependencies in this snapshot.
func (i StatusInfo) BlockedBy() []manifest.NamedResource {
	if i.failure == nil {
		return nil
	}
	ids := make([]manifest.NamedResource, len(i.failure.causes))
	for index := range i.failure.causes {
		ids[index] = i.failure.causes[index].id
	}
	return ids
}

// DependencyReason returns detached failure context for nested dependency propagation.
//
//nolint:gocritic // The SDK preserves value method sets and immutable value snapshots.
func (i StatusInfo) DependencyReason(subject manifest.DiagnosticIdentity) manifest.DiagnosticReason {
	reason := manifest.DiagnosticReason{Subject: subject, Message: i.String()}
	if i.failure != nil {
		reason.Message = ""
		reason.Causes = make([]manifest.DiagnosticReason, len(i.failure.causes))
		for index := range i.failure.causes {
			reason.Causes[index] = i.failure.causes[index].reason.Clone()
		}
	}
	return reason
}

// Failure provenance is immutable so snapshots can retain it after unlocking.
type conditionRecord struct {
	state           *conditionState
	applyingObjects int
	conditions      []Condition
	failure         *dependencyFailure
}

type conditionState struct {
	authority

	first          [1]Condition
	projectedReady bool
}

func (r conditionRecord) stamp() authority {
	if r.state == nil {
		return authority{}
	}
	return r.state.authority
}

func (r conditionRecord) advanceLocked(sh *shard) {
	if r.state.generation == ^uint64(0) {
		sh.mu.Unlock()
		panic("store: authority generation exhausted")
	}
	r.state.authority = sh.advanceLocked(r.state.authority)
}

// Raw blocker keys MUST remain independent of diagnostic context.
type dependencyCause struct {
	id     manifest.NamedResource
	reason manifest.DiagnosticReason
}

type dependencyFailure struct {
	causes []dependencyCause
}

func newDependencyFailure(dep *manifest.DependencyFailedError) *dependencyFailure {
	if len(dep.Failed) == 0 {
		return nil
	}
	causes := make([]dependencyCause, len(dep.Failed))
	for index, id := range dep.Failed {
		reason := dep.Reasons[id]
		if reason.Subject.ID == (manifest.NamedResource{}) {
			reason.Subject = manifest.DiagnosticFor(id, nil)
		}
		causes[index] = dependencyCause{id: id, reason: reason.Clone()}
	}
	slices.SortFunc(causes, func(a, b dependencyCause) int { return a.id.Compare(b.id) })
	return &dependencyFailure{causes: causes}
}

// same reports whether f and o record the same failed dependencies; nil means none.
func (f *dependencyFailure) same(o *dependencyFailure) bool {
	if f == o {
		return true
	}
	if f == nil || o == nil || len(f.causes) != len(o.causes) {
		return false
	}
	for index := range f.causes {
		if f.causes[index].id != o.causes[index].id {
			return false
		}
	}
	return true
}

// Condition is an alias for k8s metav1.Condition. flate stores
// per-resource conditions so SOPS-encrypted-secret detection,
// health-check rollups, and Flux's dependsOn ReadyExpr CEL evaluation
// can interoperate with the rest of the K8s ecosystem.
type Condition = metav1.Condition

// ConditionReady remains independent of auxiliary health conditions.
const ConditionReady = "Ready"

// Condition reasons attached to the Ready condition.
const (
	ReasonSucceeded   = "Succeeded"
	ReasonFailed      = "Failed"
	ReasonReconciling = "Reconciling"
)

func readyCondition(status Status, reason StatusReason, message string) Condition {
	c := Condition{
		Type:    ConditionReady,
		Message: message,
		Status:  metav1.ConditionUnknown,
		Reason:  ReasonReconciling,
	}
	switch status {
	case StatusReady:
		c.Status = metav1.ConditionTrue
		c.Reason = ReasonSucceeded
	case StatusFailed:
		c.Status = metav1.ConditionFalse
		c.Reason = ReasonFailed
	case StatusPending:
	}
	if reason != "" {
		c.Reason = string(reason)
	}
	return c
}

// statusInfo projects the rollup StatusInfo from the
// Ready condition. Returns (zero, false) when no Ready condition is
// present.
func (r conditionRecord) statusInfo() (StatusInfo, bool) {
	for i := range r.conditions {
		c := &r.conditions[i]
		if c.Type != ConditionReady {
			continue
		}
		switch c.Status {
		case metav1.ConditionTrue:
			return StatusInfo{
				Status:          StatusReady,
				Reason:          StatusReason(c.Reason),
				Message:         c.Message,
				applyingObjects: r.applyingObjects,
			}, true
		case metav1.ConditionFalse:
			return StatusInfo{
				Status:          StatusFailed,
				Reason:          StatusReason(c.Reason),
				Message:         c.Message,
				applyingObjects: r.applyingObjects,
				failure:         r.failure,
			}, true
		case metav1.ConditionUnknown:
		}
		return StatusInfo{
			Status:          StatusPending,
			Reason:          StatusReason(c.Reason),
			Message:         c.Message,
			applyingObjects: r.applyingObjects,
		}, true
	}
	return StatusInfo{}, false
}

// UpdateStatus records a Ready-condition transition and dispatches a
// StatusUpdated event when the StatusInfo rollup changes. Snapshot
// exposes the full condition state. An empty reason derives the normal reason from status.
func (s *Store) UpdateStatus(id manifest.NamedResource, info StatusInfo) {
	s.setCondition(
		id,
		new(readyCondition(info.Status, info.Reason, info.Message)),
		info.applyingObjects,
		info.failure,
		nil,
	)
}

// ReportProgress dispatches transient phase text without changing Ready conditions.
func (s *Store) ReportProgress(id manifest.NamedResource, message string) {
	dispatch := fireUnderLock(s, EventStatusUpdated, id)
	if dispatch.listeners != nil {
		dispatch.payload = StatusInfo{Status: StatusPending, Reason: ReasonReconciling, Message: message}
	}
	dispatch.run()
}

// UpdateFailure atomically records a terminal error and its immediate failed dependencies.
func (s *Store) UpdateFailure(id manifest.NamedResource, err error) {
	s.UpdateStatus(id, FailureStatus(err))
}

// FailureStatus retains detached dependency provenance without publishing a condition.
func FailureStatus(err error) StatusInfo {
	info := StatusInfo{Status: StatusFailed, Reason: StatusReason(ReasonFailed), Message: err.Error()}
	if dep, ok := errors.AsType[*manifest.DependencyFailedError](err); ok {
		info.failure = newDependencyFailure(dep)
	}
	return info
}

//nolint:revive // The capture guard MUST share the condition publication's shard lock.
func (s *Store) setCondition(
	id manifest.NamedResource, condValue *Condition,
	applyingObjects int,
	failure *dependencyFailure,
	guard *ReadSet,
) {
	cond := *condValue
	sh := s.shardFor(id)
	sh.mu.Lock()
	if guard != nil {
		current := guard.originHead.assessments[0].Load() == guard.expected[0] && !guard.retired.Load()
		if !current || !guard.Valid() || sh.objectLocked(id) == nil ||
			!sh.conditions[id].permitsReadinessProjection(cond.Status) {
			sh.mu.Unlock()
			return
		}
	}
	projected := guard != nil && cond.Status != metav1.ConditionUnknown
	updated, changed := sh.setConditionLocked(
		id, new(cond),
		StatusInfo{applyingObjects: applyingObjects, failure: failure},
		projected,
	)
	if !changed {
		sh.mu.Unlock()
		return
	}
	if sh.derived && sh.cells[id].hidden {
		sh.mu.Unlock()
		return
	}
	dispatch := fireUnderLock(s, EventStatusUpdated, id)
	if dispatch.listeners != nil {
		newInfo, _ := updated.statusInfo()
		dispatch.payload = newInfo
	}
	sh.mu.Unlock()
	dispatch.run()
}

func (r conditionRecord) readinessProjected() bool {
	return r.state != nil && r.state.projectedReady
}

func (r conditionRecord) permitsReadinessProjection(status metav1.ConditionStatus) bool {
	info, _ := r.statusInfo()
	projectedFailure := r.readinessProjected() && info.Status == StatusFailed
	switch status {
	case metav1.ConditionTrue:
		return projectedFailure || info.Status == "" || info.Status == StatusPending
	case metav1.ConditionUnknown:
		return projectedFailure
	case metav1.ConditionFalse:
		return true
	}
	return false
}

// Caller MUST hold sh.mu and project conditions before unlocking: the returned
// record aliases the live condition slice. Failure IDs remain immutable.
// Existing conditions with unchanged provenance MUST be overwritten in place
// without reassigning the map entry, preserving the allocation-free hot path.
func (sh *shard) setConditionLocked(
	id manifest.NamedResource, condValue *Condition,
	info StatusInfo,
	projected bool,
) (conditionRecord, bool) {
	cond := *condValue
	record := sh.conditions[id]
	ready := cond.Type == ConditionReady
	objectsChanged := ready && record.applyingObjects != info.applyingObjects
	if ready && record.state != nil {
		record.state.projectedReady = projected
	}
	clearApplyingMessage(&cond, ready, info.applyingObjects)
	failureChanged := ready && !record.failure.same(info.failure)
	index := slices.IndexFunc(record.conditions, func(previous Condition) bool { return previous.Type == cond.Type })
	if index >= 0 {
		previous := &record.conditions[index]
		changed := record.conditionChanged(previous, &cond, ready, info.applyingObjects)
		// An unchanged blocker set MUST retain its first diagnostic to bound cyclic propagation.
		if record.retainsFailure(info.failure, failureChanged, &cond, index) {
			return record, false
		}
		if changed || failureChanged {
			record.advanceLocked(sh)
		}
		if changed || objectsChanged {
			*previous = cond
		}
		if failureChanged || objectsChanged {
			record.failure = info.failure
			record.applyingObjects = info.applyingObjects
			sh.conditions[id] = record
		}
		return record, changed || failureChanged
	}
	sh.initializeConditionsLocked(id, &record)
	record.advanceLocked(sh)
	if failureChanged {
		record.failure = info.failure
	}
	if ready {
		record.applyingObjects = info.applyingObjects
		record.state.projectedReady = projected
	}
	record.conditions = append(record.conditions, cond)
	sh.conditions[id] = record
	return record, true
}

// GetStatus treats a hidden declaration as absent even when the store
// still holds its Ready condition.
func (s *Store) GetStatus(id manifest.NamedResource) (StatusInfo, bool) {
	sh := s.shardFor(id)
	var info StatusInfo
	var ok bool
	sh.mu.RLock()
	if !sh.derived || !sh.cells[id].hidden {
		info, ok = sh.conditions[id].statusInfo()
	}
	sh.mu.RUnlock()
	return info, ok
}

// ReportStatus returns status and whether the representative is hidden from reports.
// A missing Ready condition has an empty status.
func (s *Store) ReportStatus(id manifest.NamedResource) (StatusInfo, bool) {
	sh := s.shardFor(id)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	hidden := sh.reportHiddenLocked(id)
	if sh.derived && sh.cells[id].hidden {
		return StatusInfo{}, hidden
	}
	info, _ := sh.conditions[id].statusInfo()
	return info, hidden
}

// conditionEqual reports whether two conditions carry the same
// observable state. LastTransitionTime is intentionally ignored — it
// is reset on every transition by the controller-runtime libraries
// and would otherwise prevent the no-op short-circuit from firing.
//
//nolint:gocritic // The slices callback contract requires value parameters.
func conditionEqual(a, b Condition) bool {
	return a.Type == b.Type &&
		a.Status == b.Status &&
		a.Reason == b.Reason &&
		a.Message == b.Message &&
		a.ObservedGeneration == b.ObservedGeneration
}

// FailedResources returns every (id, info) currently in Failed state
// for an object that is also present in the store. The "also present"
// gate filters phantom entries: DeleteObject wipes the conditions
// map, but a condition write that lands AFTER the delete (e.g. a slow
// reconcile goroutine writing back its terminal status) would
// otherwise resurrect a failure entry for an id that no longer exists.
// Conditioning on s.objects ensures FailedResources never reports a
// failure for a resource the orchestrator has explicitly removed.
//
// Iterating conditions rather than objects is faster when most objects
// don't have conditions yet (common during bootstrap) — avoids the
// secondary map lookup for every un-reconciled object.
//
// Cross-shard read: walks every shard's conditions/objects. Each
// shard is RLocked independently in canonical (ascending) order via
// rLockAll because conditions and objects for a single id always
// share the same shard, so per-shard reads suffice to detect the
// phantom — no global lock needed beyond the canonical-order ordering
// itself, which prevents lockAll-vs-rLockAll deadlocks.
func (s *Store) FailedResources() map[manifest.NamedResource]StatusInfo {
	s.rLockAll()
	defer s.rUnlockAll()
	out := make(map[manifest.NamedResource]StatusInfo)
	for _, sh := range s.shards {
		for id, record := range sh.conditions {
			if info, ok := record.statusInfo(); ok && info.Status == StatusFailed && sh.objectLocked(id) != nil {
				out[id] = info
			}
		}
	}
	return out
}

func (r conditionRecord) project(conditions []Condition) {
	if r.applyingObjects != 0 {
		for i := range conditions {
			if conditions[i].Type == ConditionReady {
				conditions[i].Message = StatusInfo{applyingObjects: r.applyingObjects}.String()
			}
		}
	}
}

func (sh *shard) initializeConditionsLocked(id manifest.NamedResource, record *conditionRecord) {
	if record.state == nil {
		if !sh.canAdmit(1) {
			sh.mu.Unlock()
			panic("store: authority generation exhausted")
		}
		sh.admitAbsenceLocked(id, conditionFacet, nil)
		record.state = &conditionState{}
		record.conditions = record.state.first[:0]
	}
}

func (r conditionRecord) conditionChanged(previous, cond *Condition, ready bool, applyingObjects int) bool {
	objects := r.applyingObjects
	messageChanged := previous.Message != cond.Message
	if ready {
		messageChanged = !sameMessage(previous.Message, objects, cond.Message, applyingObjects)
	}
	changed := messageChanged || previous.Status != cond.Status || previous.Reason != cond.Reason ||
		previous.ObservedGeneration != cond.ObservedGeneration
	return changed
}

func (r conditionRecord) retainsFailure(failure *dependencyFailure, failureChanged bool, cond *Condition, i int) bool {
	return failure != nil && !failureChanged && r.conditions[i].Status == cond.Status &&
		r.conditions[i].Reason == cond.Reason
}

func clearApplyingMessage(cond *Condition, ready bool, applyingObjects int) {
	if ready && applyingObjects != 0 {
		cond.Message = ""
	}
}
