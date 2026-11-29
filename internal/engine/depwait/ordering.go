package depwait

import (
	"context"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type orderingResult struct {
	err    error
	active bool
}

type orderingAssessment struct {
	reads    *store.ReadSet
	nodes    map[manifest.NamedResource]orderingResult
	dispatch bool
}

func (a *orderingAssessment) projectReadiness(
	ctx context.Context, waiter *Waiter, observed *dependencyObservation, level manifest.DrainLevel,
) error {
	if !observed.present || observed.info.Status == store.StatusFailed {
		return nil
	}
	if err := a.assess(ctx, waiter, observed.object, level); err != nil {
		return err
	}
	if observed.info.Status != store.StatusReady {
		observed.info.Status = store.StatusReady
		if observed.hasExpr {
			observed.info.Conditions = orderingReadyConditions(observed.info.Conditions)
		}
	}
	return nil
}

// AssessOrdering assesses a dispatch subject with the same rules as a nested prerequisite.
func (w *Waiter) AssessOrdering(
	ctx context.Context, reads *store.ReadSet, obj manifest.BaseManifest, level manifest.DrainLevel,
) error {
	assessment := orderingAssessment{reads: reads, dispatch: true}
	return assessment.assess(ctx, w, obj, level)
}

func (a *orderingAssessment) assess(
	ctx context.Context, waiter *Waiter, obj manifest.BaseManifest, level manifest.DrainLevel,
) error {
	id := obj.Named()
	if obj.Suspended() {
		return nil
	}
	if a.nodes == nil {
		a.nodes = make(map[manifest.NamedResource]orderingResult)
		if waiter.Parent != id {
			a.nodes[waiter.Parent] = orderingResult{active: true}
		}
	}
	if prior, known := a.nodes[id]; known {
		if prior.active {
			if level == manifest.DrainForce {
				return manifest.NewError(manifest.ErrInput, nil, "not ready")
			}
			return &BlockedError{Deps: []manifest.NamedResource{id}}
		}
		return prior.err
	}

	a.nodes[id] = orderingResult{active: true}
	assessment := *waiter
	assessment.Parent, assessment.parentObject = id, obj
	assessment.celParent, assessment.celParentCaptured = nil, false
	err := a.assessGates(ctx, &assessment, level, a.dispatch && id == a.reads.ID())
	a.nodes[id] = orderingResult{err: err}
	return err
}

// An evaluated declaration supplies the Ready condition without publishing a reconcile.
func orderingReadyConditions(conditions []store.Condition) []store.Condition {
	ready := store.Condition{
		Type: store.ConditionReady, Status: "True", Reason: store.ReasonSucceeded, ObservedGeneration: 1,
	}
	projected := slices.Clone(conditions)
	for i := range projected {
		if projected[i].Type == store.ConditionReady {
			projected[i] = ready
			return projected
		}
	}
	return append(projected, ready)
}

func (w *Waiter) pendingDeclarationProducers(
	id manifest.NamedResource, level manifest.DrainLevel, ordering *orderingAssessment,
) []manifest.NamedResource {
	if level >= manifest.DrainForce {
		return nil
	}
	if ordering == nil {
		return w.Store.UnsettledProducers(id)
	}

	var pending []manifest.NamedResource
	reads := ordering.reads
	for _, owner := range reads.DeclarationProducers(id) {
		if w.Decision.ProjectsOrdering(owner) {
			continue
		}
		status, _ := reads.GetStatus(owner)
		if status.Status == store.StatusPending || !reads.ProducerSettled(owner) {
			pending = append(pending, owner)
		}
	}
	return pending
}

// AddOrderingCauses retains the captured intermediate failures of unelected prerequisites.
func AddOrderingCauses(d *selection.Decision, failed map[manifest.NamedResource]store.StatusInfo) {
	if d == nil || len(failed) == 0 {
		return
	}
	var visit func(*manifest.DiagnosticReason)
	visit = func(reason *manifest.DiagnosticReason) {
		id := reason.Subject.ID
		if !d.EvaluationOnly(id) || len(reason.Causes) == 0 {
			return
		}
		if _, known := failed[id]; known {
			return
		}
		err := &manifest.DependencyFailedError{
			Parent: id, Subject: reason.Subject,
			Reasons: make(map[manifest.NamedResource]manifest.DiagnosticReason, len(reason.Causes)),
		}
		for i := range reason.Causes {
			cause := &reason.Causes[i]
			err.Failed = append(err.Failed, cause.Subject.ID)
			err.Reasons[cause.Subject.ID] = *cause
		}
		slices.SortFunc(err.Failed, manifest.NamedResource.Compare)
		failed[id] = store.FailureStatus(err)
		for i := range reason.Causes {
			visit(&reason.Causes[i])
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(failed), manifest.NamedResource.Compare) {
		reasons := failed[id].DependencyReason(manifest.DiagnosticFor(id, nil)).Causes
		for i := range reasons {
			visit(&reasons[i])
		}
	}
}
