package depwait

import (
	"context"
	"errors"
	"slices"

	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// DataAssessment retains authored inputs and the settled positions of one wait.
type DataAssessment struct {
	Inputs  []DataDependency
	Blocked []manifest.NamedResource
	Failed  *manifest.DependencyFailedError
	Results []values.Result
	causes  []error

	settled  []availability
	reads    *store.ReadSet
	decision *selection.Decision
	level    manifest.DrainLevel
}

type dataFailure struct {
	position int
	result   availability
}

// Settle applies the same availability and failure rules in live and detached assessments.
func (a *DataAssessment) Settle(
	ctx context.Context,
	w *Waiter,
	reads *store.ReadSet,
	level manifest.DrainLevel,
) error {
	gateErr := w.Assess(ctx, reads, level, AssessGates)
	a.Failed, _ = errors.AsType[*manifest.DependencyFailedError](gateErr)
	a.Blocked = a.Blocked[:0]
	a.causes = a.causes[:0]
	a.Results = a.Results[:0]
	defer a.compactResults()
	if pending, ok := errors.AsType[*BlockedError](gateErr); ok {
		a.Blocked = append(a.Blocked, pending.Deps...)
	}

	if err := a.settleInputs(ctx, w, reads, level); err != nil {
		return err
	}
	if len(a.Blocked) != 0 {
		slices.SortFunc(a.Blocked, manifest.NamedResource.Compare)
		a.Blocked = slices.Compact(a.Blocked)
		return nil
	}
	if len(a.causes) == 1 && !errors.Is(a.causes[0], manifest.ErrObjectNotFound) {
		return a.causes[0]
	}
	if a.Failed != nil {
		slices.SortFunc(a.Failed.Failed, manifest.NamedResource.Compare)
		a.Failed.Failed = slices.Compact(a.Failed.Failed)
		if len(a.causes) == 0 {
			return a.Failed
		}
		// The aggregate MUST precede the original errors in the chain.
		return manifest.NewError(manifest.ErrInput, errors.Join(a.Failed, errors.Join(a.causes...)), a.Failed.Error())
	}
	return gateErr
}

func (a *DataAssessment) compactResults() {
	if len(a.Blocked) != 0 || len(a.causes) != 0 {
		a.Results = slices.DeleteFunc(a.Results, func(result values.Result) bool { return result.Effect() == 0 })
	}
}

func (a *DataAssessment) settleInputs(
	ctx context.Context, w *Waiter, reads *store.ReadSet, level manifest.DrainLevel,
) error {
	if len(a.Inputs) == 0 {
		return nil
	}
	reader, captured := w.Store.(interface{ Valid() bool })
	reuse := a.retainsSettlement(reads) && captured && reader.Valid() && reads.Valid()
	sameSettlement := a.decision == w.Decision && a.level == level
	var failureStorage [2]dataFailure
	failures := failureStorage[:0]
	for i := range a.Inputs {
		input := &a.Inputs[i]
		var result availability
		if reuse {
			result = a.reuseInput(i, sameSettlement)
		}
		if result.Result.Effect() == 0 {
			result = w.available(ctx, input, level)
			if result.Err != nil {
				return result.Err
			}
			requireData(reads, input, &result.Result)
		}
		if err := a.settleInput(w, &result); err != nil {
			return err
		}
		if captured && result.Kind == schedule.DependencyFailed {
			failures = append(failures, dataFailure{position: i, result: result})
		}
	}
	if len(a.Blocked) != 0 && captured && reader.Valid() && reads.Valid() {
		a.retainInputs(failures)
		a.reads, a.decision, a.level = reads, w.Decision, level
	} else {
		a.settled, a.reads, a.decision = nil, nil, nil
	}
	return nil
}

func (a *DataAssessment) retainsSettlement(reads *store.ReadSet) bool {
	return len(a.settled) != 0 && a.reads == reads
}

func (a *DataAssessment) reuseInput(position int, sameSettlement bool) availability {
	input := &a.Inputs[position].Input
	saved := &a.settled[position]
	capturedValue := saved.Result.Materialized() &&
		(input.Accepted || input.Original != nil || len(input.Materializers) == 0)
	if sameSettlement || saved.Kind == schedule.Terminal && capturedValue {
		return *saved
	}
	return availability{}
}

func (a *DataAssessment) settleInput(w *Waiter, result *availability) error {
	var value values.Result
	switch result.Kind {
	case schedule.Blocked:
		a.Blocked = append(a.Blocked, result.Blocked...)
	case schedule.DependencyFailed:
		if err := result.Result.MaterialError(); err != nil {
			return err
		}
		a.Failed = w.mergeDataFailure(a.Failed, result)
		a.causes = append(a.causes, result.Result.Err())
	case schedule.Terminal:
		value = result.Result
	}
	a.Results = append(a.Results, value)
	return nil
}

func (a *DataAssessment) retainInputs(failures []dataFailure) {
	if len(a.settled) != len(a.Inputs) {
		a.settled = make([]availability, len(a.Inputs))
	}
	for i := range a.Results {
		a.settled[i] = availability{Kind: schedule.Terminal, Result: a.Results[i]}
	}
	for i := range failures {
		a.settled[failures[i].position] = failures[i].result
	}
}

func requireData(reads *store.ReadSet, input *DataDependency, result *values.Result) {
	if !result.RequiresData() {
		return
	}
	if !result.Materialized() {
		for _, producer := range input.Input.Materializers {
			reads.RequireData(producer)
		}
	}
	reads.RequireData(input.NamedResource)
}

func (w *Waiter) mergeDataFailure(
	failed *manifest.DependencyFailedError,
	result *availability,
) *manifest.DependencyFailedError {
	if failed == nil {
		failed = &manifest.DependencyFailedError{
			Parent:  w.Parent,
			Subject: manifest.DiagnosticFor(w.Parent, w.Store.GetObject(w.Parent)),
			Reasons: make(map[manifest.NamedResource]manifest.DiagnosticReason),
		}
	}
	ids := result.Failed
	if len(ids) == 0 {
		ids = []manifest.NamedResource{result.Reason.Subject.ID}
	}
	for _, id := range ids {
		captured := result.Reason
		if id != captured.Subject.ID {
			for i := range captured.Causes {
				if captured.Causes[i].Subject.ID == id {
					captured = captured.Causes[i]
					break
				}
			}
		}
		previous := failed.Reasons[id]
		captured.Causes = append(slices.Clone(previous.Causes), captured.Causes...)
		slices.SortFunc(captured.Causes, manifest.DiagnosticReason.Compare)
		captured.Causes = slices.CompactFunc(captured.Causes, func(a, b manifest.DiagnosticReason) bool {
			return a.Compare(b) == 0
		})
		failed.Failed = append(failed.Failed, id)
		failed.Reasons[id] = captured
	}
	return failed
}
