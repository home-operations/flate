// Package testrunner classifies completed reconcile results for flate test.
package testrunner

import (
	"slices"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Run classifies the objects and reporting statuses prepared by orchestrator.Select.
func Run(result *selection.Result) output.TestReport {
	rep := output.TestReport{Cases: make([]output.Case, 0, len(result.Statuses))}
	add := func(id manifest.NamedResource, info store.StatusInfo) {
		c := classify(id, info)
		switch c.Outcome {
		case output.OutcomePassed:
			rep.Passed++
		case output.OutcomeSkipped:
			rep.Skipped++
		case output.OutcomeBlocked:
			rep.Blocked = append(rep.Blocked, c)
			return
		case output.OutcomeFailed:
			rep.Failed++
		default:
			rep.Failed++
		}
		rep.Cases = append(rep.Cases, c)
	}
	seenFailures := make(map[manifest.NamedResource]bool, min(len(result.Objects), len(result.Failed)))
	for _, obj := range result.Objects {
		id := obj.Named()
		if info, ok := result.Statuses[id]; ok {
			if info.Status == store.StatusFailed {
				seenFailures[id] = true
			}
			rep.Matched++
			add(id, info)
		}
	}

	extra := make([]manifest.NamedResource, 0)
	for id, info := range result.Statuses {
		if info.Status != store.StatusFailed || seenFailures[id] {
			continue
		}
		extra = append(extra, id)
	}
	slices.SortFunc(extra, manifest.NamedResource.Compare)
	for _, id := range extra {
		add(id, result.Statuses[id])
	}
	slices.SortFunc(rep.Blocked, func(a, b output.Case) int { return a.ID.Compare(b.ID) })
	return rep
}

func classify(id manifest.NamedResource, info store.StatusInfo) output.Case {
	switch info.Outcome() {
	case store.OutcomeBlocked:
		return output.Case{ID: id, Outcome: output.OutcomeBlocked, Reason: info.String()}
	case store.OutcomeFailed:
		return output.Case{ID: id, Outcome: output.OutcomeFailed, Reason: info.String()}
	case store.OutcomeUnchanged:
		return output.Case{ID: id, Outcome: output.OutcomeSkipped, Reason: "unchanged"}
	case store.OutcomeSuspended:
		return output.Case{ID: id, Outcome: output.OutcomeSkipped, Reason: "suspended"}
	case store.OutcomeSkipped:
		return output.Case{ID: id, Outcome: output.OutcomeSkipped, Reason: info.String()}
	case store.OutcomePassed:
		return output.Case{ID: id, Outcome: output.OutcomePassed}
	case store.OutcomePending:
		return output.Case{
			ID: id, Outcome: output.OutcomeFailed,
			Reason: "still " + string(info.Status) + ": " + info.String(),
		}
	default:
		return output.Case{
			ID: id, Outcome: output.OutcomeFailed,
			Reason: "still " + string(info.Status) + ": " + info.String(),
		}
	}
}
