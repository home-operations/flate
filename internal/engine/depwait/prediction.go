package depwait

import (
	"context"
	"iter"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// Prediction assesses captured references without promotion, publication, or execution authority.
func (w *Waiter) Prediction(
	ctx context.Context,
	reads *store.ReadSet,
	prediction *selection.Prediction,
	index *manifest.DiscoveryIndex,
) error {
	assessment := *w
	assessment.Existence = nil
	assessment.prediction = prediction
	if err := assessment.assessDeclaration(ctx, reads, manifest.DrainForce, false); err != nil {
		return err
	}
	references := prediction.References
	for _, stage := range [...]manifest.GateStage{manifest.GateInputs, manifest.GateArtifacts} {
		if stage == manifest.GateArtifacts {
			if err := assessment.predictData(ctx, reads, references, index); err != nil {
				return err
			}
		}
		for _, dep := range store.SelectGates(references, stage, 0, reads) {
			reads.Require(dep)
		}
		if err := assessment.Assess(ctx, reads, manifest.DrainForce, AssessGates); err != nil {
			return err
		}
	}
	return nil
}

func (w *Waiter) predictData(
	ctx context.Context,
	reads *store.ReadSet,
	references iter.Seq[manifest.Reference],
	index *manifest.DiscoveryIndex,
) error {
	var data DataAssessment
	for ref := range references {
		if _, included := values.DataReference(&ref); !included {
			continue
		}
		data.Inputs = append(data.Inputs, DataDependency{
			Reference: ref, Input: reads.ReferenceFacts(ref.NamedResource, index, w.Parent),
		})
	}
	if err := data.Settle(ctx, w, reads, manifest.DrainForce); err != nil {
		return err
	}
	if len(data.Blocked) != 0 {
		return &BlockedError{Deps: data.Blocked}
	}
	return nil
}
