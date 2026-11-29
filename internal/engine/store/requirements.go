package store

import (
	"iter"
	"slices"
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
)

// Require retains each distinct readiness gate in the execution footprint.
//
//nolint:gocritic // The SDK preserves this value input and its snapshot boundary.
func (r *ReadSet) Require(ref manifest.DependencyRef) {
	r.require(new(ref), false)
}

// RequireMaterializer retains a supplier's status-aware readiness assessment.
func (r *ReadSet) RequireMaterializer(id manifest.NamedResource) {
	r.require(new(manifest.DependencyRef{NamedResource: id}), true)
}

func (r *ReadSet) require(refValue *manifest.DependencyRef, materializer bool) {
	ref := *refValue
	input := r.input(ref.NamedResource)
	input.required, input.qualification = true, false
	if !input.gate {
		input.Ref.ReadyExpr, input.gate = ref.ReadyExpr, true
		input.Ref.Artifact, input.Ref.ArtifactOnly, input.Ref.ChartSource = ref.Artifact, ref.ArtifactOnly, ref.ChartSource
		input.Ref.RequiresDeclaration = ref.RequiresDeclaration
		input.materializer = materializer
		return
	}
	if sameReadinessGate(new(input.Ref), new(ref)) && input.materializer == materializer {
		return
	}
	for gate := &r.details(input).gates; ; gate = &(*gate).next {
		if *gate == nil {
			*gate = &readinessGate{ref: ref, materializer: materializer}
			return
		}
		if sameReadinessGate(&(*gate).ref, &ref) && (*gate).materializer == materializer {
			return
		}
	}
}

// Gates enumerates the retained readiness assessments.
func (r *ReadSet) Gates() iter.Seq[Gate] {
	return func(yield func(Gate) bool) {
		for input := r.inputs; input != nil; input = input.next {
			if !input.gate {
				continue
			}
			if !yield(Gate{DependencyRef: input.Ref, Materializer: input.materializer}) {
				return
			}
			details := input.details.Load()
			if details == nil {
				continue
			}
			for gate := details.gates; gate != nil; gate = gate.next {
				if !yield(Gate{DependencyRef: gate.ref, Materializer: gate.materializer}) {
					return
				}
			}
		}
	}
}

// ClearToleratedCRDs starts a new pass over the retained gates.
func (r *ReadSet) ClearToleratedCRDs() {
	if !r.hasToleratedCRDs {
		return
	}
	r.hasToleratedCRDs = false
	for input := r.inputs; input != nil; input = input.next {
		input.toleratedCRD = false
	}
}

// RecordToleratedCRD requires a gate already retained for id.
func (r *ReadSet) RecordToleratedCRD(id manifest.NamedResource) {
	r.findInput(id).toleratedCRD = true
	r.hasToleratedCRDs = true
}

// ToleratedCRDs yields the missing declarations admitted in the latest gate pass.
func (r *ReadSet) ToleratedCRDs() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if !r.hasToleratedCRDs {
			return
		}
		for input := r.inputs; input != nil; input = input.next {
			if input.toleratedCRD && !yield(input.Ref.NamedResource) {
				return
			}
		}
	}
}

// Required enumerates the required inputs of the accepted execution.
func (r *ReadSet) Required() iter.Seq2[manifest.NamedResource, bool] {
	return func(yield func(manifest.NamedResource, bool) bool) {
		if r == nil {
			return
		}
		for input := r.inputs; input != nil; input = input.next {
			if input.required && !yield(input.Ref.NamedResource, input.qualification) {
				return
			}
		}
	}
}

// RequireData records a required semantic input without imposing readiness.
func (r *ReadSet) RequireData(id manifest.NamedResource) {
	input := r.input(id)
	input.required, input.qualification = true, false
}

// OrderingEdge retains an effective prerequisite and its edge-specific expression.
type OrderingEdge struct {
	Target    manifest.NamedResource
	ReadyExpr string
}

// OrderingEdgeFor retains the target and optional readiness expression of a captured dependency.
func OrderingEdgeFor(dep *manifest.DependencyRef) OrderingEdge {
	edge := OrderingEdge{Target: dep.NamedResource}
	if dep.ReadyExpr != nil {
		edge.ReadyExpr = *dep.ReadyExpr
	}
	return edge
}

// Compare orders edges by target and readiness expression.
//
//nolint:gocritic // Sorting and searching both consume immutable value keys.
func (e OrderingEdge) Compare(other OrderingEdge) int {
	if order := e.Target.Compare(other.Target); order != 0 {
		return order
	}
	return strings.Compare(e.ReadyExpr, other.ReadyExpr)
}

// OrderingGates captures the gates of the effective declaration.
func OrderingGates(obj manifest.BaseManifest, reads *ReadSet) []manifest.DependencyRef {
	references := func(yield func(manifest.Reference) bool) {
		if obj.Suspended() {
			return
		}
		for ref := range manifest.References(obj, manifest.ReferenceAll) {
			if ref.Ordering && !yield(ref) {
				return
			}
		}
	}
	return SelectGates(references, manifest.GateInputs, 0, reads)
}

// SelectGates retains the authored order and applies the checkpoint's content mask.
func SelectGates(
	references iter.Seq[manifest.Reference], stage manifest.GateStage, capacity int, reads *ReadSet,
) []manifest.DependencyRef {
	if reads != nil && stage == manifest.GateInputs {
		reads.AssessOrdering()
	}
	var deps []manifest.DependencyRef
	for ref := range references {
		if ref.Optional || ref.Gate&stage == 0 {
			continue
		}
		if deps == nil {
			deps = make([]manifest.DependencyRef, 0, capacity)
		}
		if reads != nil && ref.Ordering && stage == manifest.GateInputs {
			edge := OrderingEdgeFor(&ref.DependencyRef)
			reads.RequireOrdering(&edge)
		}
		dep := ref.DependencyRef
		dep.RequiresDeclaration = dep.RequiresDeclaration || ref.Ordering
		dep.Artifact = dep.Artifact && ref.ArtifactStages&stage != 0
		deps = append(deps, dep)
	}
	return deps
}

// RequireOrdering retains readiness demand from the effective declaration.
func (r *ReadSet) RequireOrdering(edge *OrderingEdge) {
	r.orderingAssessed, r.hasOrdering = true, true
	input := r.input(edge.Target)
	input.required, input.qualification, input.ordering = true, false, true
	if edge.ReadyExpr == "" {
		input.orderingDefault = true
		return
	}
	details := r.details(input)
	if !slices.Contains(details.orderingExprs, edge.ReadyExpr) {
		details.orderingExprs = append(details.orderingExprs, edge.ReadyExpr)
	}
}

// AssessOrdering records that an empty ordering footprint is authoritative.
func (r *ReadSet) AssessOrdering() { r.orderingAssessed = true }

// HasOrdering reports whether the capture contains any ordering edges.
func (r *ReadSet) HasOrdering() bool { return r != nil && r.hasOrdering }

// OrderingAssessed distinguishes an empty assessment from one still in preparation.
func (r *ReadSet) OrderingAssessed() bool { return r != nil && r.orderingAssessed }

// RequiresOrdering identifies ordering among retained required inputs.
func (r *ReadSet) RequiresOrdering(id manifest.NamedResource) bool {
	input := r.findInput(id)
	return input != nil && input.ordering
}

// Ordering yields the effective declaration dependencies.
func (r *ReadSet) Ordering() iter.Seq[OrderingEdge] {
	return func(yield func(OrderingEdge) bool) {
		for input := r.inputs; input != nil; input = input.next {
			if !input.ordering {
				continue
			}
			id := input.Ref.NamedResource
			if input.orderingDefault && !yield(OrderingEdge{Target: id}) {
				return
			}
			details := input.details.Load()
			if details == nil {
				continue
			}
			for _, expr := range details.orderingExprs {
				if !yield(OrderingEdge{Target: id, ReadyExpr: expr}) {
					return
				}
			}
		}
	}
}

// RequireQualification retains demand without authorizing an ordinary producer body.
func (r *ReadSet) RequireQualification(id manifest.NamedResource) {
	input := r.input(id)
	if !input.required {
		input.required, input.qualification = true, true
	}
}

// CarryWarnings MUST replace prior diagnostics, including an empty projection.
//
//nolint:gocritic // The SDK preserves this value input and its snapshot boundary.
func (r *ReadSet) CarryWarnings(previous RenderedOutput) {
	current := r.warnings
	{
		warningValues := previous.warnings
		for warningIndex := range warningValues {
			warning := warningValues[warningIndex]
			if warning.Category == manifest.WarnOmittedValues ||
				warning.Category == manifest.WarnUnresolvedSubstitution {
				continue
			}
			if slices.ContainsFunc(current, func(fresh manifest.Warning) bool {
				return fresh.Resource == warning.Resource && fresh.Category == warning.Category
			}) {
				continue
			}
			r.AddWarning(warning)
		}
	}
}

// AddWarning retains a render advisory in this execution's accepted bundle.
//
//nolint:gocritic // The SDK preserves this value input and its snapshot boundary.
func (r *ReadSet) AddWarning(warning manifest.Warning) {
	warning.Detail = slices.Clone(warning.Detail)
	warning.Related = slices.Clone(warning.Related)
	r.warnings = append(r.warnings, warning)
}

// ProducerPublished reports whether the captured declaration producer supplied an inventory.
func (r *ReadSet) ProducerPublished(id manifest.NamedResource) bool {
	input := r.findInput(id)
	return input != nil && input.producer != 0
}

// ProducerSettled follows the publication captured by the current assessment.
func (r *ReadSet) ProducerSettled(id manifest.NamedResource) bool {
	input := r.findInput(id)
	return input != nil && input.settled
}

// DeclarationProducers retains observed omission without authorizing indexed bytes.
func (r *ReadSet) DeclarationProducers(id manifest.NamedResource) []manifest.NamedResource {
	result := productionResult{reads: r, captureTarget: true, retainOmitted: true, watch: true}
	r.store.visitProductions(id, nil, &result)
	var owners []manifest.NamedResource
	for i := range result.out {
		owner := r.Materializer(id, result.out[i])
		if owner != (manifest.NamedResource{}) && owner != id && !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
	}
	return owners
}
