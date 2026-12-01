package depwait

import (
	"slices"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// MissingPolicy MUST remain immutable after construction.
type MissingPolicy struct {
	kinds []string
}

// NewMissingPolicy MUST snapshot selections before concurrent assessment.
func NewMissingPolicy(kinds []string) *MissingPolicy {
	return &MissingPolicy{kinds: slices.Clone(kinds)}
}

// Admission MUST project values policy without importing values into selection.
func (p *MissingPolicy) Admission(ref *manifest.Reference, input *store.ReferenceFacts) selection.InputAdmission {
	if !ref.NamedResource.KindInfo().Data {
		if ref.Optional || p.allowsMissingDeclaration(ref.NamedResource) {
			return selection.OptionalInput
		}
		return selection.RequiredInput
	}
	demand := values.ObjectDemand
	if ref.Use == resourcesetinput.DataUse {
		demand = 0
	}
	result := values.Resolve(
		&values.ResolveRequest{Reference: *ref, Facts: *input, Permission: p, Demand: demand},
	)
	if demand == 0 && result.Materialized() || demand != 0 && result.Present() {
		return selection.AvailableInput
	}
	if demand == 0 && result.Effect() == values.Omitted || demand != 0 && result.Admitted() {
		return selection.OptionalInput
	}
	return selection.RequiredInput
}

// AllowsKind MUST share the invocation selection with source acquisition.
func (p *MissingPolicy) AllowsKind(kind string) bool {
	return slices.Contains(p.kinds, kind)
}

func (p *MissingPolicy) allowsMissingDeclaration(id manifest.NamedResource) bool {
	return id.IsCRD() && p.AllowsKind(id.Kind)
}
