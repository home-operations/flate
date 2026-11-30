package selection

import (
	"cmp"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/pkg/manifest"
)

// ReferenceEvidence holds the inputs for choosing the current declaration's references.
type ReferenceEvidence struct {
	Declaration  manifest.BaseManifest
	Incoming     manifest.BaseManifest
	Indexed      manifest.BaseManifest
	Candidate    manifest.BaseManifest
	Projected    bool
	Eager        bool
	Supported    bool
	ReadAuthored bool
	Project      interface {
		ProducerFacts(manifest.BaseManifest) ProducerFacts
	}
}

func (e *ReferenceEvidence) currentOccurrence(object manifest.BaseManifest, o *OccurrenceFacts) bool {
	if !o.CatalogKnown {
		return false
	}
	if e.Projected {
		return e.Indexed != nil && object == e.Indexed && o.Object == e.Indexed
	}
	if e.Eager {
		return false
	}
	switch object {
	case nil, o.Object, o.Catalog, e.Indexed, e.Candidate:
		return true
	default:
		return e.Supported
	}
}

func (e *ReferenceEvidence) usesAuthoredReferences(occurrence *OccurrenceFacts) bool {
	if e.Projected || !occurrence.AllowAuthored {
		return false
	}
	return e.ReadAuthored && !occurrence.RequiresBuild
}

// Walk prefers current evidence and calls fallback only when needed.
func (e *ReferenceEvidence) Walk(
	occurrence *OccurrenceFacts,
	view manifest.ReferenceView,
	fallback func() (manifest.BaseManifest, []manifest.NamedResource),
	yield func(manifest.Reference) bool,
) bool {
	if e.Incoming != nil {
		return e.walkCurrent(e.Incoming, view, yield)
	}
	object := cmp.Or(e.Declaration, e.Indexed)
	if e.currentOccurrence(object, occurrence) {
		return occurrence.walkReferences(view, yield)
	}
	if e.usesAuthoredReferences(occurrence) {
		authored := *occurrence
		authored.Refs = authored.Refs[:len(authored.Refs)-authored.DerivedInputs]
		return authored.walkReferences(view, yield)
	}
	if object == nil && e.Projected {
		object = e.Candidate
	}
	if object != nil {
		return e.walkCurrent(object, view, yield)
	}
	object, refs := fallback()
	if object != nil {
		return e.walkCurrent(object, view, yield)
	}
	for _, id := range refs {
		if !yield(manifest.Reference{NamedResource: id, Content: true}) {
			return false
		}
	}
	return true
}

func (e *ReferenceEvidence) walkCurrent(
	object manifest.BaseManifest, view manifest.ReferenceView, yield func(manifest.Reference) bool,
) bool {
	if !walkObjectReferences(object, view, yield) {
		return false
	}
	if object.Named().Kind != manifest.KindResourceSet {
		return true
	}
	var inputs []manifest.TemplateInput
	if e.Project != nil {
		inputs = e.Project.ProducerFacts(object).Occurrence.TemplateInputs
	} else {
		projection, _ := manifest.ProjectProducer(object, nil)
		inputs = projection.Inputs
	}
	for i := range inputs {
		input := &inputs[i]
		if input.Reader == object.Named() && input.Reference.Use == resourcesetinput.DataUse &&
			!input.UnresolvedPath && !yield(input.Reference) {
			return false
		}
	}
	return true
}

func walkObjectReferences(
	object manifest.BaseManifest,
	view manifest.ReferenceView,
	yield func(manifest.Reference) bool,
) bool {
	for ref := range manifest.References(object, view) {
		if !yield(ref) {
			return false
		}
	}
	return true
}
