package selection

import (
	"cmp"
	"iter"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// Prediction describes a declaration that exists only as discovery evidence.
type Prediction struct {
	References     iter.Seq[manifest.Reference]
	Parent         manifest.NamedResource
	ParentOptional bool
}

// Predictions retains diagnostic membership without admitting declarations for execution.
func (s *Snapshot) Predictions() iter.Seq2[manifest.NamedResource, Prediction] {
	return func(yield func(manifest.NamedResource, Prediction) bool) {
		if s.Facts == nil || len(s.Failed) == 0 {
			return
		}
		var reads store.ReadSet
		reads.Init(s.Store, manifest.BootstrapSourceID, nil)
		defer reads.Retire()
		for id := range s.Index.Files() {
			prediction := s.prediction(id, &reads)
			if prediction.References != nil && !yield(id, prediction) {
				return
			}
		}
	}
}

func (s *Snapshot) prediction(id manifest.NamedResource, reads *store.ReadSet) Prediction {
	kind := id.KindInfo()
	if !kind.Discovery && !kind.Render {
		return Prediction{}
	}
	if _, known := s.Store.GetStatus(id); known {
		return Prediction{}
	}
	evidence := CaptureRoot(s.Facts.RootEvidence(id, reads), reads, s.Index)
	parent, _ := s.Store.Parent(id, s.Index)
	parent = cmp.Or(parent, Root(evidence).Owner)
	if evidence.Scope.NativeOperand {
		parent = cmp.Or(parent, s.Entry.Producer)
	}
	failure, failed := s.Failed[parent]
	hidden := parent.ReportHidden()
	switch {
	case !failed:
		return Prediction{}
	case !kind.Discovery && !hidden:
		// Visible producers own diagnostics for their unmaterialized render-only children.
		return Prediction{}
	case hidden:
		// Synthetic entry parents have no emitted declaration to require.
	case s.Store.EmissionOwner(parent) == (manifest.NamedResource{}):
		return Prediction{}
	case CaptureRoot(s.Facts.RootEvidence(parent, reads), reads, s.Index).Occurrence.Declaration.File == "":
		return Prediction{}
	}
	occurrence := evidence.Occurrence
	occurrence.Identity = id
	if occurrence.Object == nil && occurrence.Witness == nil {
		record, _ := s.Index.Lookup(id)
		occurrence.Object = record.Declaration
	}
	optional := hidden || occurrence.Declaration.File == "" ||
		failure.Outcome() != store.OutcomeBlocked
	return Prediction{
		Parent:         parent,
		ParentOptional: optional,
		References: func(yield func(manifest.Reference) bool) {
			occurrence.VisitReferences(manifest.ReferenceAll, yield)
		},
	}
}
