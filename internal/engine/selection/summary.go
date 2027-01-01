package selection

import (
	"iter"

	"github.com/home-operations/flate/pkg/manifest"
)

// ReportCounts requires unchanged-parent evidence before counting unpublished declarations.
func (s *Snapshot) ReportCounts(request Request) map[string]int {
	counts := map[string]int{}
	for info := range manifest.Kinds() {
		if !info.Render {
			continue
		}
		for _, object := range s.Store.ListObjects(info.Group, info.Kind) {
			if s.Store.Policy(object.Named()).Report {
				counts[info.Kind]++
			}
		}
	}
	for object := range s.UnchangedDeclarations(request) {
		counts[object.Named().Kind]++
	}
	return counts
}

// UnchangedDeclarations MUST retain current parent authority throughout iteration.
func (s *Snapshot) UnchangedDeclarations(request Request) iter.Seq[manifest.BaseManifest] {
	return func(yield func(manifest.BaseManifest) bool) {
		side := selectionSide{run: *s, request: request}
		if s.Decision != nil && s.Facts != nil && s.Store != nil {
			side.reads.Init(s.Store, manifest.BootstrapSourceID, nil)
			defer side.reads.Retire()
		}
		side.unchangedFiles(func(id manifest.NamedResource) bool {
			return id.KindInfo().Render && !id.ReportHidden()
		})(yield)
	}
}

func (s *selectionSide) unchangedFiles(include func(manifest.NamedResource) bool) iter.Seq[manifest.BaseManifest] {
	return func(yield func(manifest.BaseManifest) bool) {
		if s.run.Index == nil {
			return
		}
		for id := range s.run.Index.Records {
			if !include(id) || s.run.Store.GetObject(id) != nil {
				continue
			}
			record := s.run.Index.Records[id]
			if record.File == "" {
				continue
			}
			if obj := s.unchangedDeclaration(id, &record); obj != nil && !yield(obj) {
				return
			}
		}
	}
}
