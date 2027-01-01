package diff

import (
	"cmp"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type pair struct {
	Parent             Parent
	Resource           manifest.NamedResource
	APIVersion         string
	OldPos, NewPos     int
	Old, New           map[string]any
	OldChart, NewChart string
	ProducerChange     *producerTransition
	Serialized         [2][]byte
	Status             ChangeStatus
	ContentChanged     bool
}

type producerTransition struct {
	From, To manifest.DiagnosticIdentity
}

type pairIndex struct {
	byIdentity map[manifest.NamedResource]int
	entries    []pair
	originals  [2][]Doc
	competing  [2]map[producerOccurrence]bool
	warnings   []manifest.Warning
}

type producerOccurrence struct {
	entry int
	id    manifest.NamedResource
}

func prepare(left, right []Doc, opts *Options) prepared {
	index := pairIndex{
		byIdentity: make(map[manifest.NamedResource]int, len(left)+len(right)),
		entries:    make([]pair, 0, len(left)+len(right)),
		originals:  [2][]Doc{left, right},
	}
	for side, docs := range index.originals {
		normalized := normalizeDocs(docs, opts.StripAttrs, opts.StripFields, opts.Normalize)
		for i := range docs {
			doc := docs[i].Manifest
			if normalized != nil {
				doc = normalized[i]
			}
			index.add(side, i, doc, opts.subjects[side])
		}
	}
	refineGenerated(index.byIdentity, index.entries, index.originals)
	out := index.entries
	if len(out) != len(index.byIdentity) {
		out = slices.DeleteFunc(out, func(p pair) bool {
			_, keep := index.byIdentity[p.Resource]
			return !keep
		})
	}
	for i := range out {
		p := &out[i]
		if p.Old != nil && p.New != nil {
			from, to := left[p.OldPos].Producer, right[p.NewPos].Producer
			if from.ID != to.ID {
				p.ProducerChange = &producerTransition{
					From: producerSubject(&from, opts.subjects[0]),
					To:   producerSubject(&to, opts.subjects[1]),
				}
				p.Old, p.New = WithoutOwnerLabels(p.Old), WithoutOwnerLabels(p.New)
			}
		}
	}
	slices.SortFunc(out, func(a, b pair) int {
		return cmp.Or(a.Parent.Compare(b.Parent.NamedResource), a.Resource.Compare(b.Resource))
	})
	slices.SortFunc(index.warnings, manifest.CompareWarning)
	return prepared{
		Pairs:    out,
		Warnings: index.warnings,
		Subjects: opts.subjects,
	}
}

func (ix *pairIndex) add(
	sideIndex, pos int,
	doc map[string]any,
	subjects map[manifest.NamedResource]manifest.DiagnosticIdentity,
) {
	resource := manifest.DocIdentity(doc)
	entry, ok := ix.byIdentity[resource]
	if !ok {
		entry = len(ix.entries)
		ix.entries = append(ix.entries, pair{
			Resource: resource, OldPos: len(ix.originals[0]), NewPos: len(ix.originals[1]),
		})
		ix.byIdentity[resource] = entry
	}
	p := &ix.entries[entry]
	dst, chart, dstPos := &p.Old, &p.OldChart, &p.OldPos
	if sideIndex == 1 {
		dst, chart, dstPos = &p.New, &p.NewChart, &p.NewPos
	}
	original := &ix.originals[sideIndex][pos]
	if *dst != nil {
		prev, next := ix.originals[sideIndex][*dstPos].Producer.ID, original.Producer.ID
		if prev == next || ix.seenCompetitor(sideIndex, entry, prev, next) {
			parent := original.Parent.String()
			if subject, found := subjects[original.Parent.NamedResource]; found {
				parent = subject.String()
			}
			ix.warnings = append(ix.warnings, manifest.Warning{
				Resource: resource, Category: manifest.WarnDuplicateDocument,
				Message: "duplicate document shadows an earlier document",
				Detail: []string{
					"side: " + string([2]side{sideOrig, sideCurrent}[sideIndex]), "parent: " + parent,
					"parent path: " + original.Parent.Path, "apiVersion: " + manifest.DocAPIVersion(original.Manifest),
				},
			})
		}
		if prev != next && !store.PreferProducer(next, prev) {
			return
		}
	}
	*dst, *chart, *dstPos = doc, chartLabel(original.Manifest), pos
	p.Parent, p.APIVersion = original.Parent, manifest.DocAPIVersion(doc)
}

func (ix *pairIndex) seenCompetitor(side, entry int, previous, next manifest.NamedResource) bool {
	if ix.competing[side] == nil {
		ix.competing[side] = make(map[producerOccurrence]bool)
	}
	seen := ix.competing[side]
	candidate := producerOccurrence{entry: entry, id: next}
	duplicate := seen[candidate]
	seen[producerOccurrence{entry: entry, id: previous}] = true
	seen[candidate] = true
	return duplicate
}

func producerSubject(
	actual *manifest.DiagnosticIdentity,
	subjects map[manifest.NamedResource]manifest.DiagnosticIdentity,
) manifest.DiagnosticIdentity {
	if subject, ok := subjects[actual.ID]; ok && actual.ID != (manifest.NamedResource{}) {
		return subject
	}
	return *actual
}

// WithoutOwnerLabels removes producer stamps and empty label maps for comparison.
func WithoutOwnerLabels(doc map[string]any) map[string]any {
	return manifest.WithoutOwnershipLabels(doc)
}
