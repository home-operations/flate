package store

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/home-operations/flate/pkg/manifest"
)

func prepareEmission(next, prev *Emission, prepared []admission, byID map[manifest.NamedResource]int) *Emission {
	prev = usablePreviousEmission(next, prev, prepared, byID)
	e := *next
	e.entriesOwned = false
	e.validated = new(atomic.Pointer[manifest.BaseManifest])
	e.shadowed = nil
	if prev != nil {
		e.shadowed = slices.Clone(prev.shadowed)
	}
	if (next.Complete || len(next.Failures) != 0) && !e.shadows(new(next.binding)) {
		e.shadowed = append(e.shadowed, next.binding)
	}
	e.previous = nil
	capacity := len(prepared)
	if prev != nil && !next.Complete && len(next.Failures) == 0 {
		capacity += len(prev.entries)
	}
	e.entries = make([]admission, 0, capacity)
	e.Children, e.payloadReads, e.borrowed = nil, nil, nil
	e.Manifests = slices.Clone(next.Manifests)
	e.Failures = slices.Clone(next.Failures)
	e.Unreadable = slices.Clone(next.Unreadable)
	clear(byID)
	{
		aValues5 := prepared
		for i := range aValues5 {
			a := aValues5[i]
			byID[a.child.Obj.Named()] = i
		}
	}
	// Stable positions retain reverse membership offsets independently of document order.
	if prev != nil {
		e.retainPreviousEntries(next, prev, prepared, byID)
	}
	e.appendPreparedEntries(prepared, byID)
	if len(e.entries) > 0 {
		e.bindEntryReads()
	}
	inherited := prev != nil &&
		slices.EqualFunc(next.Manifests, prev.Manifests, func(a, b manifest.DocOccurrence) bool {
			return a.Ordinal == b.Ordinal && manifest.ValueEqual(a.Document, b.Document)
		})
	if inherited &&
		(!next.Complete || slices.EqualFunc(prev.entries, e.entries, func(a, b admission) bool { return a.child.Obj.Named() == b.child.Obj.Named() })) {
		e.documentOwners = prev.documentOwners
	} else {
		e.documentOwners = bindDocuments(next.Manifests, prepared)
	}
	if !next.Complete && len(next.Failures) == 0 && prev != nil {
		if !inherited {
			e.retainPreviousDocuments(prev, prepared)
		}
		e.retainPreviousCoverage(prev)
	}
	return &e
}

func bindDocuments(docs []manifest.DocOccurrence, entries []admission) []manifest.NamedResource {
	byDocument := make(map[manifest.NamedResource][]admission, len(entries))
	{
		entryValues6 := entries
		for entryIndex5 := range entryValues6 {
			entry := entryValues6[entryIndex5]
			if entry.child.Doc != nil {
				key := manifest.DocIdentity(entry.child.Doc)
				byDocument[key] = append(byDocument[key], entry)
			}
		}
	}
	owners := make([]manifest.NamedResource, len(docs))
	for i, doc := range docs {
		{
			entryValues7 := byDocument[manifest.DocIdentity(doc.Document)]
			for entryIndex6 := range entryValues7 {
				entry := entryValues7[entryIndex6]
				if manifest.ValueEqual(doc.Document, entry.child.Doc) {
					owners[i] = entry.child.Obj.Named()
					break
				}
			}
		}
	}
	return owners
}

func sameMembership(a, b *Emission) bool {
	if a.family != b.family || len(a.entries) != len(b.entries) ||
		!slices.EqualFunc(a.shadowed, b.shadowed, func(a, b sourceBinding) bool { return a.equal(&b) }) ||
		!a.binding.equal(&b.binding) ||
		!slices.EqualFunc(a.coverage, b.coverage, func(a, b footprint) bool {
			return a.id == b.id && slices.Equal(a.record.Productions, b.record.Productions)
		}) {
		return false
	}
	{
		xValues := a.entries
		for i := range xValues {
			x := xValues[i]
			y := b.entries[i]
			if x.child.Obj.Named() != y.child.Obj.Named() || x.child.Generated != y.child.Generated ||
				!x.binding.equal(&y.binding) ||
				!slices.Equal(x.child.Productions, y.child.Productions) ||
				!manifest.LabelsEqual(
					x.child.Obj,
					y.child.Obj,
					[2]map[string]any{x.child.Doc, y.child.Doc},
					manifest.IsOwnershipLabel,
				) ||
				!slices.EqualFunc(
					x.targets,
					y.targets,
					func(a, b manifest.ProducerTarget) bool { return a.NamedResource == b.NamedResource },
				) {
				return false
			}
		}
	}
	return true
}

//nolint:gocritic // The slices callback contract requires value parameters.
func admissionEqual(a, b admission) bool {
	return a.binding.equal(&b.binding) && a.child.equal(b.child)
}

// SameAdmissionChild requires the declaration and its incoming authority to match.
func SameAdmissionChild(a, b *Child) bool {
	return sameIncomingAuthority(a, b) && a.equal(*b)
}

func sameIncomingAuthority(a, b *Child) bool {
	return a.Entry == b.Entry && a.SourceSupport == b.SourceSupport && a.policy == b.policy && a.Ordinal == b.Ordinal
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func (a Child) equal(b Child) bool {
	return a.sameEmission(b) && a.sameDeclaration(b)
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func (a Child) sameDeclaration(b Child) bool {
	if a.Origin() != b.Origin() || a.Generated != b.Generated || a.VisibleGeneration != b.VisibleGeneration {
		return false
	}
	return SameDeclarationContent(&a, &b)
}

// SameDeclarationContent compares immutable object, document, and ordered warning payloads.
func SameDeclarationContent(a, b *Child) bool {
	return manifest.Equal(a.Obj, b.Obj) && manifest.ValueEqual(a.Doc, b.Doc) && warningsEqual(a.Warnings, b.Warnings)
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func (a Child) sameEmission(b Child) bool {
	return slices.Equal(a.Productions, b.Productions) && a.payload == b.payload && a.output == b.output
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func semanticEqual(a, b Child) bool {
	if a.Doc == nil || b.Doc == nil {
		return semanticObjectsEqual(a, b)
	}
	if len(a.Doc) != len(b.Doc) {
		return false
	}
	for key, value := range a.Doc {
		other, ok := b.Doc[key]
		if !ok {
			return false
		}
		if key != "metadata" {
			if !manifest.ValueEqual(value, other) {
				return false
			}
			continue
		}
		am, aok := value.(map[string]any)
		bm, bok := other.(map[string]any)
		if !aok || !bok {
			return manifest.ValueEqual(value, other)
		}
		if !manifest.MapEqualExcept(am, bm, func(key string) bool { return key == "labels" }) {
			return false
		}
		if !manifest.LabelsEqual(nil, nil, [2]map[string]any{a.Doc, b.Doc}, manifest.IsOwnershipLabel) {
			return false
		}
	}
	return true
}

type annotatedManifest interface {
	GetAnnotations() map[string]string
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func semanticObjectsEqual(a, b Child) bool {
	if manifest.Equal(a.Obj, b.Obj) {
		return true
	}
	am, aok := a.Obj.(annotatedManifest)
	bm, bok := b.Obj.(annotatedManifest)
	if !aok || !bok {
		return false
	}
	if !maps.Equal(am.GetAnnotations(), bm.GetAnnotations()) {
		return false
	}
	if !manifest.LabelsEqual(a.Obj, b.Obj, [2]map[string]any{}, manifest.IsOwnershipLabel) {
		return false
	}
	ad, aerr := json.Marshal(a.Obj)
	bd, berr := json.Marshal(b.Obj)
	return aerr == nil && berr == nil && bytes.Equal(ad, bd)
}

func usablePreviousEmission(next, prev *Emission, prepared []admission, byID map[manifest.NamedResource]int) *Emission {
	if prev != nil && next.Complete && !prev.OutputReads.Valid() {
		{
			oldValues3 := prev.entries
			for oldIndex3 := range oldValues3 {
				old := oldValues3[oldIndex3]
				if i, ok := byID[old.child.Obj.Named()]; ok {
					prepared[i].objectHead, prepared[i].objectGeneration = old.objectHead, old.objectGeneration
					prepared[i].objectChanged = !reconcileEqual(prepared[i].child, old.child)
				}
			}
		}
		prev = nil
	}
	return prev
}

func (e *Emission) retainPreviousEntries(
	next, prev *Emission,
	prepared []admission,
	byID map[manifest.NamedResource]int,
) {
	{
		oldValues4 := prev.entries
		for oldIndex4 := range oldValues4 {
			old := oldValues4[oldIndex4]
			id := old.child.Obj.Named()
			if i, ok := byID[id]; ok {
				entry := prepared[i]
				if !next.Complete && entry.child.Generated && old.child.Doc != nil && !old.child.Generated {
					entry = old
				}
				entry.objectChanged = !reconcileEqual(entry.child, old.child)
				entry.changed = entry.child.Generated != old.child.Generated
				if !entry.changed &&
					(!manifest.Equal(entry.child.Obj, old.child.Obj) ||
						!manifest.ValueEqual(entry.child.Doc, old.child.Doc)) {
					entry.changed = entry.objectChanged || (entry.child.Doc == nil) != (old.child.Doc == nil) ||
						!semanticEqual(entry.child, old.child)
				}
				entry.objectHead = old.objectHead
				entry.objectGeneration = old.objectGeneration
				e.entries = append(e.entries, entry)
				delete(byID, id)
			} else if !next.Complete && len(next.Failures) == 0 && (!old.child.Generated || old.child.VisibleGeneration) {
				old.changed, old.objectChanged = false, false
				e.entries = append(e.entries, old)
			}
		}
	}
}

func (e *Emission) appendPreparedEntries(prepared []admission, byID map[manifest.NamedResource]int) {
	{
		aValues6 := prepared
		for aIndex4 := range aValues6 {
			a := aValues6[aIndex4]
			id := a.child.Obj.Named()
			if _, ok := byID[id]; ok {
				a.changed = true
				e.entries = append(e.entries, a)
				delete(byID, id)
			}
		}
	}
}

func (e *Emission) bindEntryReads() {
	e.Children = make([]Child, len(e.entries))
	{
		aValues7 := e.entries
		for i := range aValues7 {
			a := aValues7[i]
			e.Children[i] = a.child
			if reads := a.child.output; reads != nil {
				e.addPayloadReads(reads)
			}
		}
	}
}

func (e *Emission) addPayloadReads(reads *ReadSet) {
	if e.payloadReads == nil {
		e.payloadReads = reads
	} else if e.payloadReads != reads {
		if e.borrowed == nil {
			e.borrowed = make(map[*ReadSet]struct{})
		}
		e.borrowed[reads] = struct{}{}
	}
}

func (e *Emission) retainPreviousDocuments(prev *Emission, prepared []admission) {
	visited := make(map[manifest.NamedResource]struct{}, len(prepared))
	{
		entryValues5 := prepared
		for entryIndex4 := range entryValues5 {
			entry := entryValues5[entryIndex4]
			visited[entry.child.Obj.Named()] = struct{}{}
		}
	}
	available := make(map[manifest.NamedResource][]int, len(e.Manifests))
	for i, doc := range e.Manifests {
		key := manifest.DocIdentity(doc.Document)
		available[key] = append(available[key], i)
	}
	used := make([]bool, len(e.Manifests))
	originalsOwned := false
	retain := func(start, end int) {
		e.Manifests = append(e.Manifests, prev.Manifests[start:end]...)
		e.documentOwners = append(e.documentOwners, prev.documentOwners[start:end]...)
	}
	start := 0
	for i, doc := range prev.Manifests {
		owner := prev.documentOwners[i]
		_, replaced := visited[owner]
		if owner != (manifest.NamedResource{}) && replaced || e.consumePreviousDocument(doc, available, used) {
			retain(start, i)
			start = i + 1
			continue
		}
		if original := prev.Originals[i]; original != nil {
			if !originalsOwned {
				if e.Originals == nil {
					e.Originals = make(map[int]map[string]any)
				} else {
					e.Originals = maps.Clone(e.Originals)
				}
				originalsOwned = true
			}
			e.Originals[len(e.Manifests)+i-start] = original
		}
	}
	retain(start, len(prev.Manifests))
}

//nolint:gocritic // DocOccurrence preserves an immutable value snapshot across this boundary.
func (e *Emission) consumePreviousDocument(
	doc manifest.DocOccurrence,
	available map[manifest.NamedResource][]int,
	used []bool,
) bool {
	present := false
	for _, j := range available[manifest.DocIdentity(doc.Document)] {
		if !used[j] && manifest.ValueEqual(doc.Document, e.Manifests[j].Document) {
			used[j], present = true, true
			break
		}
	}
	return present
}

func (e *Emission) retainPreviousCoverage(prev *Emission) {
	// Successive partial publications borrow the same immutable discovery records.
	if len(e.coverage) == 0 {
		e.coverage = prev.coverage
		return
	}
	if len(prev.coverage) == 0 || len(e.coverage) == len(prev.coverage) && &e.coverage[0] == &prev.coverage[0] {
		return
	}
	e.coverage = slices.Clip(e.coverage)
	{
		oldValues5 := prev.coverage
		for oldIndex5 := range oldValues5 {
			old := oldValues5[oldIndex5]
			if !slices.ContainsFunc(e.coverage, func(f footprint) bool {
				return f.id == old.id && slices.Equal(f.record.Productions, old.record.Productions)
			}) {
				e.coverage = append(e.coverage, old)
			}
		}
	}
}

func warningsEqual(a, b []manifest.Warning) bool {
	return slices.EqualFunc(a, b, func(a, b manifest.Warning) bool { return manifest.CompareWarning(a, b) == 0 })
}
