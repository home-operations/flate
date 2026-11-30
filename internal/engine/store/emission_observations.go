package store

import (
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

type emissionObservations struct {
	incoming      []incomingObservation
	sources       []sourceAdmissionObservation
	unsettled     []unsettledObservation
	candidates    []candidateObservation
	materializers []materializerObservation
	children      []childrenObservation
}

type incomingObservation struct {
	child       Child
	index       *manifest.DiscoveryIndex
	productions []manifest.Production
}

type sourceAdmissionObservation struct {
	id, source manifest.NamedResource
	admitted   bool
}

type unsettledObservation struct {
	id        manifest.NamedResource
	producers []manifest.NamedResource
}

type candidateObservation struct {
	group, kind string
	index       *manifest.DiscoveryIndex
	prospective map[manifest.NamedResource]bool
	objects     []manifest.BaseManifest
}

type materializerObservation struct {
	group, kind string
	objects     []manifest.BaseManifest
}

// MaterializerObjects observes kind membership without acquiring authority for every candidate.
func (r *ReadSet) MaterializerObjects(group, kind string) []manifest.BaseManifest {
	objects, generation := r.store.listKindObjects(group, kind)
	if r.emission != nil {
		r.observe(r.input(manifest.NamedResource{Group: group, Kind: kind}), bucketFacet, generation)
		r.emission.materializers = append(r.emission.materializers, materializerObservation{group, kind, objects})
	}
	return objects
}

type childrenObservation struct {
	id       manifest.NamedResource
	children []Child
	reads    *ReadSet
}

// TrackEmission retains the query results needed to refresh accepted admission.
func (r *ReadSet) TrackEmission() {
	r.emission = new(emissionObservations)
}

// RefreshEmission returns current selection evidence with the same observed content.
// It MUST NOT be used as publication authority.
func (r *ReadSet) RefreshEmission(incoming func(manifest.NamedResource) *Child) (*ReadSet, bool) {
	if r.Valid() {
		return r, true
	}
	if r.emission == nil {
		return nil, false
	}
	current := new(ReadSet)
	current.Init(r.store, r.id, nil)
	current.SetWork(r.work)
	current.TrackEmission()
	if !current.matchEmission(r, incoming) {
		current.Retire()
		return nil, false
	}
	return current, true
}

func (r *ReadSet) matchEmission(previous *ReadSet, incoming func(manifest.NamedResource) *Child) bool {
	for input := previous.inputs; input != nil; input = input.next {
		if !r.matchEmissionInput(previous, input, incoming) {
			return false
		}
	}
	if !r.matchEmissionQueries(previous.emission) {
		return false
	}
	for input := previous.inputs; input != nil; input = input.next {
		if !r.matchEmissionRegistrations(input) {
			return false
		}
	}
	return r.Valid()
}

func (r *ReadSet) matchEmissionInput(
	previous *ReadSet, input *Input, incoming func(manifest.NamedResource) *Child,
) bool {
	id := input.Ref.NamedResource
	details := input.details.Load()
	if input.derived&capturedObject != 0 {
		current := r.input(id)
		current.declaration = current.declaration || input.declaration
		if current.derived&capturedObject == 0 {
			current.presenceOnly = input.presenceOnly
		}
		r.capture(current)
		if (input.object.head == nil || !input.objectCurrent()) && !current.view.sameAdmissionInput(input) &&
			!previous.publishedIncoming(input, incoming(id), &current.view) {
			return false
		}
	}
	if !r.matchesDemand(id, input) {
		return false
	}
	return r.matchesReadiness(id, input, details) && r.matchesInputDetails(input, details, false)
}

func (c *capture) sameAdmissionInput(input *Input) bool {
	previous := &input.view
	if input.presenceOnly {
		return (c.declaration() == nil) == (previous.declaration() == nil)
	}
	return c.sameAdmissionOwner(previous) && c.sameAdmissionState(previous) &&
		c.sameAdmissionSupport(previous) && SameAdmissionChild(new(c.child.input()), new(previous.child.input()))
}

func (c *capture) sameAdmissionOwner(previous *capture) bool {
	return c.owner == previous.owner && c.bound == previous.bound && c.composed == previous.composed &&
		c.excluded == previous.excluded
}

func (c *capture) sameAdmissionState(previous *capture) bool {
	return c.accepted == previous.accepted && c.independent == previous.independent &&
		c.classified == previous.classified && c.sameAdmissionReadiness(previous)
}

func (c *capture) sameAdmissionReadiness(previous *capture) bool {
	return c.samePreflight(previous) && c.producerKnown == previous.producerKnown
}

func (c *capture) sameAdmissionSupport(previous *capture) bool {
	return sameAdmissionAuthority(c.binding, previous.binding) && sameAdmissionAuthority(c.support, previous.support) &&
		c.source.equal(&previous.source) && sameAdmissionReference(c.reference, previous.reference)
}

func sameAdmissionAuthority(a, b *Input) bool {
	return a == b || a != nil && b != nil && a.Ref.NamedResource == b.Ref.NamedResource
}

func sameAdmissionReference(a, b *Declaration) bool {
	if a == b {
		return true
	}
	return a != nil && b != nil && a.InputPath == b.InputPath && a.Ordinal == b.Ordinal &&
		SameAdmissionChild(new(a.child()), new(b.child()))
}

func (r *ReadSet) matchEmissionQueries(observations *emissionObservations) bool {
	for i := range observations.incoming {
		query := &observations.incoming[i]
		if !slices.Equal(query.productions, r.IncomingProductions(query.child, query.index)) {
			return false
		}
	}
	for i := range observations.sources {
		query := &observations.sources[i]
		r.Capture(r.input(query.id))
		if r.SourceAdmission(query.id, query.source) != query.admitted {
			return false
		}
	}
	for _, query := range observations.unsettled {
		if !slices.Equal(query.producers, r.UnsettledProducers(query.id)) {
			return false
		}
	}
	for _, query := range observations.candidates {
		objects := r.ListProductionCandidates(query.group, query.kind, query.index, query.prospective)
		if !slices.EqualFunc(query.objects, objects, manifest.Equal) {
			return false
		}
	}
	for _, query := range observations.materializers {
		if !slices.EqualFunc(query.objects, r.MaterializerObjects(query.group, query.kind), manifest.Equal) {
			return false
		}
	}
	for i := range observations.children {
		query := &observations.children[i]
		children := r.EmissionChildren(query.id)
		if !slices.EqualFunc(query.children, children, Child.equal) {
			return false
		}
	}
	return true
}

func (r *ReadSet) matchEmissionRegistrations(previous *Input) bool {
	current := r.findInput(previous.Ref.NamedResource)
	for kind := objectFacet; kind <= reconciliationFacet; kind++ {
		before := previous.cell(kind)
		if before == nil || before.head == nil {
			continue
		}
		if current != nil {
			if after := current.cell(kind); after != nil && after.head != nil {
				continue
			}
		}
		if kind != producerFacet || !before.current() {
			return false
		}
		r.captureProducer(previous.Ref.NamedResource, previous.watchProducer)
		if !before.current() {
			return false
		}
	}
	return true
}

func (sh *shard) visibleEmissionLocked(id manifest.NamedResource, reads *ReadSet) *Emission {
	slot := sh.slots[id]
	if slot == nil {
		return nil
	}
	visible := slot.visible.Load()
	if !visible && reads == nil {
		return nil
	}
	inventory := slot.current.Load()
	if reads != nil {
		reads.sampleProducer(slot, inventory, true)
	}
	if !visible {
		return nil
	}
	return inventory
}

func (e *Emission) validOutput() bool {
	return e != nil && e.OutputReads.Valid()
}

// EmissionChildren borrows the visible inventory while its output reads remain valid.
func (s *Store) EmissionChildren(id manifest.NamedResource) []Child {
	return s.emissionChildren(id, nil)
}

// EmissionChildren captures the inventory and the authority for the returned children.
func (r *ReadSet) EmissionChildren(id manifest.NamedResource) []Child {
	return r.store.emissionChildren(id, r)
}

func (s *Store) emissionChildren(id manifest.NamedResource, reads *ReadSet) []Child {
	sh := s.shardFor(id)
	sh.mu.RLock()
	generation := sh.artifacts[id].generation
	inventory := sh.visibleEmissionLocked(id, reads)
	sh.mu.RUnlock()
	if reads != nil {
		reads.activateProducers()
		reads.observe(reads.input(id), contentFacet, generation)
	}
	var children []Child
	var support *ReadSet
	if inventory.validOutput() {
		children, support = inventory.Children, inventory.OutputReads
	}
	if reads != nil && reads.emission != nil {
		reads.emission.children = append(reads.emission.children, childrenObservation{id, children, support})
	}
	return children
}

// DeclarationDocument returns the document and declaration from the same authority.
//
//nolint:gocritic // The declaration and document share captured authority.
func (s *Store) DeclarationDocument(id manifest.NamedResource) (manifest.BaseManifest, map[string]any) {
	sh := s.shardFor(id)
	sh.mu.RLock()
	var view capture
	sh.captureLocked(id, new(sh.cells[id]), &view)
	sh.mu.RUnlock()
	return new(view).declaration(), view.child.Doc
}
