package store

import (
	"iter"
	"slices"
	"sync/atomic"

	"github.com/home-operations/flate/pkg/manifest"
)

type facet uint8

const (
	objectFacet facet = iota + 1
	conditionFacet
	contentFacet
	revisionFacet
	originFacet
	acquisitionFacet
	producerFacet
	bucketFacet
	reconciliationFacet
)

type headKey struct {
	id    manifest.NamedResource
	facet facet
}

type registrationHead struct {
	generation     atomic.Uint64
	demand         atomic.Uint32
	first          atomic.Pointer[registration]
	selected       atomic.Pointer[producerSlot]
	position       atomic.Int64
	rendered       atomic.Pointer[RenderedOutput]
	assessments    [2]atomic.Pointer[acceptedAssessment]
	reconciliation atomic.Pointer[registrationHead]
	result         *registrationHead
	shard          *shard
	next           *registrationHead
	pending        atomic.Bool
	detached       atomic.Bool
	retained       atomic.Bool
	borrowed       atomic.Bool
	watch          *registration
}

func (sh *shard) installObjectHeadLocked(cell *objectCell) {
	if cell.links == nil {
		cell.links = sh.newHeadLocked(cell.generation)
		cell.links.demand.Store(uint32(cell.demand()))
	}
}

func (sh *shard) advanceObjectLocked(cell *objectCell) {
	sh.installObjectHeadLocked(cell)
	cell.authority = sh.enqueueLocked(cell.current().nextGeneration())
}

func (h *registrationHead) stamp() uint64 {
	if h.result != nil {
		if accepted := h.result.assessments[0].Load(); accepted != nil {
			return accepted.revision
		}
		return 0
	}
	generation := h.generation.Load()
	if slot := h.selected.Load(); slot != nil {
		// A selected slot MUST already own a published record.
		record := slot.current.Load()
		position := int(h.position.Load())
		if position < len(record.entries) && record.entries[position].objectHead == h {
			return max(generation, record.entries[position].objectGeneration)
		}
	}
	return generation
}

const (
	demandCaptured uint32 = 1 << 8
	demandMask            = demandCaptured - 1
)

// Demand describes controller authority in a captured generation.
type Demand uint8

// Readiness demand grants controller authority only when selection publishes that role.
const (
	DemandOrdinary Demand = 1 << iota
	DemandReadiness
	demandUnrestricted
)

// AuthorizesController includes implicit demand from an unrestricted store capture.
func (d Demand) AuthorizesController() bool {
	return d&(DemandOrdinary|DemandReadiness|demandUnrestricted) != 0
}

func (d Demand) comparable() Demand {
	if d&demandUnrestricted != 0 {
		return d&^demandUnrestricted | DemandOrdinary
	}
	return d
}

type registration struct {
	consumed   atomic.Bool
	demand     atomic.Uint32
	head       *registrationHead
	generation atomic.Uint64
	owner      *ReadSet
	next       atomic.Pointer[registration]
	absent     *Input
}

func (sh *shard) hasAbsenceReadersLocked(first *registration) bool {
	return first != nil || sh.absence.watch != nil
}

func (sh *shard) canAdmit(count uint64) bool {
	return !sh.hasAbsenceReadersLocked(sh.absence.first.Load()) || ^uint64(0)-sh.absence.generation.Load() >= count
}

func (sh *shard) admitAbsenceLocked(id manifest.NamedResource, kind facet, admission *ReadSet) {
	head := &sh.absence
	first := head.first.Load()
	if !sh.hasAbsenceReadersLocked(first) {
		return
	}
	generation := head.stamp()
	generation++
	head.generation.Store(generation)
	for _, chain := range [2]*registration{first, head.watch} {
		for cell := chain; cell != nil; cell = cell.next.Load() {
			if cell.generation.Load() != 0 || cell.absent.Ref.Name != id.Name ||
				kind == bucketFacet && cell.owner == admission {
				continue
			}
			matches := cell.absent.Ref.NamedResource == id && cell == cell.absent.cell(kind)
			if kind == bucketFacet && cell.absent.Ref.NamedResource == (manifest.NamedResource{}) {
				// Membership reaches only the all-kinds inventory; other zero-identity reads are plain absences.
				details := cell.absent.details.Load()
				matches = details != nil && details.inventory != nil &&
					cell == &details.inventory[kindShardIndex(id.Kind)]
			}
			if matches {
				cell.generation.Store(generation)
				sh.queue(head)
			}
		}
	}
}

func (sh *shard) newHeadLocked(generation uint64) *registrationHead {
	if len(sh.spareHeads) == 0 {
		sh.headCapacity = max(minRegistrationHeadBlock, allocationGrowthFactor*sh.headCapacity)
		sh.spareHeads = make([]registrationHead, sh.headCapacity)
	}
	head := &sh.spareHeads[0]
	sh.spareHeads = sh.spareHeads[1:]
	head.shard = sh
	head.generation.Store(generation)
	return head
}

func (sh *shard) headLocked(key headKey) authority {
	switch key.facet {
	case objectFacet:
		return sh.cells[key.id].current()
	case conditionFacet:
		return sh.conditions[key.id].stamp()
	case contentFacet:
		return sh.artifacts[key.id].authority
	case revisionFacet:
		return sh.artifacts[key.id].revisionHead
	case originFacet:
		return sh.artifacts[key.id].originHead
	case acquisitionFacet:
		return sh.artifacts[key.id].acquisitionHead
	case producerFacet:
		return sh.slots[key.id].authority
	case bucketFacet:
		return sh.byName[kindID{key.id.Group, key.id.Kind}].authority
	case reconciliationFacet:
		if head := sh.cells[key.id].links; head != nil {
			if result := head.reconciliation.Load(); result != nil {
				return authority{links: result, generation: result.stamp()}
			}
		}
		return authority{}
	}
	panic("store: unknown authority facet")
}

func (sh *shard) enqueueLocked(head authority) authority {
	if head.links != nil {
		sh.queue(head.links)
	}
	return head
}

func (sh *shard) queue(head *registrationHead) {
	if head.pending.Load() || head.first.Load() == nil && !head.detached.Load() ||
		!head.pending.CompareAndSwap(false, true) {
		return
	}
	for {
		head.next = sh.pending.Load()
		if sh.pending.CompareAndSwap(head.next, head) {
			return
		}
	}
}

func (sh *shard) advanceLocked(head authority) authority {
	if head.links == nil {
		head.links = sh.newHeadLocked(head.generation)
	}
	return sh.enqueueLocked(head.nextGeneration())
}

func (e *Emission) publication() uint64 {
	if e != nil {
		return e.revision
	}
	return 0
}

func (r *ReadSet) activate(input *Input, kind facet, generation uint64) {
	cell := input.cell(kind)
	var slot *atomic.Pointer[registration]
	if cell == nil {
		cell = r.newRegistration(input, kind)
		slot = r.registrationSlot(input, kind)
	}
	cell.generation.Store(generation)
	cell.owner = r
	key := headKey{input.Ref.NamedResource, kind}
	sh := r.store.shardFor(key.id)
	sh.mu.RLock()
	if kind == producerFacet {
		slot := sh.slots[key.id]
		if slot == nil || slot.current.Load().publication() != input.producer {
			r.invalid.Store(true)
			sh.mu.RUnlock()
			return
		}
	}
	head := sh.headLocked(key)
	if kind == producerFacet {
		cell.generation.Store(head.generation)
	} else if head.generation != generation {
		r.invalid.Store(true)
	}
	cell.head = head.links
	if cell.head == nil {
		cell.head, cell.absent = &sh.absence, input
		cell.generation.Store(0)
	} else if cell.head.result == nil && cell.head.first.Load() == nil &&
		!cell.head.detached.Load() {
		cell.head.generation.Store(head.generation)
	}
	if slot != nil {
		slot.Store(cell)
	}
	cell.linkLocked()
	if kind == reconciliationFacet && cell.head.stamp() != generation {
		r.invalid.Store(true)
		sh.queue(cell.head)
	}
	sh.mu.RUnlock()
}

// The shard read lock keeps admission and sweep from reaching the link before next is set.
func (c *registration) linkLocked() {
	c.next.Store(c.head.first.Swap(c))
}

func (c *registration) retain() {
	if c != nil && c.head != nil && c.absent == nil {
		c.head.borrowed.Store(true)
	}
}

func (c *registration) current() bool {
	if c.head == nil {
		return true
	}
	if c.absent != nil {
		return c.consumed.Load() || c.generation.Load() == 0
	}
	if !c.demandCurrent() {
		return false
	}
	if c.consumed.Load() {
		return true
	}
	if c.head.result != nil {
		return c.head.stamp() == c.generation.Load()
	}
	return c.head.generation.Load() == c.generation.Load()
}

func (c *registration) demandCurrent() bool {
	demand := c.demand.Load()
	if demand&demandCaptured == 0 || c.absent != nil {
		return true
	}
	captured := Demand(demand & demandMask)
	current := Demand(c.head.demand.Load() & demandMask)
	return captured.comparable() == current.comparable()
}

func (in *Input) objectCurrent() bool {
	cell := &in.object
	if in.view.owner != nil && cell.head != nil && cell.absent == nil {
		return cell.demandCurrent() && cell.head.stamp() == cell.generation.Load()
	}
	return cell.current()
}

func (in *Input) supportCurrent() bool {
	if cell := in.production.Load(); cell != nil && !cell.current() {
		return false
	}
	details := in.details.Load()
	if details == nil {
		return true
	}
	if in.view.composed && details.artifactRead != 0 && !details.sourceGuard.Load().Valid() {
		return false
	}
	if details.inventory != nil {
		for i := range details.inventory {
			if !details.inventory[i].current() {
				return false
			}
		}
	}
	for i := range details.cells {
		if cell := details.cells[i].Load(); cell != nil && !cell.current() {
			return false
		}
	}
	return true
}

func (in *Input) sourceCurrent() bool {
	details := in.details.Load()
	if details == nil {
		return true
	}
	for kind := contentFacet; kind <= originFacet; kind++ {
		if cell := details.slot(kind).Load(); cell != nil && !cell.current() {
			return false
		}
	}
	return details.sourceGuard.Load().Valid()
}

func (in *Input) productionCurrent() bool {
	cell := in.cell(producerFacet)
	if !in.object.current() {
		return false
	}
	return cell == nil || cell.head == nil ||
		cell.absent == nil && cell.head.generation.Load() == cell.generation.Load()
}

// Valid reports whether every consumed authority still has its original stamp.
func (r *ReadSet) Valid() bool {
	if r == nil {
		return true
	}
	if r.invalid.Load() {
		return false
	}
	for input := r.inputs; input != nil; input = input.next {
		if !input.objectCurrent() || !input.supportCurrent() || !r.bindingCurrent(input) {
			if !r.accepted.Load() {
				r.invalid.Store(true)
			}
			return false
		}
	}
	if r.emission != nil {
		for i := range r.emission.children {
			if !r.emission.children[i].reads.Valid() {
				return false
			}
		}
	}
	return true
}

func (r *ReadSet) publishedIncoming(input *Input, child *Child, view *capture) bool {
	if !incomingDeclaration(child) || !input.observedMissing() || !view.incomingAuthority(r.id, &input.view) {
		return false
	}
	actual := view.child.input()
	return actual.sameDeclaration(*child) && slices.Equal(actual.Productions, child.Productions)
}

func incomingDeclaration(c *Child) bool {
	return c != nil && c.Entry == nil && c.SourceSupport == (manifest.NamedResource{})
}

func (in *Input) observedMissing() bool {
	return in.object.absent != nil && in.view.presence() == objectMissing
}

func (c *capture) incomingAuthority(id manifest.NamedResource, previous *capture) bool {
	return c.owner != nil && c.owner.id == id && !c.excluded && c.samePreflight(previous)
}

func (c *capture) samePreflight(previous *capture) bool {
	return c.preflight == previous.preflight && c.preflightCycle == previous.preflightCycle
}

func (r *ReadSet) bindingCurrent(in *Input) bool {
	if !in.view.bound {
		return true
	}
	binding, support := in.view.binding, in.view.support
	return (binding == nil || binding.Ref.NamedResource == r.id || binding.sourceCurrent()) &&
		(support == nil || support.Ref.NamedResource == r.id || support.productionCurrent())
}

func (c *registration) queueSweep() {
	if c != nil && c.head != nil {
		c.head.shard.queue(c.head)
	}
}

// Retire releases only this execution's subscriptions at the next boundary.
func (r *ReadSet) Retire() {
	if r == nil || r.retired.Swap(true) {
		return
	}
	for input := r.inputs; input != nil; input = input.next {
		if details := input.details.Load(); details != nil {
			details.binding.Retire()
			details.gates = nil
			if details.inventory != nil {
				for i := range details.inventory {
					details.inventory[i].queueSweep()
				}
			}
			for i := range details.cells {
				details.cells[i].Load().queueSweep()
			}
		}
		input.object.queueSweep()
		input.production.Load().queueSweep()
	}
}

// Sweep delivers changed inputs and reclaims retired registrations.
// Only the invocation's structural boundary may call Sweep.
func (s *Store) Sweep() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		deliver := true
		for _, sh := range s.shards {
			pending := sh.pending.Swap(nil)
			for pending != nil {
				pending = sh.sweepHead(pending, &deliver, yield)
			}
		}
	}
}

const (
	minRegistrationHeadBlock = 2
)

func (sh *shard) sweepHead(
	pending *registrationHead,
	deliver *bool,
	yield func(manifest.NamedResource) bool,
) *registrationHead {
	head := pending
	sh.mu.Lock()
	pending = head.next
	head.next = nil
	head.detached.Store(true)
	first, cutoff := head.first.Swap(nil), head.stamp()
	if head == &sh.absence {
		head.watch = first
	}
	head.pending.Store(false)
	sh.mu.Unlock()
	sweep := sweepRegistrations(first, cutoff, deliver, yield)
	live, tail, requeue := sweep.live, sweep.tail, sweep.requeue
	if tail == nil && head != &sh.absence {
		head.detached.Store(false)
		return pending
	}
	sh.mu.Lock()
	if tail != nil {
		tail.next.Store(head.first.Load())
		head.first.Store(live)
	}
	head.watch = nil
	head.detached.Store(false)
	if requeue {
		sh.queue(head)
	}
	sh.mu.Unlock()
	return pending
}

type registrationSweep struct {
	live    *registration
	tail    *registration
	requeue bool
}

func sweepRegistrations(
	first *registration,
	cutoff uint64,
	deliver *bool,
	yield func(manifest.NamedResource) bool,
) registrationSweep {
	var live, tail *registration
	requeue := false
	for cell := first; cell != nil; {
		next := cell.next.Load()
		consumed := cell.consumed.Load()
		// Consumption MUST keep the demand observation live after releasing the declaration stamp.
		if !cell.owner.retired.Load() && (!consumed || cell.absent == nil && cell.demand.Load() != 0) {
			generation := cell.generation.Load()
			changed := !consumed && generation != cutoff
			if cell.absent != nil {
				changed = generation != 0 && generation <= cutoff
			}
			requeue = deliverRegistrationChange(cell, changed || !cell.demandCurrent(), deliver, yield) || requeue
			if live == nil {
				live = cell
			} else {
				tail.next.Store(cell)
			}
			tail = cell
		} else if cell.absent == nil {
			cell.next.Store(nil)
		}
		cell = next
	}
	return registrationSweep{live: live, tail: tail, requeue: requeue}
}

func deliverRegistrationChange(
	cell *registration,
	changed bool,
	deliver *bool,
	yield func(manifest.NamedResource) bool,
) bool {
	requeue := false
	if changed && !cell.owner.delivered.Load() {
		if *deliver {
			completeRegistrationChange(cell, deliver, yield)
		} else {
			requeue = true
		}
	}
	return requeue
}

func completeRegistrationChange(cell *registration, deliver *bool, yield func(manifest.NamedResource) bool) {
	cell.owner.invalid.Store(true)
	if cell.owner.delivered.CompareAndSwap(false, true) {
		*deliver = yield(cell.owner.id)
	}
}

// MaterialCurrent checks the retained proof's facets after a source changes execution role.
// The invalid flag also records role changes, so it cannot decide material validity.
func (r *ReadSet) MaterialCurrent() bool {
	if r == nil {
		return false
	}
	for in := r.inputs; in != nil; in = in.next {
		details := in.details.Load()
		source := details != nil && details.artifactRead != 0 && in.Ref.NamedResource.KindInfo().SourceArtifact
		if (!source && !in.objectCurrent()) || !in.supportCurrent() || !r.bindingCurrent(in) {
			return false
		}
	}
	return true
}
