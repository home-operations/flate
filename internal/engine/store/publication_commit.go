package store

import (
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

func (s *Store) commitStable(slot *producerSlot, prev, proposal *Emission, generation uint64) publicationResult {
	if !proposal.Reads.Valid() {
		return publicationRejected
	}
	ps := s.shardFor(slot.id)
	ps.mu.Lock()
	if !proposal.Reads.Valid() {
		ps.mu.Unlock()
		return publicationRejected
	}
	if slot.current.Load() != prev || slot.generation != generation {
		ps.mu.Unlock()
		return publicationRetry
	}
	if proposal.Reads != nil && ps.cells[slot.id].current().generation != proposal.inputHead.generation {
		ps.mu.Unlock()
		return publicationRejected
	}
	if proposal == prev {
		ps.mu.Unlock()
		return publicationAccepted
	}
	if proposal != prev && proposal.revision == prev.revision {
		return s.commitRevisionLocked(ps, slot, proposal)
	}
	checkStableCapacityLocked(ps, slot, proposal)
	for i := range proposal.entries {
		a := &proposal.entries[i]
		if a.objectChanged && a.objectHead != nil && a.objectHead.selected.Load() == slot {
			a.objectGeneration = a.objectHead.stamp() + 1
		}
	}
	slot.authority = ps.advanceLocked(slot.authority)
	slot.current.Store(proposal)
	{
		aValues2 := proposal.entries
		for aIndex2 := range aValues2 {
			a := aValues2[aIndex2]
			if a.objectChanged && a.objectHead != nil && a.objectHead.selected.Load() == slot {
				a.objectHead.shard.queue(a.objectHead)
			}
		}
	}
	events := s.stableEventsLocked(ps, slot, proposal)
	ps.mu.Unlock()
	dispatchEvents(events.objects)
	events.artifact.run()
	return publicationAccepted
}

func (s *Store) commitReplacement(
	prev, proposal *Emission,
	generation uint64,
	targets *replacementTargets,
) publicationResult {
	id := proposal.origin
	independent := RawDeclarationAuthority(s.index.Load(), id, false)
	ps := s.shardFor(id)
	s.lockAll()
	slot := ps.slots[id]
	if !proposal.Reads.Valid() {
		s.unlockAll()
		return publicationRejected
	}
	if slot != nil && (slot.current.Load() != prev || slot.generation != generation) || slot == nil && prev != nil {
		s.unlockAll()
		return publicationRetry
	}
	for _, bucket := range targets.buckets {
		if bucket.shard.byName[bucket.kind].generation != bucket.generation {
			s.unlockAll()
			return publicationRetry
		}
	}
	if proposal.Reads != nil && ps.cells[id].current().generation != proposal.inputHead.generation {
		s.unlockAll()
		return publicationRejected
	}
	if slot != nil && slot.generation == ^uint64(0) || ps.artifacts[id].generation == ^uint64(0) ||
		ps.artifacts[id].publication == ^uint64(0) {
		s.unlockAll()
		panic("store: authority generation exhausted")
	}
	region := s.affectedLocked(targets.region, id)
	if slot == nil {
		slot = &producerSlot{id: id, links: ps.newHeadLocked(0)}
		ps.slots[id] = slot
		slot.visible.Store(ps.objectLocked(id) != nil)
		slot.hidden.Store(ps.cells[id].hidden)
	}
	s.retireMembersLocked(id, slot, proposal, &region)

	s.admitEntryHeadsLocked(proposal)
	slot.authority = ps.advanceLocked(slot.authority)
	slot.current.Store(proposal)
	ps.hideProducerLocked(slot, independent, &region)
	s.publishMembersLocked(slot, proposal)
	publications := s.reachabilityLocked(region)
	publications = s.appendReplacementArtifactLocked(id, ps, slot, publications)
	s.unlockAll()
	dispatchPublications(publications)
	return publicationAccepted
}

type replacementTargets struct {
	region  objectRegion
	buckets []publicationBucket
}

type publicationBucket struct {
	shard      *shard
	kind       kindID
	generation uint64
}

func (s *Store) prepareReplacement(prev, proposal *Emission, storage []regionState) replacementTargets {
	targets := replacementTargets{region: s.changedTargets(prev, proposal, storage)}
	contribution := s.coverage[proposal.origin]
	if contribution == nil || len(proposal.shadowed) == 0 || len(proposal.coverage) == 0 {
		return targets
	}
	var idsStorage [4]manifest.NamedResource
	ids := idsStorage[:0]
	bareNames := make(map[kindID]map[string]struct{})
	for i := range proposal.coverage {
		id := proposal.coverage[i].id
		ids = append(ids, id)
		if id.Namespace == "" {
			key := kindID{id.Group, id.Kind}
			if bareNames[key] == nil {
				bareNames[key] = make(map[string]struct{})
			}
			bareNames[key][id.Name] = struct{}{}
		}
	}
	for kind, names := range bareNames {
		sh := s.shardForKind(kind.kind)
		sh.mu.RLock()
		bucket := sh.byName[kind]
		generation := bucket.visitIdentities(kind, func(id manifest.NamedResource) {
			if _, matches := names[id.Name]; matches && id.Namespace != "" {
				ids = append(ids, id)
			}
		})
		sh.mu.RUnlock()
		targets.buckets = append(targets.buckets, publicationBucket{sh, kind, generation})
	}
	slices.SortFunc(ids, manifest.NamedResource.Compare)
	index := s.index.Load()
	for _, id := range slices.Compact(ids) {
		record := index.Records[id]
		bare := bareDiscoveryRecord(index, id)
		coverage := s.publicationCoverage(id, [2]*manifest.DiscoveryRecord{&record, &bare}, proposal, contribution)
		if coverage != coverageNone {
			independent := rawDeclarationAuthority(&record, id, manifest.NamedResource{}, false)
			// Coverage can retire source support without changing the effective declaration.
			targets.region = targets.region.add(id, false, independent)
			position, _ := targets.region.position(id)
			targets.region.states[position].retiresSource = coverage == coverageRetired
		}
	}
	return targets
}

func (s *Store) publicationCoverage(
	id manifest.NamedResource,
	evidence [2]*manifest.DiscoveryRecord,
	proposal *Emission,
	contribution *contributor,
) coverageState {
	record, bare := evidence[0], evidence[1]
	source := proposal.binding.source
	support := s.classifySourceSupport(id, source, record, bare)
	coverage := coverageNone
	visit := func(p *manifest.Production) bool {
		if p.Owner == proposal.origin {
			binding := contribution.binding(p.Source)
			coverage = max(coverage, proposal.productionCoverage(p, binding, source, support.retained))
		}
		return coverage != coverageRetired
	}
	for i := range record.Productions {
		if !visit(&record.Productions[i]) {
			return coverage
		}
	}
	s.visitBareProductions(id, [2][]manifest.Production{record.Productions, bare.Productions}, false, visit)
	return coverage
}

func (s *Store) changedTargets(prev, proposal *Emission, storage []regionState) objectRegion {
	changed := newObjectRegion(len(proposal.entries), storage)
	add := func(entry admission, direct bool) {
		changed = changed.add(entry.child.Obj.Named(), direct, entry.independent)
		for _, target := range entry.targets {
			// Runtime data producers can change the available keys. A source prediction carries no content.
			changed = changed.add(
				target.NamedResource,
				direct && target.KindInfo().Data,
				RawDeclarationAuthority(s.index.Load(), target.NamedResource, false),
			)
		}
	}
	next := 0
	if prev != nil {
		{
			oldValues2 := prev.entries
			for oldIndex2 := range oldValues2 {
				old := oldValues2[oldIndex2]
				if next == len(proposal.entries) || old.child.Obj.Named() != proposal.entries[next].child.Obj.Named() {
					add(old, true)
					continue
				}
				entry := proposal.entries[next]
				direct := entry.objectChanged ||
					entry.changed &&
						!manifest.LabelsEqual(
							old.child.Obj,
							entry.child.Obj,
							[2]map[string]any{old.child.Doc, entry.child.Doc},
							manifest.IsOwnershipLabel,
						) ||
					!old.binding.equal(&entry.binding) ||
					!slices.Equal(old.child.Productions, entry.child.Productions) ||
					!slices.EqualFunc(old.targets, entry.targets, func(a, b manifest.ProducerTarget) bool {
						return a.Equal(b)
					})
				add(old, direct)
				add(entry, direct)
				next++
			}
		}
	}
	{
		remainingEntries := proposal.entries[next:]
		for remainingIndex := range remainingEntries {
			entry := remainingEntries[remainingIndex]
			add(entry, true)
		}
	}
	return changed
}

func (s *Store) commitRevisionLocked(ps *shard, slot *producerSlot, proposal *Emission) publicationResult {
	if ps.artifacts[slot.id].publication == ^uint64(0) {
		ps.mu.Unlock()
		panic("store: publication revision exhausted")
	}
	slot.current.Store(proposal)
	if slot.visible.Load() {
		record := ps.artifacts[slot.id]
		record.inventoryVisible = true
		var view capture
		ps.captureLocked(slot.id, new(ps.cells[slot.id]), &view)
		record.effective = ps.projectArtifactLocked(slot.id, &view, new(record))
		record.publication++
		ps.artifacts[slot.id] = record
	}
	ps.mu.Unlock()
	return publicationAccepted
}

type stableEvents struct {
	artifact eventDispatch
	objects  []eventDispatch
}

func (s *Store) stableEventsLocked(ps *shard, slot *producerSlot, proposal *Emission) stableEvents {
	var artifact eventDispatch
	var events []eventDispatch
	if slot.visible.Load() {
		record := ps.artifacts[slot.id]
		record.inventoryVisible = true
		var view capture
		ps.captureLocked(slot.id, new(ps.cells[slot.id]), &view)
		visible := ps.projectArtifactLocked(slot.id, &view, new(record))
		ps.publishArtifactLocked(slot.id, &record, visible)
		ps.artifacts[slot.id] = record
		artifact = fireUnderLock(s, EventArtifactUpdated, slot.id)
		artifact.payload = visible
		listeners := s.listeners[EventObjectAdded].snapshot.Load()
		if len(listeners.entries) > 0 {
			{
				aValues3 := proposal.entries
				for aIndex3 := range aValues3 {
					a := aValues3[aIndex3]
					if !a.changed {
						continue
					}
					events = append(
						events,
						eventDispatch{id: a.child.Obj.Named(), payload: a.child.Obj, listeners: listeners},
					)
					for _, t := range a.targets {
						events = append(events, eventDispatch{id: t.NamedResource, listeners: listeners})
					}
				}
			}
		}
	} else {
		events = nil
	}
	return stableEvents{artifact: artifact, objects: events}
}

func checkStableCapacityLocked(ps *shard, slot *producerSlot, proposal *Emission) {
	if slot.generation == ^uint64(0) || ps.artifacts[slot.id].publication == ^uint64(0) ||
		ps.artifacts[slot.id].generation == ^uint64(0) ||
		ps.artifacts[slot.id].generation == 0 && !ps.canAdmit(1) {
		ps.mu.Unlock()
		panic("store: authority generation exhausted")
	}
	{
		aValues := proposal.entries
		for aIndex := range aValues {
			a := aValues[aIndex]
			if a.objectChanged && a.objectHead != nil && a.objectHead.selected.Load() == slot &&
				a.objectHead.stamp() == ^uint64(0) {
				ps.mu.Unlock()
				panic("store: authority generation exhausted")
			}
		}
	}
}

func (s *Store) retireMembersLocked(
	id manifest.NamedResource,
	slot *producerSlot,
	proposal *Emission,
	region *objectRegion,
) {
	{
		stateValues := region.states
		for stateIndex := range stateValues {
			state := stateValues[stateIndex]
			target := state.id
			sh := s.shardFor(target)
			sh.members[target] = slices.DeleteFunc(
				sh.members[target],
				func(m membership) bool { return m.slot == slot },
			)
		}
	}
	// A publication MUST retain its declaration and consumed source authority.
	for _, support := range [2]manifest.NamedResource{id, proposal.binding.source} {
		if support != id && (proposal.binding.artifact == nil ||
			!slices.ContainsFunc(proposal.entries, func(entry admission) bool { return entry.child.Obj.Named() == support })) {
			continue
		}
		ancestor, inside := region.position(support)
		if !inside || region.states[ancestor].before == nil {
			continue
		}
		// An owner supports the publication even while a replaced source hides its own declaration.
		for inside && !region.states[ancestor].supportsProducer {
			state := &region.states[ancestor]
			state.supportsProducer = true
			if state.owner == nil {
				break
			}
			ancestor, inside = region.position(state.owner.id)
		}
	}
	for i := range region.states {
		state := &region.states[i]
		sh := s.shardFor(state.id)
		cell := sh.cells[state.id]
		if cell.retainsSeed() && !state.supportsProducer {
			sh.retireSeedLocked(&cell, state)
		}
	}
	s.retireBootstrapMembersLocked(proposal, region)
}

func (s *Store) retireBootstrapMembersLocked(proposal *Emission, region *objectRegion) {
	aliasesBootstrap := false
	source := proposal.binding.artifact
	if proposal.inputHead.owner != nil && source.CheckoutView() && source.LocalRoot != "" {
		bootstrap, _ := s.shardFor(manifest.BootstrapSourceID).artifacts[manifest.BootstrapSourceID].effective.(*SourceArtifact)
		aliasesBootstrap = bootstrap.CheckoutView() && source.LocalRoot == bootstrap.LocalRoot
	}
	for i := range proposal.entries {
		entry := &proposal.entries[i]
		target := entry.child.Obj.Named()
		sh := s.shardFor(target)
		cell := sh.cells[target]
		switch {
		case cell.static == nil, cell.retired:
			continue
		case cell.operand && !cell.retainsSeed():
			// Physical support stays live while the emission supplies the effective declaration.
			cell.rooted, cell.retired = false, true
			sh.cells[target] = cell
			continue
		case cell.rooted:
			continue
		}
		record, _ := s.index.Load().Lookup(target)
		sourceBound := cell.classified && cell.binding != nil &&
			cell.binding.Ref.NamedResource == proposal.binding.source
		if !sourceBound && !bootstrapSeed(record.Productions) {
			continue
		}
		position, _ := region.position(target)
		physical := region.states[position].supportsProducer
		checkoutRoot := aliasesBootstrap && cell.binding == nil && cell.reconcile && entry.independent &&
			record.File != "" && manifest.KindOf(entry.child.Obj).Parent
		unchanged := (physical && cell.bound() || checkoutRoot) &&
			reconcileEqual(Child{Obj: cell.static, Doc: cell.document, Warnings: cell.warnings}, entry.child)
		switch {
		case unchanged && checkoutRoot:
			// An emitted application cannot retire an unchanged checkout producer that can publish independently.
			continue
		case unchanged && physical && sh.captureMembersLocked(target, nil) == nil:
			// A retained seed would mask the elected owner when another producer also emits it.
			sh.installObjectHeadLocked(&cell)
			cell.links.retained.Store(true)
			// An equal child must still support the cycle if the source changes after publication.
			cell.operand = cell.binding != nil
			sh.cells[target] = cell
			continue
		}
		sh.retireSeedLocked(&cell, &region.states[position])
	}
	s.retireSourceSupportLocked(proposal, region)
}

func (sh *shard) retireSeedLocked(cell *objectCell, state *regionState) {
	// Only a direct takeover of the bound seed can revoke its physical support.
	keepOperand := cell.operand && (!state.direct || !cell.bound())
	cell.operand = state.supportsProducer || keepOperand
	if cell.links != nil {
		cell.links.retained.Store(false)
	}
	cell.retired = true
	sh.cells[state.id] = *cell
	state.seed = true
}

func (s *Store) retireSourceSupportLocked(proposal *Emission, region *objectRegion) {
	for stateIndex1 := range region.states {
		state := region.states[stateIndex1]
		sh := s.shardFor(state.id)
		cell := sh.cells[state.id]
		if !cell.classified || cell.retired || state.supportsProducer || cell.binding == nil ||
			cell.binding.Ref.NamedResource != proposal.binding.source {
			continue
		}
		if state.retiresSource || slices.ContainsFunc(proposal.entries, func(entry admission) bool {
			return entry.child.Obj.Named() == state.id
		}) {
			cell.retired, cell.rooted = true, false
			sh.cells[state.id] = cell
		}
	}
}

func (s *Store) admitEntryHeadsLocked(proposal *Emission) {
	for i := range proposal.entries {
		entry := &proposal.entries[i]
		// An admitted object's head MUST remain stable for the store's lifetime.
		if entry.objectHead != nil {
			continue
		}
		id := entry.child.Obj.Named()
		target := s.shardFor(id)
		cell := target.cells[id]
		if cell.links == nil {
			target.installObjectHeadLocked(&cell)
			target.cells[id] = cell
		}
		entry.objectHead = cell.links
	}
}

func (sh *shard) hideProducerLocked(slot *producerSlot, independent bool, region *objectRegion) {
	if slot.visible.Load() {
		return
	}
	id := slot.id
	cell := sh.cells[id]
	if cell.hidden {
		slot.hidden.Store(true)
		return
	}
	position, inRegion := region.position(id)
	var presence objectPresence
	if inRegion {
		presence = region.states[position].presence
	} else {
		presence = sh.capturePresenceLocked(id, &cell)
	}
	sh.derived = true
	cell.hidden, cell.independent = true, independent
	if published := sh.capturePresenceLocked(id, &cell); published > presence {
		sh.admitAbsenceLocked(id, objectFacet, nil)
		if inRegion {
			region.states[position].presence = published
		}
	}
	sh.advanceObjectLocked(&cell)
	sh.cells[id] = cell
	slot.hidden.Store(true)
}

func (s *Store) publishMembersLocked(slot *producerSlot, proposal *Emission) {
	{
		aValues4 := proposal.entries
		for position := range aValues4 {
			a := aValues4[position]
			target := a.child.Obj.Named()
			sh := s.shardFor(target)
			sh.members[target] = append(sh.members[target], membership{slot: slot, position: position})
			for _, t := range a.targets {
				sh := s.shardFor(t.NamedResource)
				sh.members[t.NamedResource] = append(
					sh.members[t.NamedResource],
					membership{slot: slot, position: position, declaration: true},
				)
			}
		}
	}
}

func (s *Store) appendReplacementArtifactLocked(
	id manifest.NamedResource,
	ps *shard,
	slot *producerSlot,
	publications []objectPublication,
) []objectPublication {
	if slot.visible.Load() {
		record := ps.artifacts[id]
		record.inventoryVisible = true
		var view capture
		ps.captureLocked(id, new(ps.cells[id]), &view)
		visible := ps.projectArtifactLocked(id, &view, new(record))
		ps.publishArtifactLocked(id, &record, visible)
		ps.artifacts[id] = record
		event := fireUnderLock(s, EventArtifactUpdated, id)
		event.payload = visible
		publications = append(publications, objectPublication{event: event, force: true})
	}
	return publications
}

func (s *Store) commitObjectUpdate(
	sh *shard,
	id manifest.NamedResource,
	u *objectUpdate,
	index *manifest.DiscoveryIndex,
) publicationResult {
	u.composed = u.obj.Composition().Composed()
	sh.mu.Lock()
	if !u.reads.Valid() || u.binding != nil && !u.binding.sourceCurrent() ||
		u.support != nil && !u.support.productionCurrent() {
		sh.mu.Unlock()
		return publicationRejected
	}
	current := sh.cells[id]
	if s.index.Load() != index || current.publication != u.cell.publication || current.generation != u.cell.generation {
		sh.mu.Unlock()
		return publicationRetry
	}
	if u.cell.hidden || !u.cell.rooted && (len(sh.members[id]) > 0 || sh.slots[id] != nil) {
		sh.mu.Unlock()
		if s.addAnchor(u, index) {
			return publicationAccepted
		}
		return publicationRetry
	}
	u.cell.authority = current.authority
	dispatch := s.admitLocked(sh, id, u)
	sh.mu.Unlock()
	dispatch.run()
	return publicationAccepted
}
