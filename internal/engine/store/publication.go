package store

import (
	"maps"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

// RecordEmitted atomically accepts completed work, replacing complete inventories and
// merging incomplete progress. The greatest producer identity supplies shared content.
func (s *Store) RecordEmitted(
	id manifest.NamedResource,
	next *Emission,
	payloads map[manifest.NamedResource]*SourceArtifact,
) {
	next.accepted = false
	defer next.retainRender()
	if len(payloads) != 0 && next.Reads == nil {
		reads := new(ReadSet)
		reads.Init(s, id, nil)
		reads.Bind(next)
	}
	if !next.Reads.Valid() {
		s.Retire(next.Reads)
		return
	}
	if len(next.Failures) != 0 {
		next.Complete = false
	}
	if !next.Complete {
		next.Fingerprint = ""
	}
	ps := s.shardFor(id)
	for {
		slot, prev, generation := snapshotEmission(ps, id)
		candidate := *next
		candidate.origin = id
		candidate.family = s.index.Load()
		s.bindCandidatePayloads(&candidate, next, prev, payloads)
		selectCandidateOutput(&candidate, next, prev, payloads)
		unchanged := candidateAdmissionsUnchanged(&candidate, next, prev)
		proposal := prev
		if !retainCandidateFingerprint(&candidate, prev, unchanged) {
			byID := make(map[manifest.NamedResource]int, len(next.Children))
			prepared := s.prepareAdmissions(id, &candidate, prev, byID)
			proposal = prepareEmission(&candidate, prev, prepared, byID)
		}
		retainProposalFingerprint(proposal, prev, unchanged)
		state := emissionProposalState(proposal, prev)
		unchanged = state.unchanged
		if unchanged {
			proposal = rebindAcceptedEmission(next, prev, &candidate)
		} else {
			proposal.revision = generation + 1
		}
		s.prepareSourcePaths(proposal, prev)
		result := publicationRejected
		if state.stable {
			result = s.commitStable(slot, prev, proposal, generation)
		} else if proposal.Reads.Valid() {
			var storage [4]regionState
			targets := s.prepareReplacement(prev, proposal, storage[:])
			result = s.commitReplacement(prev, proposal, generation, &targets)
		}
		switch result {
		case publicationAccepted:
			proposal.acceptRender(prev)
		case publicationRetry:
			continue
		case publicationRejected:
			s.Retire(next.Reads)
			return
		}
		s.acceptEmission(next, proposal, &candidate, prev)
		return
	}
}

func entriesMatch(children []Child, entries []admission) bool {
	if len(children) != len(entries) {
		return false
	}
	for i := range children {
		child := children[i]
		if child.Entry != nil || child.SourceSupport != (manifest.NamedResource{}) ||
			!child.equal(entries[i].child) {
			return false
		}
	}
	return true
}

func (s *Store) prepareChildren(children *[]Child, index *manifest.DiscoveryIndex) []admission {
	if slices.ContainsFunc(*children, func(child Child) bool {
		return child.Entry != nil || child.SourceSupport != (manifest.NamedResource{})
	}) {
		*children = slices.Clone(*children)
		for i := range *children {
			(*children)[i].Entry, (*children)[i].SourceSupport = nil, manifest.NamedResource{}
		}
	}
	prepared := make([]admission, 0, len(*children))
	for childIndex := range *children {
		child := (*children)[childIndex]
		if child.Obj != nil {
			child.policy = child.Policy(child.Obj.Named())
			composed := child.Obj.Composition().Composed()
			prepared = append(
				prepared,
				admission{
					child:       child,
					composed:    composed,
					independent: RawDeclarationAuthority(index, child.Obj.Named(), false),
				},
			)
		}
	}
	return prepared
}

//nolint:gocognit // Coverage and supersession buffers MUST stay in this frame to retain stack allocation.
func (s *Store) prepareAdmissions(
	id manifest.NamedResource,
	next, prev *Emission,
	byID map[manifest.NamedResource]int,
) []admission {
	prepared, dynamic := s.compactAdmissions(id, next, byID)
	if !dynamic {
		for i := range prepared {
			prepared[i].targets = manifest.ProducerTargets(prepared[i].child.Obj)
		}
		return prepared
	}
	var retained []manifest.NamedResource
	references := coverageReferences{refs: collectCurrentReferences(next, nil)}
	var proven map[manifest.NamedResource][]manifest.NamedResource
	retain := func(declaration, target manifest.NamedResource) {
		if proven == nil {
			proven = map[manifest.NamedResource][]manifest.NamedResource{}
		}
		proven[declaration] = append(proven[declaration], target)
	}
	contributor := s.coverage[id]
	coverage := next.coverage
	prospective := next.family != nil && next.family != s.index.Load()
	if prospective {
		coverage = nil
		//nolint:gocritic // Map iteration supplies value snapshots without an additional lookup.
		for target, record := range next.family.Records {
			if slices.ContainsFunc(
				record.Productions,
				func(p manifest.Production) bool { return p.Owner == id && p.Source == next.binding.source },
			) {
				coverage = append(coverage, footprint{id: target, record: record})
			}
		}
	}
	shadowed := prev.shadows(&next.binding)
	for i := range coverage {
		f := &coverage[i]
		for j := range f.record.Productions {
			p := &f.record.Productions[j]
			if p.Owner != id {
				continue
			}
			if prospective {
				if p.Source != next.binding.source {
					continue
				}
			} else if binding := contributor.binding(p.Source); binding == nil || !binding.equal(&next.binding) {
				continue
			}
			if p.File == f.record.File && p.Path == f.record.Path {
				references = f.appendCoverageReferences(byID, shadowed, references)
			}
			if !shadowed && p.Declaration != (manifest.NamedResource{}) {
				retain(p.Declaration, f.id)
			}
		}
	}
	if prev != nil {
		{
			entryValues3 := prev.entries
			for entryIndex2 := range entryValues3 {
				entry := entryValues3[entryIndex2]
				if entry.binding.equal(&next.binding) {
					_, replacement := byID[entry.child.Obj.Named()]
					for ref := range manifest.References(entry.child.Obj, manifest.ReferenceRelations) {
						if replacement {
							references.superseded = append(references.superseded, ref.NamedResource)
						} else {
							retained = append(retained, ref.NamedResource)
						}
					}
					retainAdmissionTargets(new(entry), retain)
				}
			}
		}
	}
	slices.SortFunc(references.refs, manifest.NamedResource.Compare)
	references.refs = slices.Compact(references.refs)
	for i := range prepared {
		child := prepared[i].child
		prepared[i].targets = new(child).admissionTargets(references.refs, proven, references.superseded, retained)
	}
	return prepared
}

func (e *Emission) sameContent(other *Emission) bool {
	return other != nil && len(e.Failures) == 0 && len(other.Failures) == 0 &&
		slices.EqualFunc(other.entries, e.entries, admissionEqual) && e.sameOutput(other)
}

func (e *Emission) sameOutput(other *Emission) bool {
	exactInput := other.inputHead.owner == e.inputHead.owner && other.inputHead.generation == e.inputHead.generation &&
		other.inputHead.revision == e.inputHead.revision && manifest.Equal(other.input, e.input)
	sameInput := other.inputHead.binding.equal(&e.inputHead.binding) && (exactInput || e.input != nil &&
		semanticEqual(Child{Obj: other.input, Doc: other.inputDoc}, Child{Obj: e.input, Doc: e.inputDoc}))
	return sameInput && other.family == e.family && e.sameDocuments(other) &&
		other.Fingerprint == e.Fingerprint &&
		slices.Equal(other.documentOwners, e.documentOwners) &&
		other.binding.equal(&e.binding) &&
		slices.Equal(other.Unreadable, e.Unreadable) &&
		slices.EqualFunc(other.shadowed, e.shadowed, func(a, b sourceBinding) bool { return a.equal(&b) }) &&
		slices.EqualFunc(other.coverage, e.coverage, func(a, b footprint) bool {
			return a.id == b.id && slices.Equal(a.record.Productions, b.record.Productions)
		})
}

func (e *Emission) sameDocuments(other *Emission) bool {
	sameStream := len(e.Manifests) == len(other.Manifests) &&
		(len(e.Manifests) == 0 || &e.Manifests[0] == &other.Manifests[0])
	if !sameStream && !slices.EqualFunc(other.Manifests, e.Manifests, func(a, b manifest.DocOccurrence) bool {
		return a.Ordinal == b.Ordinal && manifest.ValueEqual(a.Document, b.Document)
	}) {
		return false
	}
	return len(other.Originals) == 0 && len(e.Originals) == 0 ||
		maps.EqualFunc(other.Originals, e.Originals, func(a, b map[string]any) bool {
			return manifest.ValueEqual(a, b)
		})
}

type publicationResult uint8

const (
	publicationRetry publicationResult = iota
	publicationRejected
	publicationAccepted
)

func (s *Store) bindCandidatePayloads(
	candidate, next, prev *Emission,
	payloads map[manifest.NamedResource]*SourceArtifact,
) {
	childValues := candidate.Children
	for i := range childValues {
		child := childValues[i]
		if child.Obj == nil {
			continue
		}
		payload, output := s.candidateChildPayload(next, prev, new(child), payloads)
		if payload != child.payload || output != child.output {
			if &candidate.Children[0] == &next.Children[0] {
				candidate.Children = slices.Clone(candidate.Children)
			}
			candidate.Children[i].payload, candidate.Children[i].output = payload, output
		}
	}
}

func selectCandidateOutput(candidate, next, prev *Emission, payloads map[manifest.NamedResource]*SourceArtifact) {
	if prev != nil {
		candidate.shadowed = prev.shadowed
		candidate.documentOwners = prev.documentOwners
		if !next.Complete && len(next.Failures) == 0 {
			candidate.syncOwnerKeys = prev.syncOwnerKeys
		}
	}
	candidate.OutputReads = nil
	switch {
	case next.Complete:
		candidate.OutputReads = next.Reads
	case len(next.Failures) != 0:
		candidate.OutputReads = next.Reads
	case prev != nil && prev.OutputReads.Valid():
		candidate.OutputReads = prev.OutputReads
	case len(payloads) != 0:
		candidate.OutputReads = next.Reads
	}
}

func candidateAdmissionsUnchanged(candidate, next, prev *Emission) bool {
	unchanged := prev != nil && len(next.Failures) == 0 && len(prev.Failures) == 0 &&
		(next.Complete && len(candidate.Children) == len(prev.entries) && prev.Complete && prev.shadows(new(next.binding)) ||
			!next.Complete && candidate.OutputReads == prev.OutputReads)
	if unchanged {
		unchanged = incomingAdmissionsUnchanged(candidate, next, prev)
	}
	if unchanged && !next.Complete {
		unchanged = generatedAdmissionsRetained(candidate, prev)
	}
	return unchanged
}

func incomingAdmissionsUnchanged(candidate, next, prev *Emission) bool {
	unchanged := true
	childValues2 := candidate.Children
	for i := range childValues2 {
		child := childValues2[i]
		incoming := admission{child: child, binding: next.childBinding(&child)}
		equal := i < len(prev.entries) && admissionEqual(incoming, prev.entries[i])
		if !equal && !next.Complete {
			equal = slices.ContainsFunc(
				prev.entries,
				func(old admission) bool { return admissionEqual(incoming, old) },
			)
		}
		if !equal {
			unchanged = false
			break
		}
	}
	return unchanged
}

func generatedAdmissionsRetained(candidate, prev *Emission) bool {
	unchanged := true
	{
		oldValues := prev.entries
		for oldIndex := range oldValues {
			old := oldValues[oldIndex]
			if old.child.Generated && !old.child.VisibleGeneration &&
				!slices.ContainsFunc(candidate.Children, func(child Child) bool {
					return child.Obj != nil && child.Generated && child.Obj.Named() == old.child.Obj.Named()
				}) {
				unchanged = false
				break
			}
		}
	}
	return unchanged
}

func (s *Store) candidateChildPayload(
	next, prev *Emission,
	childValue *Child,
	payloads map[manifest.NamedResource]*SourceArtifact,
) (*SourceArtifact, *ReadSet) {
	child := *childValue
	childID := child.Obj.Named()
	payload, supplied := payloads[childID]
	output := child.output
	if supplied {
		output = next.Reads
	} else {
		payload = child.payload
	}
	if payload == nil && !supplied && next.Reads != nil && prev != nil {
		sh := s.shardFor(childID)
		sh.mu.RLock()
		for _, member := range sh.members[childID] {
			if member.declaration || member.slot.id != prev.origin || member.slot.current.Load() != prev {
				continue
			}
			old := prev.entries[member.position].child
			if old.payload != nil && old.output == next.Reads {
				payload, output = old.payload, old.output
				break
			}
		}
		sh.mu.RUnlock()
	}
	if payload != nil && next.Complete && next.Reads != nil {
		output = next.Reads
	}
	return payload, output
}

// retainCandidateFingerprint reports whether an unchanged candidate keeps prev's output.
func retainCandidateFingerprint(candidate, prev *Emission, unchanged bool) bool {
	if !unchanged {
		return false
	}
	if candidate.Fingerprint != "" {
		return candidate.sameOutput(prev)
	}
	candidate.Fingerprint = prev.Fingerprint
	if candidate.sameOutput(prev) {
		return true
	}
	candidate.Fingerprint = ""
	return false
}

func retainProposalFingerprint(proposal, prev *Emission, unchanged bool) {
	if unchanged && proposal.Fingerprint == "" && prev.Fingerprint != "" {
		proposal.Fingerprint = prev.Fingerprint
		if !proposal.sameOutput(prev) {
			proposal.Fingerprint = ""
		}
	}
}

func rebindAcceptedEmission(next, prev, candidate *Emission) *Emission {
	var proposal *Emission
	sameFingerprint := next.Fingerprint != "" && next.Fingerprint == prev.Fingerprint
	sameInput := candidate.inputHead == prev.inputHead
	renderChanged := !prev.Render.Equal(candidate.Render)
	retainsOutput := next.Complete && sameFingerprint && sameInput && !renderChanged
	retained := retainsOutput && prev.OutputReads.Valid() && prev.Reads.Valid()
	provenanceChanged := prev.syncOwnerKeys != candidate.syncOwnerKeys
	readsChanged := next.Reads != nil && (prev.Reads != next.Reads || prev.OutputReads != candidate.OutputReads)
	if provenanceChanged || !retained && (readsChanged || renderChanged) {
		rebound := *prev
		rebound.Render = candidate.Render
		rebound.Reads = next.Reads
		rebound.input, rebound.inputDoc, rebound.inputHead = next.input, next.inputDoc, next.inputHead
		rebound.syncOwnerKeys = candidate.syncOwnerKeys
		rebound.OutputReads = candidate.OutputReads
		proposal = &rebound
	} else {
		proposal = prev
	}
	return proposal
}

func (s *Store) acceptEmission(next, proposal, candidate, previous *Emission) {
	if next.Complete && proposal.Complete {
		*next = *proposal
		next.Reads = candidate.Reads
		next.input, next.inputDoc, next.inputHead = candidate.input, candidate.inputDoc, candidate.inputHead
		next.binding, next.previous = candidate.binding, candidate.previous
		next.accepted = true
	}
	s.retirePreviousEmission(proposal, previous)
}

func (s *Store) retirePreviousEmission(proposal, prev *Emission) {
	if prev != nil {
		if !proposal.Retains(prev.OutputReads) {
			s.Retire(prev.OutputReads)
		}
		if !proposal.Retains(prev.payloadReads) {
			s.Retire(prev.payloadReads)
		}
		for reads := range prev.borrowed {
			if !proposal.Retains(reads) {
				s.Retire(reads)
			}
		}
	}
}

type proposalState struct {
	stable    bool
	unchanged bool
}

func emissionProposalState(proposal, prev *Emission) proposalState {
	var unchanged bool
	stable := prev != nil &&
		(proposal == prev || sameMembership(prev, proposal) && slices.EqualFunc(prev.Children, proposal.Children, func(a, b Child) bool { return a.payload == b.payload }))
	if stable {
		for i := range proposal.entries {
			entry := &proposal.entries[i]
			if entry.objectChanged && entry.objectHead != nil && entry.objectHead.retained.Load() {
				stable = false
				break
			}
		}
	}
	unchanged = proposal == prev || proposal.sameContent(prev)
	if unchanged && len(proposal.Failures) == 0 && !proposal.Complete && prev.Complete {
		proposal.Complete = true
	}
	unchanged = unchanged && prev.Complete == proposal.Complete
	return proposalState{stable: stable, unchanged: unchanged}
}

func snapshotEmission(ps *shard, id manifest.NamedResource) (*producerSlot, *Emission, uint64) {
	ps.mu.RLock()
	slot := ps.slots[id]
	var prev *Emission
	var generation uint64
	if slot != nil {
		prev, generation = slot.current.Load(), slot.generation
	}
	ps.mu.RUnlock()
	return slot, prev, generation
}

func (s *Store) compactAdmissions(
	id manifest.NamedResource,
	next *Emission,
	byID map[manifest.NamedResource]int,
) ([]admission, bool) {
	var projections []ArtifactInput
	prepared := next.entries
	if !next.entriesOwned || !entriesMatch(next.Children, prepared) {
		prepared = s.prepareChildren(&next.Children, next.family)
	}
	dynamic := false
	compacted := prepared[:0]
	{
		entryValues2 := prepared
		for i := range entryValues2 {
			entry := entryValues2[i]
			child := entry.child
			if child.Obj.Named() == id {
				if len(compacted) == i {
					// ReadSet retains the unfiltered inventory for lazy captures.
					compacted = make([]admission, i, len(prepared)-1)
					copy(compacted, prepared[:i])
				}
				continue
			}
			child.Productions = slices.Clone(child.Productions)
			entry.child, entry.binding = child, next.childBinding(&child)
			projections = projectAdmissionInput(&entry, projections, len(prepared), len(compacted))
			if position, exists := byID[child.Obj.Named()]; exists &&
				(child.Generated || compacted[position].child.Generated) {
				previous := compacted[position].child
				if child.Doc != nil && previous.Generated || previous.Doc == nil && !previous.Generated {
					compacted[position] = entry
				}
				continue
			}
			byID[child.Obj.Named()] = len(compacted)
			compacted = append(compacted, entry)
			dynamic = dynamic || manifest.ProducerNeedsCandidates(child.Obj)
		}
	}
	prepared = compacted
	return prepared, dynamic
}

func (e *Emission) childBinding(child *Child) sourceBinding {
	// A generated prerequisite comes from the producer's declaration, before it reads the render source.
	if child.Generated && !child.VisibleGeneration {
		return e.inputHead.binding
	}
	return e.binding
}

func collectCurrentReferences(next *Emission, refs []manifest.NamedResource) []manifest.NamedResource {
	childValues3 := next.Children
	for childIndex2 := range childValues3 {
		child := childValues3[childIndex2]
		if child.Obj != nil {
			for ref := range manifest.References(child.Obj, manifest.ReferenceRelations) {
				refs = append(refs, ref.NamedResource)
			}
		}
	}
	return refs
}

func retainAdmissionTargets(entryValue *admission, retain func(manifest.NamedResource, manifest.NamedResource)) {
	entry := *entryValue
	for _, target := range entry.targets {
		retain(entry.child.Obj.Named(), target.NamedResource)
	}
}

func projectAdmissionInput(entry *admission, projections []ArtifactInput, preparedCount, position int) []ArtifactInput {
	child := entry.child
	if child.payload != nil {
		if projections == nil {
			projections = make([]ArtifactInput, preparedCount)
		}
		projections[position] = child.payload.Input(ArtifactContent | ArtifactRevision | ArtifactOrigin)
		entry.input = &projections[position]
	}
	return projections
}

type coverageReferences struct {
	refs       []manifest.NamedResource
	superseded []manifest.NamedResource
}

func (f *footprint) appendCoverageReferences(
	byID map[manifest.NamedResource]int,
	shadowed bool,
	references coverageReferences,
) coverageReferences {
	if _, replaced := byID[f.id]; replaced {
		references.superseded = append(references.superseded, f.record.Refs...)
	} else if !shadowed {
		references.refs = append(references.refs, f.record.Refs...)
	}
	return references
}

//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func (c Child) admissionTargets(
	refs []manifest.NamedResource,
	proven map[manifest.NamedResource][]manifest.NamedResource,
	superseded, retained []manifest.NamedResource,
) []manifest.ProducerTarget {
	candidates := slices.Clip(refs)
	for _, target := range proven[c.Obj.Named()] {
		if !slices.Contains(superseded, target) || slices.Contains(retained, target) {
			candidates = append(candidates, target)
		}
	}
	return manifest.ProducerTargets(c.Obj, candidates...)
}
