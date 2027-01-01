package store

import (
	"iter"
	"slices"
	"sync/atomic"

	"github.com/home-operations/flate/pkg/manifest"
)

// ReadSet retains the immutable inputs consumed by one execution.
// Its storage MUST remain owned until subscriptions and retained comparisons finish.
type ReadSet struct {
	work               *manifest.WorkRecorder
	warnings           []manifest.Warning
	advisories         AdvisoryEvidence
	produced           []admission
	invalid            atomic.Bool
	delivered          atomic.Bool
	accepted           atomic.Bool
	retired            atomic.Bool
	store              *Store
	id                 manifest.NamedResource
	inputs             *Input
	pendingProducers   *Input
	last               *Input
	local              Input
	spare              *Input
	capacity           int
	localRegistration  registration
	localRegistered    bool
	localDetailsUsed   bool
	spareRegistrations []registration
	spareProductions   []manifest.Production
	localDetails       inputDetails
	spareDetails       []inputDetails
	byID               map[manifest.NamedResource]*Input
	originHead         *registrationHead
	expected           [2]*acceptedAssessment
	acceptedRecord     acceptedAssessment
	emission           *emissionObservations
	acquisition        AcquisitionState
	hasAcquisition     bool
	hasToleratedCRDs   bool
	orderingAssessed   bool
	hasOrdering        bool
}

// Input co-owns a captured dependency and its authority registrations.
// Its observations MUST remain immutable while retained for content comparison.
type Input struct {
	Ref             manifest.DependencyRef
	next            *Input
	pendingProducer *Input
	object          registration
	view            capture
	details         atomic.Pointer[inputDetails]
	production      atomic.Pointer[registration]
	productions     productionCapture
	producer        uint64
	settled         bool
	watchProducer   bool
	gate            bool
	toleratedCRD    bool
	materializer    bool
	declaration     bool
	presenceOnly    bool
	required        bool
	qualification   bool
	ordering        bool
	orderingDefault bool
	hasStatus       bool
	derived         uint8
	acquisitionRead bool
}

type inputDetails struct {
	inputPayload

	cells            [reconciliationFacet - 2]atomic.Pointer[registration]
	gates            *readinessGate
	orderingExprs    []string
	inventory        *[shardCount]registration
	sourceGuard      atomic.Pointer[ReadSet]
	binding          *ReadSet
	artifactRead     ArtifactRead
	acquisition      *acceptedAssessment
	acquisitionState AcquisitionState
}

type inputPayload struct {
	objects             []manifest.BaseManifest
	artifact            Artifact
	artifactGenerations [3]uint64
	conditions          []Condition
	status              StatusInfo
}

type productionCapture struct {
	items []manifest.Production
	index *manifest.DiscoveryIndex
}

type readinessGate struct {
	ref          manifest.DependencyRef
	materializer bool
	next         *readinessGate
}

// Gate retains a readiness expression and its dependency purpose.
type Gate struct {
	manifest.DependencyRef

	Materializer bool
}

// Init starts an execution using caller-owned dependency storage.
// Reused storage MUST have no live or detached registration or output borrower.
func (r *ReadSet) Init(s *Store, id manifest.NamedResource, inputs []Input) {
	r.work = nil
	r.invalid.Store(false)
	r.delivered.Store(false)
	r.accepted.Store(false)
	r.retired.Store(false)
	r.local = Input{}
	r.localRegistration = registration{}
	r.localRegistered, r.localDetailsUsed = false, false
	r.spareRegistrations, r.spareProductions = nil, nil
	r.localDetails = inputDetails{}
	clear(inputs)
	r.store, r.id, r.capacity = s, id, len(inputs)
	r.inputs, r.last, r.spare, r.warnings, r.produced = nil, nil, nil, nil, nil
	r.pendingProducers = nil
	r.advisories = AdvisoryEvidence{}
	r.spareDetails, r.byID = nil, nil
	r.originHead, r.expected = nil, [2]*acceptedAssessment{}
	r.acceptedRecord = acceptedAssessment{}
	r.emission = nil
	r.acquisition, r.hasAcquisition = AcquisitionPending, false
	r.hasToleratedCRDs, r.orderingAssessed, r.hasOrdering = false, false, false
	for i := range inputs {
		inputs[i].next, r.spare = r.spare, &inputs[i]
	}
}

func (r *ReadSet) observe(input *Input, kind facet, generation uint64) {
	if cell := input.cell(kind); cell != nil && cell.head != nil {
		if kind != producerFacet && cell.generation.Load() != generation {
			r.invalid.Store(true)
		}
		return
	}
	r.activate(input, kind, generation)
	if details := input.details.Load(); kind == producerFacet && details != nil && details.binding != nil {
		r.bindAuthority(input, producerFacet, producerFacet)
	}
}

func (r *ReadSet) sample(id manifest.NamedResource, slot *producerSlot, record *Emission, watch bool) {
	if slot.id == r.id {
		if id == r.id {
			return
		}
		// A higher-ranked visible owner supplies this input. Its object registration tracks changes.
		if input := r.findInput(id); input != nil && input.object.head != nil && input.view.owner != nil &&
			PreferProducer(input.view.owner.id, r.id) {
			return
		}
	}
	r.sampleProducer(slot, record, watch)
}

func (r *ReadSet) sampleProducer(slot *producerSlot, record *Emission, watch bool) {
	input := r.input(slot.id)
	if input.pendingProducer == nil {
		input.pendingProducer = r.pendingProducers
		if input.pendingProducer == nil {
			// A self-link marks the tail and prevents duplicate registration work.
			input.pendingProducer = input
		}
		r.pendingProducers = input
	}
	input.watchProducer = input.watchProducer || watch
	if input.derived&capturedSettlement != 0 {
		if (!input.settled || watch) && input.producer != record.publication() {
			r.invalid.Store(true)
		}
		return
	}
	input.derived |= capturedSettlement
	input.producer = record.publication()
	input.settled = record != nil && record.Complete
}

func (r *ReadSet) activateProducers() {
	for r.pendingProducers != nil {
		input := r.pendingProducers
		r.pendingProducers, input.pendingProducer = input.pendingProducer, nil
		if r.pendingProducers == input {
			r.pendingProducers = nil
		}
		if input.derived&capturedSettlement != 0 && (!input.settled || input.watchProducer) &&
			(input.cell(producerFacet) == nil || input.cell(producerFacet).head == nil) {
			r.observe(input, producerFacet, 0)
		}
	}
}

// GetObject captures a named object, including its absence and supplying producer.
func (r *ReadSet) GetObject(id manifest.NamedResource) manifest.BaseManifest {
	return r.Capture(r.input(id))
}

// GetDeclaration captures the effective input authorized by static or accepted support.
func (r *ReadSet) GetDeclaration(id manifest.NamedResource) manifest.BaseManifest {
	input := r.input(id)
	input.declaration = true
	r.Capture(input)
	return input.view.declaration()
}

// HasDeclaration captures only the presence of an authorized declaration.
func (r *ReadSet) HasDeclaration(id manifest.NamedResource) bool {
	input := r.input(id)
	if input.derived&capturedObject == 0 {
		input.presenceOnly = true
	}
	input.declaration = true
	r.capture(input)
	return input.view.declaration() != nil
}

// DeclarationDocument returns the document and declaration from the same captured authority.
//
//nolint:gocritic // The declaration and document share captured authority.
func (r *ReadSet) DeclarationDocument(
	id manifest.NamedResource,
) (manifest.BaseManifest, map[string]any) {
	obj := r.GetDeclaration(id)
	return obj, r.input(id).view.child.Doc
}

// GeneratedDocument reports whether the captured declaration came from visible generation.
func (r *ReadSet) GeneratedDocument(id manifest.NamedResource) bool {
	input := r.input(id)
	return r.Capture(input) != nil && input.view.child.VisibleGeneration
}

// Capture records a caller-owned named input without reconstructing its identity index.
func (r *ReadSet) Capture(input *Input) manifest.BaseManifest {
	input.presenceOnly = false
	return r.capture(input)
}

func (r *ReadSet) capture(input *Input) manifest.BaseManifest {
	r.attachInput(input)
	id := input.Ref.NamedResource
	if input.derived&capturedObject != 0 {
		return input.view.child.Obj
	}
	for i := range r.produced {
		child := &r.produced[i]
		if child.child.Obj.Named() == id {
			input.view.child, input.view.independent = snapshotChild(&child.child), child.independent
			input.derived |= capturedObject
			return input.view.child.Obj
		}
	}
	self := id == r.id
	sh := r.store.shardFor(id)
	sh.mu.RLock()
	view := &input.view
	cell, present := sh.cells[id]
	sh.captureLocked(id, &cell, view)
	registration := &input.object
	registration.generation.Store(view.generation)
	registration.owner = r
	// An execution's own capture MUST keep the authority it needs to accept an assessment.
	if !present || input.declaration && !self && view.presence() == objectMissing {
		registration.generation.Store(0)
		registration.absent = input
		registration.head = &sh.absence
		registration.linkLocked()
	} else if cell.links != nil {
		registration.head = cell.links
		if cell.links.first.Load() == nil && !cell.links.detached.Load() {
			cell.links.generation.Store(view.generation)
		}
		registration.linkLocked()
	}
	sh.mu.RUnlock()
	if self && view.composed && view.payload != nil {
		r.sample(id, view.payloadOwner, view.payloadRecord, true)
		r.activateProducers()
	}
	if registration.head == nil {
		r.activate(input, objectFacet, view.generation)
	}
	input.derived |= capturedObject
	if self && r.originHead == nil && registration.absent == nil && registration.head != nil {
		r.originHead = registration.head
		for i := range r.expected {
			r.expected[i] = r.originHead.assessments[i].Load()
		}
	}
	r.captureSourceAuthorities(view)
	view.record = nil
	view.payloadRecord = nil
	return input.view.child.Obj
}

// Get returns the captured object asserted to T.
func (r *ReadSet) Get[T manifest.BaseManifest](id manifest.NamedResource) (T, bool) {
	obj, ok := r.GetObject(id).(T)
	return obj, ok
}

// Snapshot captures the declaration and requested readiness facts.
func (r *ReadSet) Snapshot(id manifest.NamedResource, conditions bool) (manifest.BaseManifest, Observation) {
	input := r.input(id)
	obj := r.Capture(input)
	var observed Observation
	observed.Statusful = obj != nil && manifest.KindOf(obj).Status || obj == nil && id.KindInfo().Status
	if observed.Statusful || obj == nil || conditions {
		details := r.details(input)
		if conditions && input.derived&capturedConditions == 0 {
			sh := r.store.shardFor(id)
			sh.mu.RLock()
			record := sh.conditions[id]
			generation := record.stamp().generation
			if !sh.cells[id].hidden {
				details.conditions = slices.Clone(record.conditions)
				details.status, input.hasStatus = record.statusInfo()
			}
			sh.mu.RUnlock()
			record.project(details.conditions)
			input.derived |= capturedConditions | capturedStatus
			r.observe(input, conditionFacet, generation)
		}
		observed.StatusInfo, _ = r.status(input)
		if conditions {
			observed.Conditions = details.conditions
		}
	}
	return obj, observed
}

// GetStatus captures the readiness condition used by an assessment.
func (r *ReadSet) GetStatus(id manifest.NamedResource) (StatusInfo, bool) {
	return r.status(r.input(id))
}

func (r *ReadSet) status(input *Input) (StatusInfo, bool) {
	details := r.details(input)
	if input.derived&capturedStatus == 0 {
		r.Capture(input)
		id := input.Ref.NamedResource
		sh := r.store.shardFor(id)
		sh.mu.RLock()
		record := sh.conditions[id]
		generation := record.stamp().generation
		if !sh.cells[id].hidden {
			details.status, input.hasStatus = record.statusInfo()
		}
		sh.mu.RUnlock()
		input.derived |= capturedStatus
		r.observe(input, conditionFacet, generation)
	}
	return details.status, input.hasStatus
}

// GetArtifact captures fetched content or accepted output for a dependency.
func (r *ReadSet) GetArtifact(id manifest.NamedResource, read ArtifactRead) Artifact {
	input := r.input(id)
	captured := input.derived&capturedArtifact != 0
	if !captured {
		r.Capture(input)
		if input.object.head == nil {
			return r.store.GetArtifact(id, read)
		}
	}
	details := r.details(input)
	var acquisition uint64
	if !captured {
		acquisition = r.captureArtifact(input, details)
	}
	if source, ok := details.artifact.(*SourceArtifact); ok && id != r.id && !source.Reads.Valid() {
		if captured {
			r.invalid.Store(true)
		} else {
			r.observe(input, acquisitionFacet, acquisition)
		}
		details.artifact = nil
		details.sourceGuard.Store(nil)
	}
	input.derived |= capturedArtifact
	if id == r.id && input.view.composed {
		details.artifactRead |= read
		return details.artifact
	}
	added := read &^ details.artifactRead
	details.artifactRead |= read
	for i := range 3 {
		if added&(1<<i) != 0 {
			kind := contentFacet + facet(i)
			r.observe(input, kind, details.artifactGenerations[i])
		}
	}
	if details.binding != nil && added != 0 {
		r.bindAuthority(input, contentFacet, originFacet)
	}
	return details.artifact
}

// ReadableSourceArtifact can return a descriptor without a file system.
func (r *ReadSet) ReadableSourceArtifact(id manifest.NamedResource, read ArtifactRead) (*SourceArtifact, bool) {
	artifact, _ := r.GetArtifact(id, read).(*SourceArtifact)
	readable := artifact.hasContent()
	// A producer's self-read requires a valid acquisition.
	if id == r.id {
		readable = artifact.Available()
	}
	return artifact, readable
}

// AwaitingReacquisition distinguishes invalidated content from a source published without content.
func (r *ReadSet) AwaitingReacquisition(id manifest.NamedResource) bool {
	input := r.findInput(id)
	return input != nil && input.cell(acquisitionFacet) != nil
}

// ContentGeneration identifies captured source material within this store only.
func (r *ReadSet) ContentGeneration(id manifest.NamedResource) uint64 {
	if input := r.findInput(id); input != nil {
		if details := input.details.Load(); details != nil && details.artifactRead&ArtifactContent != 0 {
			return details.artifactGenerations[0]
		}
	}
	return 0
}

func (r *ReadSet) captureArtifact(input *Input, details *inputDetails) uint64 {
	id := input.Ref.NamedResource
	if id == r.id && input.view.composed {
		if input.view.payload != nil {
			details.artifact = input.view.payload
			details.sourceGuard.Store(input.view.payload.Reads)
		}
		return 0
	}
	sh := r.store.shardFor(id)
	sh.mu.RLock()
	record := sh.artifacts[id]
	if !sh.cells[id].hidden {
		details.artifact = record.effective
	}
	acquisition := record.acquisitionHead.generation
	details.artifactGenerations = [3]uint64{
		record.generation,
		record.revisionHead.generation,
		record.originHead.generation,
	}
	sh.mu.RUnlock()
	if e, ok := details.artifact.(*Emission); ok && !emissionCurrent(e, new(input.view)) {
		details.artifact = nil
	}
	if source, ok := details.artifact.(*SourceArtifact); ok {
		details.sourceGuard.Store(source.Reads)
	}
	return acquisition
}

// Productions captures all contributors and discovery evidence for a named input.
func (r *ReadSet) Productions(id manifest.NamedResource, index *manifest.DiscoveryIndex) []manifest.Production {
	input := r.input(id)
	input.derived |= capturedProductions
	return r.productions(input, index)
}

// IncomingProductions captures prospective source and contributor evidence without reading the target.
//
//nolint:gocritic // Immutable value inputs preserve snapshot semantics.
func (r *ReadSet) IncomingProductions(child Child, index *manifest.DiscoveryIndex) []manifest.Production {
	result := productionResult{reads: r, incoming: &child, watch: true}
	r.store.visitProductions(child.Obj.Named(), index, &result)
	if r.emission != nil {
		r.emission.incoming = append(r.emission.incoming, incomingObservation{
			child: child, index: index, productions: result.out,
		})
	}
	return result.out
}

func (r *ReadSet) productions(input *Input, index *manifest.DiscoveryIndex) []manifest.Production {
	captured := &input.productions
	if captured.items == nil {
		captured.index = index
		result := productionResult{reads: r, captureTarget: true, watch: true}
		r.store.visitProductions(input.Ref.NamedResource, index, &result)
		captured.items = result.out
		// Construction can rebuild its records in place until the index is frozen.
		if n := len(result.out); n != 0 && !result.owned && index != nil && index != r.store.index.Load() {
			if n > len(r.spareProductions) {
				r.spareProductions = make([]manifest.Production, n)
			}
			captured.items = r.spareProductions[:n:n]
			r.spareProductions = r.spareProductions[n:]
			copy(captured.items, result.out)
		}
		if captured.items == nil {
			captured.items = []manifest.Production{}
		}
	}
	return captured.items
}

// Materializer selects and captures the runnable declaration supplying a production.
//
//nolint:gocritic // The SDK preserves this value input and its snapshot boundary.
func (r *ReadSet) Materializer(id manifest.NamedResource, production manifest.Production) manifest.NamedResource {
	owner := production.Owner
	if declaration := production.Declaration; declaration != (manifest.NamedResource{}) &&
		manifest.KindOf(r.GetObject(declaration)).Runnable {
		owner = declaration
		sh := r.store.shardFor(owner)
		sh.mu.RLock()
		slot := sh.slots[owner]
		if slot != nil {
			r.sample(id, slot, slot.current.Load(), false)
		}
		sh.mu.RUnlock()
		r.activateProducers()
	}
	return owner
}

// UnsettledProducers captures contributors needed to supply an unpublished declaration.
// Availability MUST NOT become a content projection for artifact reuse.
func (r *ReadSet) UnsettledProducers(id manifest.NamedResource) []manifest.NamedResource {
	input := r.input(id)
	productions := r.productions(input, nil)
	var pending []manifest.NamedResource
	if new(input.view).declaration() == nil {
		productionValues2 := productions
		for productionIndex2 := range productionValues2 {
			production := productionValues2[productionIndex2]
			owner := r.Materializer(id, production)
			if owner != (manifest.NamedResource{}) && owner != id && !r.input(owner).settled &&
				!slices.Contains(pending, owner) {
				pending = append(pending, owner)
			}
		}
	}
	if r.emission != nil {
		r.emission.unsettled = append(r.emission.unsettled, unsettledObservation{id: id, producers: pending})
	}
	return pending
}

// ListObjects captures the kind bucket and every candidate consulted by selection.
func (r *ReadSet) ListObjects(group, kind string) []manifest.BaseManifest {
	key := manifest.NamedResource{Group: group, Kind: kind}
	input := r.input(key)
	details := r.details(input)
	if input.derived&capturedObjects != 0 {
		return details.objects
	}
	var ids []manifest.NamedResource
	if group == "" && kind == "" {
		inventory := new([shardCount]registration)
		r.store.rLockAll()
		// Shard writers read the inventory pointer, so it MUST be published under the shard locks.
		details.inventory = inventory
		for i, sh := range r.store.shards {
			cell := &inventory[i]
			cell.head, cell.absent, cell.owner = &sh.absence, input, r
			cell.linkLocked()
			for id := range sh.cells {
				ids = append(ids, id)
			}
		}
		r.store.rUnlockAll()
	} else {
		sh := r.store.shardFor(key)
		sh.mu.RLock()
		bucketKey := kindID{group, kind}
		bucket := sh.byName[bucketKey]
		ids = make([]manifest.NamedResource, 0, len(bucket.names))
		generation := bucket.visitIdentities(bucketKey, func(id manifest.NamedResource) {
			ids = append(ids, id)
		})
		sh.mu.RUnlock()
		r.observe(input, bucketFacet, generation)
	}
	slices.SortFunc(ids, manifest.NamedResource.Compare)
	missing := len(ids)
	for captured := r.inputs; captured != nil; captured = captured.next {
		if _, found := slices.BinarySearchFunc(ids, captured.Ref.NamedResource, manifest.NamedResource.Compare); found {
			missing--
		}
	}
	r.reserve(max(0, missing))
	out := make([]manifest.BaseManifest, 0, len(ids))
	for _, id := range ids {
		if obj := r.GetObject(id); obj != nil {
			out = append(out, obj)
		}
	}
	details.objects, input.derived = out, input.derived|capturedObjects
	return out
}

// GetEmission binds candidate output to this execution's captured declaration and source.
func (r *ReadSet) GetEmission(id manifest.NamedResource) (manifest.BaseManifest, map[string]any, Emission) {
	return r.store.getEmission(r, id)
}

// ID identifies the execution that owns these inputs.
func (r *ReadSet) ID() manifest.NamedResource { return r.id }

// Inputs yields the concrete identities captured by the completed execution.
// The owning output MUST keep the read set immutable throughout iteration.
func (r *ReadSet) Inputs() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if r == nil {
			return
		}
		for input := r.inputs; input != nil; input = input.next {
			if input.Ref.Name != "" && !yield(input.Ref.NamedResource) {
				return
			}
		}
	}
}

// SetPreflight publishes a changed structural admission decision.
func (s *Store) SetPreflight(id manifest.NamedResource, failure PreflightFailure) {
	sh := s.shardFor(id)
	sh.mu.Lock()
	cell := sh.cells[id]
	if cell.preflight == failure.Message && cell.preflightCycle == failure.DependencyCycle {
		sh.mu.Unlock()
		return
	}
	sh.requireCapacityLocked(cell.authority)
	cell.preflight, cell.preflightCycle = failure.Message, failure.DependencyCycle
	sh.advanceObjectLocked(&cell)
	sh.cells[id] = cell
	sh.mu.Unlock()
}

func (u *objectUpdate) consumeTarget() {
	if u.target != nil {
		u.target.consumed.Store(true)
	}
	if u.production != nil {
		u.production.consumed.Store(true)
	}
}

// Raw admission MUST retain authority without retaining the proposal's other inputs.
func (r *ReadSet) bindAuthority(input *Input, first, last facet) *Input {
	details := r.details(input)
	if details.binding == nil {
		details.binding = new(ReadSet)
		details.binding.Init(r.store, r.id, nil)
	}
	bound := details.binding.input(input.Ref.NamedResource)
	details.binding.details(bound)
	if first == contentFacet && (bound.cell(contentFacet) == nil || bound.cell(contentFacet).head == nil) {
		bound.details.Load().sourceGuard.Store(details.sourceGuard.Load())
	}
	for kind := first; kind <= last; kind++ {
		before := input.cell(kind)
		if before == nil || before.head == nil {
			continue
		}
		after := bound.cell(kind)
		if after != nil && after.head != nil {
			continue
		}
		if before.absent != nil {
			if kind == producerFacet {
				bound.producer = input.producer
			}
			details.binding.activate(bound, kind, 0)
			continue
		}
		if after == nil {
			after = details.binding.newRegistration(bound, kind)
		}
		after.head = before.head
		after.generation.Store(before.generation.Load())
		after.retain()
		details.binding.publishRegistration(bound, kind, after)
	}
	return bound
}

// SourceAdmission captures whether accepted output still permits initial source support.
func (r *ReadSet) SourceAdmission(id, source manifest.NamedResource) bool {
	r.GetArtifact(source, ArtifactContent)
	if r.emission != nil {
		r.Capture(r.input(id))
	}
	result := productionResult{reads: r, source: source, open: true, watch: true}
	r.store.visitProductions(id, nil, &result)
	if r.emission != nil {
		r.emission.sources = append(
			r.emission.sources,
			sourceAdmissionObservation{id: id, source: source, admitted: result.open},
		)
	}
	return result.open
}

// Promotions captures source-family evidence before conditional raw-file admission.
// The target itself is a mutation precondition until admission has completed.
func (r *ReadSet) Promotions(id manifest.NamedResource, index *manifest.DiscoveryIndex) []manifest.Production {
	result := productionResult{reads: r}
	r.store.visitProductions(id, index, &result)
	return result.out
}

// Bind attaches consumed provenance and retains prospective children before publication.
func (r *ReadSet) Bind(emission *Emission) {
	previous := emission.previous
	if emission.Reads != r {
		_, _, captured := r.GetEmission(r.id)
		emission.input, emission.inputDoc, emission.inputHead = captured.input, captured.inputDoc, captured.inputHead
		emission.syncOwnerKeys = captured.syncOwnerKeys
		emission.binding, emission.coverage = captured.binding, captured.coverage
		emission.renderCache = captured.renderCache
		previous = captured.previous
		captured.Finish()
	}
	emission.Reads = r
	emission.entriesOwned = true
	if previous != nil {
		shared := len(emission.Children) == len(previous.Children) &&
			(len(emission.Children) == 0 || &emission.Children[0] == &previous.Children[0])
		emission.entriesOwned = !shared && !entriesMatch(emission.Children, previous.entries)
	}
	if emission.entriesOwned {
		emission.entries = r.store.prepareChildren(&emission.Children, r.store.index.Load())
	} else {
		emission.entries = previous.entries
	}
	r.produced = emission.entries
}

// Matches recaptures a predecessor's consumed projections in a fresh execution.
func (r *ReadSet) Matches(previous *ReadSet) bool {
	return r.matches(previous, false)
}

func (r *ReadSet) matches(previous *ReadSet, exact bool) bool {
	if previous == nil {
		return false
	}
	for input := previous.inputs; input != nil; input = input.next {
		if !r.matchesInput(input, exact) {
			return false
		}
	}
	return r.Valid()
}

// Close retires captured assessment cells and the origin's borrowed output.
// Callers MUST stop work for the origin before closing.
func (r *ReadSet) Close() {
	r.Retire()
	sh := r.store.shardFor(r.id)
	sh.mu.RLock()
	source := sh.artifacts[r.id].value
	var accepted [2]*acceptedAssessment
	if head := sh.cells[r.id].links; head != nil {
		for i := range accepted {
			accepted[i] = head.assessments[i].Load()
		}
	}
	var inventory *Emission
	if slot := sh.slots[r.id]; slot != nil {
		inventory = slot.current.Load()
	}
	sh.mu.RUnlock()
	for _, descriptor := range accepted {
		if descriptor != nil {
			descriptor.reads.Retire()
		}
	}
	if source != nil {
		source.Reads.Retire()
	}
	if inventory != nil {
		inventory.Reads.Retire()
		inventory.OutputReads.Retire()
		inventory.payloadReads.Retire()
		for borrowed := range inventory.borrowed {
			borrowed.Retire()
		}
	}
}

func sameReadinessGate(aValue, bValue *manifest.DependencyRef) bool {
	a := *aValue
	b := *bValue
	if a.ReadyExpr != b.ReadyExpr {
		if a.ReadyExpr == nil || b.ReadyExpr == nil || *a.ReadyExpr != *b.ReadyExpr {
			return false
		}
		a.ReadyExpr = b.ReadyExpr
	}
	return a == b
}

const (
	capturedObject uint8 = 1 << iota
	capturedConditions
	capturedArtifact
	capturedSettlement
	capturedStatus
	initializedInput
	capturedProductions
	capturedObjects
)

const (
	allocationGrowthFactor = 2
	indexedInputBlock      = 64
)

func (r *ReadSet) captureSourceAuthorities(view *capture) {
	if view.binding != nil && view.binding.Ref.NamedResource != r.id {
		r.GetObject(view.binding.Ref.NamedResource)
		r.GetArtifact(view.binding.Ref.NamedResource, ArtifactContent)
		if view.bound && !view.binding.sourceCurrent() {
			r.invalid.Store(true)
		}
	}
	if view.support != nil && view.support.Ref.NamedResource != r.id {
		r.GetObject(view.support.Ref.NamedResource)
		r.GetArtifact(view.support.Ref.NamedResource, ArtifactContent)
		if view.bound && !view.support.productionCurrent() {
			r.invalid.Store(true)
		}
	}
}

func (sh *shard) resetInclusion(s *Store, id manifest.NamedResource, cell *objectCell) eventDispatch {
	var dispatch eventDispatch
	updated, _ := sh.setConditionLocked(id, new(readyCondition(StatusPending, "", "")), StatusInfo{}, false)
	if !sh.derived || !cell.hidden {
		dispatch = fireUnderLock(s, EventStatusUpdated, id)
		if dispatch.listeners != nil {
			dispatch.payload, _ = updated.statusInfo()
		}
	}
	return dispatch
}
