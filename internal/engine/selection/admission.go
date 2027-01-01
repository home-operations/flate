package selection

import (
	"cmp"
	"context"
	"iter"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type (
	admissionRole  struct{ needed, selected, dirty, ordinary, readiness, fatal, materialize bool }
	admissionState struct {
		ordinal, incoming                         int
		productions, observedProductions          []manifest.Production
		role, walked                              admissionRole
		consumer, generation, restoration, claim  int
		changed, seed, direct, rescan, requested  bool
		walkedOnce, productionsKnown, listed      bool
		selectorInput                             bool
		eligible, declarationChanged, staticOwner bool
		comparingDeclaration                      bool
		initialKnown, directKnown                 bool
		captured, pendingPrerequisites            bool
		productionObservation                     uint64
		publication                               uint64
		affected, affectedKnown                   bool
		readinessAffected, materializationChecked bool
	}
)

type admissionIdentity struct {
	id           manifest.NamedResource
	stableOwner  int
	stableObject manifest.BaseManifest
}

func (r admissionRole) evaluationOnly(changedOnly bool) bool {
	return evaluationOnly(changedOnly, r.ordinary, r.readiness)
}

func (r admissionRole) axes() [6]bool {
	return [6]bool{r.needed, r.selected, r.dirty, r.ordinary, r.fatal, r.materialize}
}

//nolint:containedctx // The input read context is borrowed only during synchronous evaluation.
type admissionClosure struct {
	evaluationContext   context.Context
	declarationContents func(map[string]any) store.DeclarationContent

	productionObservation                       uint64
	prerequisitesMatched, prerequisitesComplete bool
	pendingPrerequisites                        []manifest.NamedResource

	changes            *change.Set
	configuredInput    *store.SourceArtifact
	publication        uint64
	construction       uint64
	sourceFacts        map[manifest.NamedResource]*SourceFacts
	sourceReads        *store.ReadSet
	candidates         [2][2][]*OccurrenceFacts
	candidatesKnown    [2]bool
	copyOwners         map[manifest.NamedResource]copyCandidate
	deriving           bool
	frozen, sideKnown  bool
	side               manifest.TreeSide
	identities         []admissionIdentity
	session            *Session
	decision           *Decision
	facts              census
	nativeRoots        []NativeRootFacts
	excludedNative     map[manifest.NamedResource]bool
	catalog            *admissionCatalog
	context            SourceContext
	scopes             entryScopeCapture
	historyOwners      map[manifest.NamedResource][]manifest.SourceEvidence
	missing            missingPolicy
	objects            admissionReader
	rootReads          admissionRootReader
	orderingReads      *store.ReadSet
	nextGeneration     map[manifest.NamedResource]int
	generation         []store.Child
	owner              manifest.NamedResource
	proposal           *Admission
	states             map[manifest.NamedResource]admissionState
	counts             [6]int
	collecting         bool
	ownerCandidates    []RootCoveringOwner
	ownersKnown        bool
	bootstrapOwners    map[manifest.NamedResource]bootstrapReaders
	capturedRoots      map[manifest.NamedResource]*capturedRootEvidence
	ownerClaims        ownerClaimCache
	children           map[manifest.NamedResource]store.Child
	hydrated           map[manifest.NamedResource]*occurrencePreparation
	queue              []manifest.NamedResource
	searched           map[materializerDemand]bool
	dataOnly           map[dataPackage]bool
	entryPending       map[manifest.NamedResource]bool
	inputScratch       [1]manifest.NamedResource
	sourceInputs       []manifest.NamedResource
	accepted           map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord
	historyProductions map[manifest.NamedResource][]manifest.Production
	replace            map[manifest.NamedResource]bool
	history            map[manifest.NamedResource]struct {
		Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
		Complete bool
	}
}

// Prepare computes the local declaration and input closure without publishing membership or objects.
// History is invocation-local borrowed evidence; complete inventories replace only their owner's support.
func (l *Session) Prepare(
	ctx context.Context,
	request PrepareRequest, //nolint:gocritic // Admission retains an independent snapshot of the caller request.
) (*Admission, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entry := l.entry.Load()
	currentSource := l.facts.SourceFacts(manifest.BootstrapSourceID, nil)
	request.Changes = cmp.Or(request.Changes, currentSource.Comparison)
	preparation := request.preparation(l)
	closure := &preparation.closure
	if closure.session != l {
		return nil, manifest.NewError(manifest.ErrInput, nil, "admission preparation belongs to a different loader")
	}
	proposal := &Admission{
		Request:       request,
		preparation:   preparation,
		entry:         entry,
		producerOwner: preparation.producerOwner,
	}
	if request.Preparation == nil {
		proposal.local = preparation
	}
	if decision := preparation.reusable(ctx, &request, &currentSource, false); decision != nil {
		proposal.reuse(preparation, decision)
		return proposal, nil
	}
	closure.context = currentSource.Context
	if closure.context.Frozen {
		closure.catalog = l.catalogSnapshot(closure.context.Roots)
	}
	proposal.scopes.capture(currentSource.EntryScopes)
	preparation.completed = nil
	closure.captureEntryScopes(&proposal.scopes, request.Owner, request.LookupScope)
	proposal.captureReads(l, request.Reads.Work())
	closure.proposal, closure.objects, closure.deriving, closure.decision = proposal, proposal.reads, false, l.Snapshot()
	defer func() {
		closure.capturedRoots, closure.ownerCandidates, closure.candidates = nil, nil, [2][2][]*OccurrenceFacts{}
		closure.ownerClaims, closure.bootstrapOwners = nil, nil
	}()
	if !l.guardCurrent(proposal) {
		proposal.stale = true
		return proposal, nil
	}

	preparation.acceptAcquired(request.Acquired)
	if err := closure.refreshPrerequisites(ctx, preparation.evidence, &request); err != nil {
		closure.nextGeneration = nil
		proposal.Retire()
		return nil, err
	}
	defer l.store.Retire(preparation.evidence)
	preparation.evidence = proposal.reads
	closure.resetDemand()
	closure.generation, closure.owner, closure.history, closure.historyOwners, closure.missing =
		request.Generation, request.Owner, request.History, request.HistoryOwners, request.Missing
	closure.changes, closure.configuredInput, closure.frozen, closure.sideKnown, closure.side =
		request.Changes, currentSource.ConfiguredInput, closure.context.Frozen, closure.context.SideKnown, closure.context.Side
	closure.construction = closure.context.ConstructionRevision
	proposal.Revision = closure.decision.version()
	_, err := closure.evaluate(ctx, &request)
	if err = closure.finishPreparation(ctx, err); err == nil {
		proposal.retainSourceEvidence(ctx)
	}
	// Root decisions and any errors they produce share one read set. Validate it before acquisition.
	if canceled := ctx.Err(); canceled != nil {
		err = canceled
	} else if !proposal.reads.Valid() {
		proposal.stale = true
		return proposal, nil
	}
	if err != nil {
		proposal.Retire()
		return nil, err
	}
	return proposal, nil
}

func (r *PrepareRequest) preparation(s *Session) *Preparation {
	var preparation *Preparation
	if r.Preparation != nil {
		preparation = *r.Preparation
	}
	if preparation == nil {
		preparation = &Preparation{closure: admissionClosure{session: s, facts: s.facts}}
	}
	if r.Preparation != nil {
		*r.Preparation = preparation
	}
	return preparation
}

func (a *Admission) captureReads(s *Session, work *manifest.WorkRecorder) {
	a.reads = &a.owned
	owner := manifest.NamedResource{}
	if a.Request.Reads != nil {
		owner = a.Request.Reads.ID()
	}
	a.reads.Init(s.store, owner, a.inputStorage[:])
	a.reads.SetWork(work)
	if a.Request.AwaitEmission && s.request.Changed {
		a.reads.TrackEmission()
	}
}

func (c *admissionClosure) derive() {
	if !c.deriving && c.proposal != nil {
		c.deriving = true
		c.objects.WorkScope().Admission().Add(&manifest.WorkCounts{Attempts: 1, OwnerPrepares: 1})
	}
}

func (c *admissionClosure) refreshPrerequisites(
	ctx context.Context,
	previous *store.ReadSet,
	request *PrepareRequest,
) error {
	if request.Invocation && !c.session.comparisonOnly || len(request.OrderingCandidates) != 0 {
		c.proposal.reads.ReserveIndex(c.facts.SelectionIndex())
	}
	c.ownerCandidates, c.ownersKnown = c.ownerCandidates[:0], false
	c.bootstrapOwners = nil
	clear(c.capturedRoots)
	clear(c.ownerClaims)
	c.productionObservation++
	c.pendingPrerequisites = c.pendingPrerequisites[:0]
	interpretation := c.construction == c.context.ConstructionRevision && c.frozen == c.context.Frozen &&
		c.sideKnown == c.context.SideKnown && c.side == c.context.Side
	// Production reads in matchesPreparation MUST observe this preparation before observations can be reused.
	c.prerequisitesMatched = false
	sameGeneration := c.captureGeneration(request)
	c.prerequisitesMatched = c.prerequisitesComplete && sameGeneration &&
		c.matchesPreparation(previous, request, interpretation)
	c.prerequisitesComplete = false
	if c.prerequisitesMatched {
		return nil
	}
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		if err := ctx.Err(); err != nil {
			return err
		}
		if previous == nil || !state.initialKnown && !state.productionsKnown {
			state.captured = false
			c.states[id] = state
			continue
		}
		matched := c.matchesPrerequisites(id, &state, previous, request)
		state.captured = matched && interpretation
		if !matched || !interpretation {
			state.initialKnown, state.directKnown, state.productionsKnown = false, false, false
			state.seed, state.affectedKnown = false, false
			state.productions = nil
			if state.ordinal != 0 {
				identity := &c.identities[state.ordinal-1]
				identity.stableObject, identity.stableOwner = nil, 0
			}
			delete(c.children, id)
			delete(c.hydrated, id)
		}
		c.states[id] = state
	}
	return nil
}

func (c *admissionClosure) matchesPrerequisites(
	id manifest.NamedResource,
	state *admissionState,
	previous *store.ReadSet,
	request *PrepareRequest,
) bool {
	object, matched := c.matchesDeclarationContent(id, state, previous, request)

	for source := range c.sources(id) {
		c.boundSource(source)
		if !matched {
			continue
		}
		if currentChanges := request.Changes; c.changes != currentChanges {
			before, beforeInputs, beforeDeclarations := c.changes.ForSource(source)
			current, currentInputs, currentDeclarations := currentChanges.ForSource(source)
			matched = before == current && beforeInputs == currentInputs && beforeDeclarations == currentDeclarations
		}
		matched = matched && c.proposal.reads.MatchesContent(previous, source)
	}
	for ref := range c.references(id, object) {
		if ref.Selector != nil {
			c.objects.ListObjects(ref.Group, ref.Kind)
		}
		if ref.Name != "" {
			c.objects.GetObject(ref.NamedResource)
			matched = matched && c.proposal.reads.MatchesContent(previous, ref.NamedResource)
		}
	}
	return matched
}

func (c *admissionClosure) matchesDeclarationContent(
	id manifest.NamedResource,
	state *admissionState,
	previous *store.ReadSet,
	request *PrepareRequest,
) (manifest.BaseManifest, bool) {
	var incoming store.Child
	if index := c.nextGeneration[id]; index != 0 {
		incoming = request.Generation[index-1]
	}
	productions := c.observeProductions(id, state, &incoming, request)
	object := c.objects.GetObject(id)
	matched := c.proposal.reads.MatchesContent(previous, id)
	record, _ := c.facts.SelectionIndex().Lookup(id)
	if child := c.children[id]; child.Obj != nil {
		indexed := record.Builder != "" && c.capturedRoot(id).PreparedRoot != ""
		if child.SourceSupport != (manifest.NamedResource{}) && record.Builder == "" {
			// File observations MUST follow source content, independent of the effective declaration.
			c.objects.GetArtifact(child.SourceSupport, store.ArtifactContent)
			matched = c.proposal.reads.MatchesContent(previous, child.SourceSupport)
		} else if child.SourceSupport != (manifest.NamedResource{}) || indexed {
			// Admission changes the target's presence, but the source still owns its derivation.
			current, document := c.objects.DeclarationDocument(id)
			matched = manifest.Equal(child.Obj, current) && manifest.ValueEqual(child.Doc, document) &&
				slices.Equal(state.productions, productions)
		}
	}
	if hydrated := c.hydrated[id]; hydrated != nil {
		ownerOutput := c.occurrenceOwnerOutput(id, hydrated.owner)
		input := c.objects.GetArtifact(hydrated.key.source, store.ArtifactContent)
		producerMatches := input == hydrated.key.artifact && ownerOutput == hydrated.ownerOutput &&
			slices.Equal(hydrated.child.Productions, productions)
		matched = matched && producerMatches && c.matchesOccurrence(id, &hydrated.key)
	}
	if incoming.Obj == nil {
		return object, matched
	}
	if previousChild := c.incoming(id); previousChild.Obj != nil {
		return object, manifest.Equal(previousChild.Obj, incoming.Obj) &&
			manifest.ValueEqual(previousChild.Doc, incoming.Doc) && slices.Equal(state.productions, productions)
	}
	current, document := c.objects.DeclarationDocument(id)
	if incoming.Doc == nil {
		incoming.Doc = document
	}
	return object, matched && manifest.Equal(current, incoming.Obj) && manifest.ValueEqual(document, incoming.Doc)
}

func (c *admissionClosure) resetDemand() {
	c.counts = [6]int{}
	c.collecting = false
	c.candidatesKnown = [2]bool{}
	clear(c.copyOwners)
	c.sourceInputs = c.sourceInputs[:0]
	c.queue = c.queue[:0]
	clear(c.searched)
	clear(c.entryPending)
	clear(c.historyProductions)
	clear(c.accepted)
	clear(c.replace)
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		state.role, state.walked = admissionRole{}, admissionRole{}
		state.consumer, state.restoration, state.claim, state.incoming = 0, 0, 0, 0
		state.pendingPrerequisites, state.readinessAffected = false, false
		state.materializationChecked, state.selectorInput = false, false
		state.changed, state.rescan, state.requested, state.walkedOnce, state.listed = false, false, false, false, false
		c.states[id] = state
	}
}

func (a *Admission) retainSourceEvidence(ctx context.Context) {
	//nolint:gocritic // Acquisition values MUST remain immutable while this preparation borrows them.
	for key, result := range a.preparation.acquired {
		if result.Reads != a.reads && !result.fixedOccurrence() {
			delete(a.preparation.acquired, key)
		}
	}
	c := &a.preparation.closure
	for i := range a.Objects {
		child := &a.Objects[i]
		a.reads.GetArtifact(store.AdmissionSource(child, manifest.BootstrapSourceID), store.ArtifactContent)
		id := child.Obj.Named()
		if hydrated := c.hydrated[id]; hydrated != nil && a.occurrences[id] != hydrated {
			if a.preparation.occurrences[id] == hydrated {
				c.logOccurrence(ctx, "reused", hydrated, "matching evidence")
			} else {
				c.retainOccurrence(id, hydrated)
			}
		}
	}
}

func (c *admissionClosure) outsideEntry(owner, child manifest.NamedResource) bool {
	return !c.scopes.scopes.Scope(owner).Allows(child)
}

func (c *admissionClosure) selectsChild(owner, id manifest.NamedResource) bool {
	if c.outsideEntry(owner, id) {
		return false
	}
	selection := c.session.request
	return len(selection.Roots) == 0 || selection.Matches(id) || selection.Roots[0].Name != "" ||
		selection.Roots[0].Namespace == ""
}

func (c *admissionClosure) evaluate(
	ctx context.Context, request *PrepareRequest,
) (*Admission, error) {
	if request.Changes != nil || len(c.session.request.Roots) != 0 {
		c.evaluationContext = ctx
		defer func() { c.evaluationContext = nil }()
	}
	c.captureIncoming()
	if request.CompleteGeneration {
		c.withdrawOrdering(request.Owner)
	}
	if len(c.history) != 0 {
		c.readHistory()
	}

	if len(request.OrderingCandidates) != 0 {
		return c.proposal, c.start(ctx, c.materializers)
	}
	if err := c.seedAdmission(ctx, request, c.materializers); err != nil {
		return nil, err
	}
	return c.finishAdmission(ctx, c.materializers)
}

func (c *admissionClosure) role(id manifest.NamedResource) admissionRole {
	state, known := c.states[id]
	role := state.role
	snapshot := c.decision
	if !snapshot.execution {
		return role
	}
	roles := c.decisionRoles(id, known)
	role.needed = role.needed || roles&needed != 0
	role.selected = role.selected || roles&selected != 0
	if role.selected && c.scopes.scopes != nil {
		role.selected = c.lookupEligible(id)
	}
	role.dirty = role.dirty || contentChanged(roles)
	role.ordinary = role.ordinary || roles&ordinary != 0
	role.materialize = role.materialize || roles&promoted != 0
	role.readiness = role.readiness || roles&readiness != 0
	role.fatal = role.fatal || roles&fatal != 0
	return role
}

func (c *admissionClosure) decisionRoles(id manifest.NamedResource, known bool) uint8 {
	if !known {
		if c.states == nil {
			c.states = make(map[manifest.NamedResource]admissionState)
		}
		c.states[id] = admissionState{}
	}
	return c.decision.roles(id)
}

func (c *admissionClosure) add(id manifest.NamedResource, role admissionRole) {
	if c.mergeRole(id, &role) {
		c.assignRole(id, role)
	}
}

func (c *admissionClosure) mergeRole(id manifest.NamedResource, role *admissionRole) bool {
	if id == (manifest.NamedResource{}) || !role.needed && !role.readiness {
		return false
	}
	previous := c.role(id)
	role.needed, role.selected, role.dirty = role.needed ||
		previous.needed, role.selected ||
		previous.selected, role.dirty ||
		previous.dirty
	role.ordinary = role.ordinary || previous.ordinary || role.selected
	role.readiness = role.readiness || previous.readiness
	role.fatal = role.fatal || previous.fatal
	role.materialize = role.materialize || previous.materialize
	initialInvocation := c.proposal.Request.Invocation && len(c.generation) == 0
	if c.decision.execution && previous == *role && !initialInvocation && c.incoming(id).Obj == nil {
		record := c.record(id)
		if record.Path == "" && c.facts.AdmissionCandidate(id).Obj == nil &&
			!Root(*c.capturedRoot(id)).InitialAdmitted || c.objects.GetObject(id) != nil {
			return false
		}
	}
	return c.states[id].role != *role
}

func (c *admissionClosure) assignRole(id manifest.NamedResource, role admissionRole) {
	record := c.record(id)
	root := record.Origin.Policy(id, nil).Root
	if c.incoming(id).Obj != nil {
		root = c.incoming(id).Policy(id).Root
	} else if !HasPhysicalDeclaration(record.Path, record.Builder) {
		_, policy := c.objects.Lookup(id)
		root = policy.Root && c.objects.HasDeclaration(id)
	}
	if !root {
		role.selected, role.fatal = false, false
	} else if role.selected && c.scopes.scopes != nil && !c.lookupEligible(id) {
		role.selected = false
	}
	state := c.states[id]
	if c.states == nil {
		c.states = map[manifest.NamedResource]admissionState{}
	}
	previous := state.role.axes()
	for axis, present := range role.axes() {
		if present && !previous[axis] {
			c.counts[axis]++
		}
	}
	state.role = role
	c.states[id] = state
	if !c.collecting {
		c.queue = append(c.queue, id)
	}
}

func (c *admissionClosure) markChanged(id manifest.NamedResource) {
	state := c.states[id]
	state.changed = true
	c.states[id] = state
}

func (c *admissionClosure) seedAdmission(
	ctx context.Context,
	request *PrepareRequest,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	if request.Invocation {
		if !c.session.comparisonOnly {
			if err := c.start(ctx, materializers); err != nil {
				return err
			}
		} else if c.proposal.Request.construction {
			c.demandComparisonSources()
		}
		for _, owner := range c.session.orderingComparison {
			c.needOrderingOwner(manifest.NamedResource{}, owner)
		}
	}
	if request.Reads != nil {
		c.seedReadDemand(request.Reads)
	}
	if len(request.ContentReferences) != 0 {
		c.qualifyContentReads(request.Owner, request.ContentReferences)
	}

	for i := range c.generation {
		if child := &c.generation[i]; child.Obj != nil {
			if err := c.selectIncoming(child.Obj.Named()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *admissionClosure) finishAdmission(
	ctx context.Context,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) (*Admission, error) {
	for first := 0; ; {
		if err := c.walk(ctx, materializers); err != nil {
			return nil, err
		}
		if first == len(c.sourceInputs) {
			break
		}
		c.queue = c.queue[:0]
		inputs := c.sourceInputs[first:]
		first = len(c.sourceInputs)
		if err := c.qualifySourceInputs(ctx, inputs); err != nil {
			return nil, err
		}
	}
	c.admitChangedRoots()
	if !c.session.comparisonOnly {
		c.requestEntryReceipt()
	}
	for i := range c.generation {
		child := c.generation[i]
		switch {
		case child.Obj == nil:
			continue
		case child.Entry == nil && (child.SourceSupport == (manifest.NamedResource{}) || !c.role(child.Obj.Named()).needed):
			continue
		case c.session.store.GetDeclaration(child.Obj.Named()) == child.Obj:
			continue
		}
		if c.children == nil {
			c.children = map[manifest.NamedResource]store.Child{}
		}
		child.Productions = c.currentProductions(child.Obj.Named())
		id := child.Obj.Named()
		c.children[id] = child
		delete(c.hydrated, id)
	}
	c.publishCapturedOrdering(c.proposal.Request.Reads)
	c.collectRoles()
	c.proposal.Objects = slices.Grow(c.proposal.Objects, len(c.children))
	c.proposal.Objects = slices.AppendSeq(c.proposal.Objects, maps.Values(c.children))
	slices.SortFunc(c.proposal.Needed, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.Selected, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.Dirty, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.Ordinary, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.Fatal, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.materializers, manifest.NamedResource.Compare)
	slices.SortFunc(c.proposal.Objects, func(a, b store.Child) int { return a.Obj.Named().Compare(b.Obj.Named()) })
	sortProducerObligations(c.proposal.producers)
	slices.Sort(c.proposal.Blocked)
	c.proposal.Blocked = slices.Compact(c.proposal.Blocked)
	for _, root := range c.proposal.Blocked {
		owner := manifest.EntryKustomizationID(manifest.BootstrapSourceID, root)
		c.acquire(Demand{Identity: owner, Source: manifest.BootstrapSourceID, Root: root})
	}
	return c.proposal, ctx.Err()
}

func (c *admissionClosure) collectRoles() {
	roles := c.reserveAdmissionRoles()
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		pending := c.entryPending[id]
		if pending && (c.proposal.entry == nil || c.proposal.entry.Producer == (manifest.NamedResource{})) {
			continue
		}
		if state.role.needed && !pending && len(c.historyOwners[id]) != 0 {
			c.requestHistory(id)
		}
		for axis, present := range state.role.axes() {
			if present {
				*roles[axis] = append(*roles[axis], id)
			}
		}
		if pending || !state.role.needed || !id.KindInfo().Runnable {
			continue
		}
		c.collectProducerObligations(id)
	}
}

func (c *admissionClosure) collectProducerObligations(id manifest.NamedResource) {
	productions := c.productions(id)
	if len(productions) == 0 {
		return
	}
	evidence := c.declarationEvidence(id, nil)
	if evidence.known() && (!id.KindInfo().SourceArtifact || !c.producerPending(id)) {
		return
	}
	for i := range productions {
		c.requestProducer(id, &productions[i])
	}
}

func (c *admissionClosure) reserveAdmissionRoles() [6]*[]manifest.NamedResource {
	roles := [6]*[]manifest.NamedResource{
		&c.proposal.Needed, &c.proposal.Selected, &c.proposal.Dirty,
		&c.proposal.Ordinary, &c.proposal.Fatal, &c.proposal.materializers,
	}
	total := 0
	for _, count := range c.counts {
		total += count
	}
	if total != 0 {
		storage := make([]manifest.NamedResource, total)
		for axis, count := range c.counts {
			*roles[axis] = storage[:0:count]
			storage = storage[count:]
		}
	}
	return roles
}

func (c *admissionClosure) captureGeneration(request *PrepareRequest) bool {
	missingIndex := len(request.Generation) != 0 && c.nextGeneration == nil
	same := request.Owner == c.owner && c.sameGeneration(request.Generation, request.AwaitEmission)
	if !same || missingIndex {
		clear(c.nextGeneration)
		if len(request.Generation) != 0 && c.nextGeneration == nil {
			c.nextGeneration = make(map[manifest.NamedResource]int, len(request.Generation))
		}
		for i := range request.Generation {
			if object := request.Generation[i].Obj; object != nil {
				c.nextGeneration[object.Named()] = i + 1
			}
		}
		replaced := len(request.Generation) != len(c.generation) ||
			slices.ContainsFunc(request.Generation, func(child store.Child) bool {
				return child.Obj != nil && c.incoming(child.Obj.Named()).Obj != child.Obj
			})
		replacesInventory := request.Owner != (manifest.NamedResource{}) && !request.Invocation &&
			(request.Owner != c.owner || replaced)
		if replacesInventory && len(c.identities) == 0 {
			clear(c.states)
			clear(c.children)
			clear(c.hydrated)
		}
	}
	return same
}

func (c *admissionClosure) sameGeneration(children []store.Child, compareContent bool) bool {
	if len(children) != len(c.generation) {
		return false
	}
	if len(children) == 0 || &children[0] == &c.generation[0] {
		return true
	}
	if !compareContent {
		return false
	}
	for i := range children {
		if !store.SameAdmissionChild(&children[i], &c.generation[i]) {
			return false
		}
	}
	return true
}

// Fixed occurrence acquisitions preserve the census before the loader freezes.
func (c *admissionClosure) matchesPreparation(
	previous *store.ReadSet,
	request *PrepareRequest,
	interpretation bool,
) bool {
	if !interpretation || c.changes != request.Changes || request.Owner != c.owner {
		return false
	}
	if !c.context.Frozen && len(request.Acquired) == 0 {
		return false
	}
	for i := range request.Acquired {
		acquired := &request.Acquired[i]
		if !acquired.fixedOccurrence() &&
			(!c.context.Frozen || !acquired.Demand.History || acquired.Demand.Root == "") {
			return false
		}
	}
	for id, hydrated := range c.hydrated {
		if !c.matchesOccurrence(id, &hydrated.key) {
			return false
		}
	}
	if !c.proposal.reads.Matches(previous) {
		return false
	}
	matched := true
	for id, index := range c.nextGeneration {
		child := &request.Generation[index-1]
		state := c.states[id]
		if !state.captured {
			continue
		}
		before := state.observedProductions
		current := c.observeProductions(id, &state, child, request)
		c.states[id] = state
		matched = slices.Equal(before, current) && matched
	}
	return matched
}
