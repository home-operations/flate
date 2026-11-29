package selection

import (
	"context"
	"iter"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type (
	admissionRole  struct{ needed, selected, dirty, ordinary, readiness, fatal bool }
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

func (r admissionRole) axes() [5]bool {
	return [5]bool{r.needed, r.selected, r.dirty, r.ordinary, r.fatal}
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
	sourceFacts        map[manifest.NamedResource]*SourceFacts
	sourceReads        *store.ReadSet
	candidates         [2][2][]*OccurrenceFacts
	candidatesKnown    [2]bool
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
	counts             [5]int
	collecting         bool
	ownerCandidates    []RootCoveringOwner
	ownersKnown        bool
	bootstrapOwners    map[manifest.NamedResource][]bootstrapOwnerInput
	capturedRoots      map[manifest.NamedResource]*capturedRootEvidence
	ownerClaims        ownerClaimCache
	children           map[manifest.NamedResource]store.Child
	hydrated           map[manifest.NamedResource]*occurrencePreparation
	queue              []manifest.NamedResource
	roots              []string
	searched           map[materializerDemand]bool
	entryPending       map[manifest.NamedResource]bool
	inputScratch       [1]manifest.NamedResource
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
	if request.Changes == nil {
		request.Changes = currentSource.Comparison
	}
	preparation := request.preparation(l)
	closure := &preparation.closure
	if closure.session != l {
		return nil, manifest.NewError(manifest.ErrInput, nil, "admission preparation belongs to a different loader")
	}
	closure.context = currentSource.Context
	if closure.context.Frozen {
		closure.catalog = l.catalogSnapshot(closure.context.Roots)
	}
	proposal := &Admission{
		Request:       request,
		preparation:   preparation,
		entry:         entry,
		producerOwner: preparation.producerOwner,
	}
	proposal.scopes.capture(currentSource.EntryScopes)
	if request.Preparation == nil {
		proposal.local = preparation
	}
	if preparation.reuse(&request, proposal, currentSource.ConfiguredInput) {
		return proposal, nil
	}
	preparation.completed = nil
	closure.captureEntryScopes(&proposal.scopes)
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

	closure.captureGeneration(&request)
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
	proposal.Revision = closure.decision.version()
	_, err := closure.evaluate(ctx, &request)
	if err = closure.finishPreparation(ctx, err); err != nil {
		proposal.Retire()
		return nil, err
	}
	//nolint:gocritic // Acquisition values MUST remain immutable while this preparation borrows them.
	for key, result := range preparation.acquired {
		if result.Reads != proposal.reads && !result.fixedOccurrence() {
			delete(preparation.acquired, key)
		}
	}
	proposal.captureSources(ctx)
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
}

// Full reuse requires a completed execution result and valid retained authority, unlike prerequisite recapture.
func (p *Preparation) reuse(request *PrepareRequest, proposal *Admission, configuredInput *store.SourceArtifact) bool {
	previous := p.completed
	c := &p.closure
	switch {
	case previous == nil, len(request.Acquired) != 0, len(request.OrderingCandidates) != 0,
		request.Changes != p.changes, configuredInput != c.configuredInput:
		return false
	case proposal.entry != p.entry, request.Missing != c.missing, len(request.HistoryOwners) != 0:
		return false
	case request.Invocation, p.invocation, len(request.History) != 0,
		request.CompleteGeneration != previous.Request.CompleteGeneration,
		request.AwaitEmission != previous.Request.AwaitEmission:
		return false
	case !c.sameGeneration(request.Generation):
		return false
	case request.Owner != c.owner, c.frozen != c.context.Frozen,
		c.sideKnown != c.context.SideKnown, c.side != c.context.Side:
		return false
	case previous.scopes.scopes != proposal.scopes.scopes, !previous.scopes.current():
		return false
	case !p.evidence.Valid(), !c.session.guardCurrent(proposal):
		return false
	}
	decision := c.session.Snapshot()
	if p.decision.PublishesOrdering(request.Reads, nil) {
		return false
	}
	if previous.Revision != decision.version() && !c.sameDecisionRoles(p.decision, decision) {
		return false
	}
	owner := manifest.NamedResource{}
	if request.Reads != nil {
		owner = request.Reads.ID()
	}
	if owner != p.evidence.ID() {
		return false
	}
	for id := range request.Reads.Required() {
		if !decision.OrdinaryDemand(id) && !decision.ReadinessDemand(id) && !slices.Contains(previous.Needed, id) {
			return false
		}
	}
	proposal.Needed, proposal.Selected, proposal.Dirty = previous.Needed, previous.Selected, previous.Dirty
	proposal.Ordinary, proposal.Blocked, proposal.Namespaces = previous.Ordinary, previous.Blocked, previous.Namespaces
	proposal.Fatal, proposal.ordering = previous.Fatal, previous.ordering
	proposal.EntryReceipt = previous.EntryReceipt
	proposal.producers, proposal.producerOwner = previous.producers, previous.producerOwner
	proposal.Revision, proposal.reads, proposal.reused = decision.version(), p.evidence, true
	if previous.entryReads != nil {
		proposal.entryReads = proposal.reads
	}
	return true
}

func (c *admissionClosure) sameDecisionRoles(previous, current *Decision) bool {
	if previous.execution != current.execution || previous.unrestricted != current.unrestricted {
		return false
	}
	for id := range c.states {
		if previous.roles(id) != current.roles(id) ||
			previous.orderingDeclarations[id] != current.orderingDeclarations[id] ||
			!slices.Equal(previous.ordering[id], current.ordering[id]) {
			return false
		}
	}
	return true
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
	c.ownerCandidates, c.ownersKnown = c.ownerCandidates[:0], false
	c.bootstrapOwners = nil
	clear(c.capturedRoots)
	clear(c.ownerClaims)
	c.productionObservation++
	c.pendingPrerequisites = c.pendingPrerequisites[:0]
	interpretation := c.frozen == c.context.Frozen && c.sideKnown == c.context.SideKnown && c.side == c.context.Side
	// Production reads in matchesPreparation MUST observe this preparation before observations can be reused.
	c.prerequisitesMatched = false
	c.prerequisitesMatched = c.prerequisitesComplete && c.matchesPreparation(previous, request, interpretation)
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
			current, document, output := c.objects.GetEmission(id)
			output.Finish()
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
	current, document, output := c.objects.GetEmission(id)
	if incoming.Doc == nil {
		incoming.Doc = document
	}
	output.Finish()
	return object, matched && manifest.Equal(current, incoming.Obj) && manifest.ValueEqual(document, incoming.Doc)
}

func (c *admissionClosure) resetDemand() {
	c.counts = [5]int{}
	c.collecting = false
	c.candidatesKnown = [2]bool{}
	c.queue, c.roots = c.queue[:0], c.roots[:0]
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

func (c *admissionClosure) seedConstruction() {
	if c.context.Frozen {
		return
	}
	for i := range c.context.Roots {
		root := &c.context.Roots[i]
		if Root(RootEvidence{Native: root}).Construction &&
			(root.Entry && !c.session.comparisonOnly || c.rootRequired(root.Path)) {
			c.roots = append(c.roots, root.Path)
		}
	}
}

func (a *Admission) captureSources(ctx context.Context) {
	c := &a.preparation.closure
	for i := range a.Objects {
		child := &a.Objects[i]
		source := child.SourceSupport
		if source == (manifest.NamedResource{}) {
			source = manifest.BootstrapSourceID
			for j := range child.Productions {
				production := &child.Productions[j]
				if production.Source != (manifest.NamedResource{}) {
					source = production.Source
					break
				}
			}
		}
		a.reads.GetArtifact(source, store.ArtifactContent)
		a.sources = append(a.sources, source)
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
	if request.Changes != nil {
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
	// Promotion requires reconciliation without proving that input content changed.
	role.dirty = role.dirty || roles&dirty != 0 && roles&promoted == 0
	role.ordinary = role.ordinary || roles&ordinary != 0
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
		root = policy.Root && c.objects.GetDeclaration(id) != nil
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
		}
		for _, owner := range c.session.orderingComparison {
			c.needOrderingOwner(manifest.NamedResource{}, owner)
		}
	}
	if request.Reads != nil {
		c.seedReadDemand(request.Reads)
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
	if err := c.walk(ctx, materializers); err != nil {
		return nil, err
	}
	c.seedConstruction()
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
	slices.SortFunc(c.proposal.Objects, func(a, b store.Child) int { return a.Obj.Named().Compare(b.Obj.Named()) })
	sortProducerObligations(c.proposal.producers)
	slices.Sort(c.proposal.Blocked)
	c.proposal.Blocked = slices.Compact(c.proposal.Blocked)
	for _, root := range c.proposal.Blocked {
		owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, root, manifest.NamedResource{}).Named()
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
	evidence := c.declarationEvidence(id)
	if evidence.known() && (!id.KindInfo().SourceArtifact || !c.producerPending(id)) {
		return
	}
	productions := c.productions(id)
	for i := range productions {
		c.requestProducer(id, &productions[i])
	}
}

func (c *admissionClosure) reserveAdmissionRoles() [5]*[]manifest.NamedResource {
	roles := [5]*[]manifest.NamedResource{
		&c.proposal.Needed, &c.proposal.Selected, &c.proposal.Dirty,
		&c.proposal.Ordinary, &c.proposal.Fatal,
	}
	total := c.counts[0] + c.counts[1] + c.counts[2] + c.counts[3] + c.counts[4]
	if total != 0 {
		storage := make([]manifest.NamedResource, total)
		for axis, count := range c.counts {
			*roles[axis] = storage[:0:count]
			storage = storage[count:]
		}
	}
	return roles
}

func (c *admissionClosure) captureGeneration(request *PrepareRequest) {
	missingIndex := len(request.Generation) != 0 && c.nextGeneration == nil
	if request.Owner != c.owner || !c.sameGeneration(request.Generation) || missingIndex {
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
}

func (c *admissionClosure) sameGeneration(children []store.Child) bool {
	return len(children) == len(c.generation) && (len(children) == 0 || &children[0] == &c.generation[0])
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
	if !c.sameGeneration(request.Generation) || !c.context.Frozen && len(request.Acquired) == 0 {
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
