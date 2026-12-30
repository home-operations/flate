package selection

import (
	"context"
	"maps"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
)

//nolint:funlen,gocognit // Claims and restoration worklists MUST grow in this frame to retain stack allocation.
func (c *admissionClosure) start(
	ctx context.Context,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	c.collecting = true
	c.queue = c.queue[:0]
	objects := c.session.store.Objects()
	c.indexStartObjects(objects)

	edges := make([]admissionStartEdge, 0, len(c.identities))
	link := func(from, to manifest.NamedResource, ordering bool) {
		state := c.states[from]
		edges = append(
			edges,
			admissionStartEdge{
				consumer:   to,
				next:       state.consumer,
				generation: c.states[to].generation,
				ordering:   ordering,
			},
		)
		state.consumer = len(edges)
		c.states[from] = state
	}

	var restorations []admissionStartRestoration

	var seeds admissionSeeds

	var claims []admissionStartClaim
	claimFile := func(id manifest.NamedResource, file string, ancestor bool) {
		state := c.states[id]
		claims = append(claims, admissionStartClaim{file: file, next: state.claim, ancestor: ancestor})
		state.claim = len(claims)
		c.states[id] = state
	}
	for source := range c.proposal.Request.Changes.Sources() {
		for file := range c.sourceFiles(source) {
			c.seedChangedReaders(file)
			index := *c.facts.SelectionIndex()
			index.Readers = nil
			ownership := index.OwnersOfFile(file)
			for _, owner := range ownership.Owners {
				claimFile(owner, file, false)
			}
			for _, ancestor := range ownership.Ancestors {
				claimFile(ancestor, file, true)
			}
		}
	}
	known := make([]bool, len(c.session.request.Roots))
	scan := func(id manifest.NamedResource) {
		obj, record, changed := c.prepareInitialIdentity(id)
		seeds.scanReferences(c, id, obj, link)
		c.linkInitialParent(id, &record, obj, link)
		productions := seeds.scanProductions(c, id, obj, link)
		c.recordDirectState(id, &record, changed, claims)
		c.noteKnownSelection(id, obj, productions, known)
	}
	for _, identity := range c.identities {
		id := identity.id
		if err := ctx.Err(); err != nil {
			return err
		}
		scan(id)
		restorations = c.recordInitialRestorations(id, restorations)
	}
	c.queue = slices.Grow(c.queue, len(c.states))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.prepareInitialChanges(seeds, edges)
		//nolint:intrange // Change propagation MUST extend the worklist during traversal.
		for cursor := 0; cursor < len(c.queue); cursor++ {
			id := c.queue[cursor]
			c.propagateInitialChange(id, edges)
		}
		{
			rescanned, err := c.rescanInitialChanges(ctx, edges, restorations, scan)
			if err != nil {
				return err
			}
			if !rescanned {
				break
			}
		}
	}
	if len(c.proposal.Request.OrderingCandidates) != 0 {
		return nil
	}
	c.admitInitialStates(claims)
	if err := c.qualifyPossibleContentReaders(ctx); err != nil {
		return err
	}
	c.qualifySelectionProducers()
	c.admitTransformedOrdering()
	if c.context.NativeEntry && c.session.request.Matches(manifest.NamedResource{}) {
		owner := c.nativeEntryCoordinate().owner
		if object := c.object(owner); object != nil && c.affected(owner, object) {
			// The entry's internal namespace cannot match the requested document namespace.
			c.add(owner, admissionRole{needed: true, ordinary: true, dirty: true})
		}
	}
	c.finishStart(known, materializers)

	return nil
}

func (c *admissionClosure) seedReadDemand(reads *store.ReadSet) {
	for id, qualification := range reads.Required() {
		if c.states == nil {
			c.states = map[manifest.NamedResource]admissionState{}
		}
		state := c.states[id]
		state.requested = reads.ID() == (manifest.NamedResource{})
		c.states[id] = state
		c.add(id, requiredReadRole(reads.RequiresOrdering(id), qualification, c.session.request.Changed))
	}
}

func requiredReadRole(ordering, qualification, changedOnly bool) admissionRole {
	return admissionRole{
		needed:    !ordering || !changedOnly,
		ordinary:  !qualification && !ordering,
		readiness: ordering,
	}
}

func (c *admissionClosure) admitChangedRoots() {
	if c.context.Frozen {
		return
	}
	var evidence *entryChange
	for i := range c.context.Roots {
		root := &c.context.Roots[i]
		switch {
		case !Root(RootEvidence{Native: root}).Construction:
			continue
		case c.rootRequired(root):
			c.proposal.Blocked = append(c.proposal.Blocked, root.Path)
			continue
		case c.session.comparisonOnly || !root.Entry:
			continue
		}
		entry := c.nativeEntryCoordinate()
		entryRoot := root.Path == entry.path && c.session.request.Matches(manifest.NamedResource{})
		if !c.rootMatches(root) && !entryRoot {
			continue
		}
		if !c.session.request.Changed || c.proposal.Request.Changes == nil {
			c.proposal.Blocked = append(c.proposal.Blocked, root.Path)
			continue
		}
		id := entry.owner
		if !entryRoot {
			id = manifest.NewEntryKustomization(manifest.BootstrapSourceID, root.Path, manifest.NamedResource{}).Named()
		} else {
			evidence = new(c.compareEntry(manifest.NamedResource{}, nil))
		}
		if c.affected(id, c.object(id)) || entryRoot && evidence.literal {
			c.proposal.Blocked = append(c.proposal.Blocked, root.Path)
		}
	}
	c.admitUnboundEntry(evidence)
}

func (c *admissionClosure) admitUnboundEntry(evidence *entryChange) {
	route := c.proposal.entry
	unbound := route != nil && !route.Bound
	if c.session.comparisonOnly || !c.session.request.Changed || !unbound {
		return
	}
	entryPath := c.nativeEntryCoordinate().path
	if slices.ContainsFunc(c.context.Roots, func(root NativeRootFacts) bool { return root.Path == entryPath }) {
		return
	}
	if evidence == nil {
		evidence = new(c.compareEntry(manifest.NamedResource{}, nil))
	}
	if evidence.indexed {
		c.proposal.Blocked = append(c.proposal.Blocked, entryPath)
	}
}

func (c *admissionClosure) finishStart(
	known []bool,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) {
	slices.Sort(c.proposal.Namespaces)
	c.proposal.Namespaces = slices.Compact(c.proposal.Namespaces)
	for i, target := range c.session.request.Roots {
		lookup := target.KindInfo().Render && (target.Name != "" || !c.session.request.Changed)
		if known[i] && (target.Name != "" || target.Namespace == "" && !lookup) {
			continue
		}
		materializers(
			materializerDemand{
				target: target, source: c.context.Root, lookup: lookup,
				required: target.Name != "",
			},
			manifest.NamedResource{},
		)
	}
	c.prepareEntryStart()

	c.demandPendingSources()

	for _, id := range slices.SortedFunc(maps.Keys(c.historyOwners), manifest.NamedResource.Compare) {
		if c.historyOwnerRequired(id) {
			c.add(id, admissionRole{needed: true, ordinary: true})
		}
	}
	c.queue = c.queue[:0]
	c.collecting = false
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		if !state.role.needed && c.namespaceProductionDemand(id) {
			c.add(id, admissionRole{needed: true, ordinary: true})
		}
		role := c.states[id].role
		switch {
		case role.needed, role.readiness:
			c.queue = append(c.queue, id)
		}
	}
}

func (c *admissionClosure) demandPendingSources() {
	if !c.proposal.Request.construction {
		return
	}
	for _, identity := range c.identities {
		id := identity.id
		state := c.states[id]
		if !state.listed || !c.session.request.MatchesScope(id) {
			continue
		}
		if kind := id.KindInfo(); state.changed && kind.Runnable && !kind.Render {
			occurrence, _ := c.occurrenceFacts(id)
			if occurrence.NeedsCandidates ||
				slices.ContainsFunc(occurrence.Targets, func(target manifest.ProducerTarget) bool {
					return target.KindInfo().SourceArtifact
				}) {
				c.prepareMaterializer(id, change.Comparison{}, true)
			}
		}
		if state.affectedKnown {
			continue
		}
		for ref := range c.references(id, c.object(id)) {
			c.initialSourceChanged(ref.NamedResource)
		}
	}
}

func (c *admissionClosure) prepareEntryStart() {
	route := c.proposal.entry
	if route == nil {
		return
	}
	evidence := c.compareEntry(manifest.NamedResource{}, nil)
	if route.Application != nil {
		c.prepareApplicationDemand(route, evidence)
	}
	if c.context.PlainEntry && c.session.request.Changed {
		c.admitChangedSyncRoots()
	}
	if route.Selected {
		return
	}
	if c.proposal.entrySupported() {
		pathNeeded := !c.session.request.Changed || evidence.literal || evidence.projected || evidence.indexed
		if route.generatedPath(c.proposal.reads) && pathNeeded {
			c.add(route.Producer, admissionRole{needed: true, ordinary: true, dirty: true, selected: evidence.indexed})
		}
	} else if route.Application != nil && c.context.PlainEntry && evidence.literal {
		c.acquireEntryPath()
	}
}

func (c *admissionClosure) historyOwnerRequired(id manifest.NamedResource) bool {
	route := c.proposal.entry
	routedOwner := route != nil && route.Bound && (route.Producer == id || route.Root == id)
	if routedOwner && c.proposal.entrySupported() {
		return false
	}
	if c.replace[id] {
		return false
	}
	if !c.declarationLocated(id) {
		return false
	}
	record := c.record(id)
	root := c.rootEvidence(id)
	if !root.Admitted && !c.objects.HasDeclaration(id) && record.Builder == "" && len(c.productions(id)) == 0 {
		return false
	}
	matches := func(source manifest.NamedResource) bool {
		input, _ := c.objects.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
		if input == nil || !input.Reads.Valid() {
			return false
		}
		matchesInput := func(input *store.SourceArtifact) bool {
			return input != nil && input.Reads.Valid() &&
				slices.ContainsFunc(c.historyOwners[id], func(evidence manifest.SourceEvidence) bool {
					return evidence.Source == input.HistoryIdentity()
				})
		}
		if matchesInput(input) {
			return true
		}
		facts := c.boundSource(source)
		return facts.Paired && slices.ContainsFunc(facts.Snapshots[:], matchesInput)
	}
	if matches(c.source(id)) {
		return true
	}
	for source := range c.sources(id) {
		if matches(source) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) indexStartObjects(objects []manifest.BaseManifest) {
	capacity := max(len(c.facts.SelectionIndex().Records), len(objects))
	if c.states == nil {
		c.states = make(map[manifest.NamedResource]admissionState, capacity)
	}
	if c.identities == nil {
		c.identities = make([]admissionIdentity, 0, capacity)
	}
	index := func(id manifest.NamedResource) {
		state := c.states[id]
		if state.listed {
			return
		}
		state.listed = true
		if state.ordinal == 0 {
			state.ordinal = len(c.identities) + 1
			c.identities = append(c.identities, admissionIdentity{id: id})
		}
		c.states[id] = state
	}
	for id := range c.facts.SelectionIndex().Records {
		index(id)
	}
	for _, records := range c.accepted {
		for id := range records {
			index(id)
		}
	}
	for _, obj := range objects {
		index(obj.Named())
	}
	delta, _, _ := c.delta(manifest.BootstrapSourceID)
	for id := range comparisonInputs(delta, c.comparisonSlot(manifest.NamedResource{})) {
		if c.changedInput(id, id) {
			index(id)
		}
	}
	c.retireIdentities()
}

func (c *admissionClosure) retireIdentities() {
	previous := len(c.identities)
	c.identities = slices.DeleteFunc(c.identities, func(identity admissionIdentity) bool {
		if c.states[identity.id].listed {
			return false
		}
		state := c.states[identity.id]
		// First-attempt presence MUST survive inventory pruning within one admission call.
		if state.incoming != 0 || state.publication != 0 && state.publication == c.publication {
			c.states[identity.id] = admissionState{
				incoming: state.incoming, publication: state.publication,
				productionObservation: state.productionObservation, observedProductions: state.observedProductions,
			}
		} else {
			delete(c.states, identity.id)
		}
		return true
	})
	if len(c.identities) != previous {
		for i := range c.identities {
			identity := &c.identities[i]
			identity.stableOwner, identity.stableObject = 0, nil
			state := c.states[identity.id]
			state.ordinal = i + 1
			c.states[identity.id] = state
		}
	}
}

type admissionStartEdge struct {
	consumer         manifest.NamedResource
	next, generation int
	ordering         bool
}

type admissionStartRestoration struct {
	child manifest.NamedResource
	next  int
}

type admissionStartSeed struct {
	target, origin   manifest.NamedResource
	generation       int
	requiresConsumer bool
}

type admissionStartClaim struct {
	file     string
	next     int
	ancestor bool
}

type admissionSeeds []admissionStartSeed

func (s *admissionSeeds) scanReferences(
	c *admissionClosure,
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	link func(from, to manifest.NamedResource, ordering bool),
) {
	for ref := range c.references(id, obj) {
		if !c.reverse(id, obj, &ref) {
			continue
		}
		inputs, known, err := c.matchingInputs(new(ref), true)
		if err != nil || !known {
			continue
		}
		for _, input := range inputs {
			if !ref.Ordering && c.changedInput(id, input) ||
				ref.Ordering && c.declarationChanged(input, c.object(input), true).Changed {
				*s = append(
					*s,
					admissionStartSeed{target: input, origin: id, generation: c.states[id].generation},
				)
			}
			link(input, id, ref.Ordering)
		}
	}
}

func (s *admissionSeeds) scanProductions(
	c *admissionClosure,
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	link func(from, to manifest.NamedResource, ordering bool),
) []manifest.Production {
	productions := c.productions(id)
	if c.unavailableGeneratedData(id) {
		return productions
	}
	{
		pValues := productions
		for pIndex := range pValues {
			p := pValues[pIndex]
			owner := p.Materializer(id)
			if owner == (manifest.NamedResource{}) && p.Owner != (manifest.NamedResource{}) {
				continue
			}
			if p.Declaration != (manifest.NamedResource{}) {
				if p.Authored == id && p.Declaration != id {
					continue
				}
				owner = p.Declaration
				if c.changedProduction(p) {
					*s = append(
						*s,
						admissionStartSeed{
							target:           owner,
							origin:           id,
							generation:       c.states[id].generation,
							requiresConsumer: true,
						},
					)
				}
			}
			if owner != id && owner != (manifest.NamedResource{}) && !owner.ReportHidden() &&
				!c.unchangedDeclaration(id, owner, obj) {
				link(owner, id, false)
			}
		}
	}
	return productions
}

func (c *admissionClosure) recordDirectState(
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	changed bool,
	claims []admissionStartClaim,
) {
	state := c.states[id]
	if state.directKnown {
		state.requested = state.requested || c.session.RequestsNamedRoot(id)
		c.states[id] = state
		return
	}
	c.derive()
	state.direct, state.directKnown = changed, state.initialKnown
	state.requested = state.requested || c.session.RequestsNamedRoot(id)
	root := record.Origin.Policy(id, nil).Root
	if incoming := c.incoming(id); incoming.Obj != nil {
		root = incoming.Policy(id).Root
	}
	state.eligible = root && c.session.request.Matches(id) &&
		(c.scopes.scopes == nil || c.lookupEligible(id))
	if state.eligible && c.decision.unrestricted {
		state.eligible = c.rootEvidence(id).Admitted || c.objects.HasDeclaration(id)
	}
	state.declarationChanged = state.eligible && !changed &&
		(c.fileChanged(c.boundSource(c.source(id)), record.File).changed || c.inputsChanged(c.source(id), record.Inputs))
	for next := state.claim; next != 0; next = claims[next-1].next {
		claim := claims[next-1]
		if claim.ancestor {
			continue
		}
		for source := range c.sources(id) {
			state.direct = state.direct ||
				c.changedClaim(new(manifest.FileReader{Reader: id, Source: source}), claim.file, false)
		}
	}
	c.states[id] = state
}

func (c *admissionClosure) noteKnownSelection(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	productions []manifest.Production,
	known []bool,
) {
	if c.scopes.scopes != nil && !c.lookupEligible(id) {
		return
	}
	for i, target := range c.session.request.Roots {
		if !known[i] && id.Group == target.Group && id.Kind == target.Kind &&
			(target.Name == "" || id.Name == target.Name) &&
			(target.Namespace == "" || id.Namespace == target.Namespace) &&
			(c.isFileIndexed(id) || obj != nil || len(productions) != 0) {
			known[i] = true
		}
	}
}

func (c *admissionClosure) activateInitialSeeds(seeds admissionSeeds, edges []admissionStartEdge) {
	{
		seedValues := seeds
		for seedIndex := range seedValues {
			seed := seedValues[seedIndex]
			state := c.states[seed.origin]
			if seed.generation != state.generation {
				continue
			}
			if !seed.requiresConsumer {
				c.markChanged(seed.target)
				continue
			}
			for next := state.consumer; next != 0; next = edges[next-1].next {
				edge := edges[next-1]
				if edge.generation == c.states[edge.consumer].generation {
					c.markChanged(seed.target)
					break
				}
			}
		}
	}
}

func (c *admissionClosure) propagateInitialChange(id manifest.NamedResource, edges []admissionStartEdge) {
	for next := c.states[id].consumer; next != 0; next = edges[next-1].next {
		edge := edges[next-1]
		consumer := edge.consumer
		state := c.states[consumer]
		if edge.generation != state.generation {
			continue
		}
		if edge.ordering {
			c.reachReadinessReader(consumer)
			continue
		}
		if state.changed || !c.states[id].changed || !c.initialSourceChanged(consumer) {
			continue
		}
		if c.readerUsesChangedInput(consumer, id) {
			c.markChanged(consumer)
			c.queue = append(c.queue, consumer)
		}
	}
}

func (c *admissionClosure) readerUsesChangedInput(consumer, input manifest.NamedResource) bool {
	object := c.object(consumer)
	matched := false
	for ref := range c.references(consumer, object) {
		if ref.NamedResource != input || ref.Ordering {
			continue
		}
		if c.reverseChanged(consumer, object, new(ref)) {
			return true
		}
		matched = true
	}
	return !matched
}

func (c *admissionClosure) admitAncestorClaims(
	id manifest.NamedResource,
	state *admissionState,
	claims []admissionStartClaim,
) {
	for next := state.claim; next != 0; next = claims[next-1].next {
		claim := claims[next-1]
		if !claim.ancestor {
			continue
		}
		for source := range c.sources(id) {
			if c.changedClaim(new(manifest.FileReader{Reader: id, Source: source}), claim.file, false) {
				c.add(id, admissionRole{needed: true, ordinary: true})
			}
		}
	}
}

func (c *admissionClosure) selectInitialState(id manifest.NamedResource, state *admissionState) {
	if !state.listed {
		return
	}
	child := false
	if state.changed && !state.eligible && c.session.request.Changed && c.session.request.RestrictedPackageLookup() {
		parent := c.record(id).Parent
		child = c.states[parent].eligible && c.session.RequestsNamedRoot(parent) && c.selectsChild(parent, id)
	}
	if state.changed && (child || c.matchesChangedScope(id)) {
		c.add(id, admissionRole{needed: true, selected: (state.eligible || child) && !id.ReportHidden(), dirty: true})
		return
	}
	if !state.eligible {
		return
	}
	if state.readinessAffected && c.session.request.Changed && !state.changed {
		c.add(id, admissionRole{readiness: true, fatal: !id.ReportHidden()})
	}
	if state.changed || !c.session.request.Changed || c.proposal.Request.Changes == nil {
		c.add(id, admissionRole{needed: true, selected: !id.ReportHidden(), dirty: true})
	} else if state.declarationChanged {
		c.add(id, admissionRole{needed: true, selected: true})
	}
}

func (c *admissionClosure) recordInitialEntry(id manifest.NamedResource, entry *manifest.NamedResource) {
	if id.ReportHidden() && documentScoped(c.object(id), nil, nil) {
		*entry = id
	}
}

func (c *admissionClosure) rescanInitialChanges(
	ctx context.Context,
	edges []admissionStartEdge,
	restorations []admissionStartRestoration,
	scan func(manifest.NamedResource),
) (bool, error) {
	c.queue = c.queue[:0]
	rescan := func(id manifest.NamedResource) {
		state := c.states[id]
		if state.rescan {
			return
		}
		state.rescan = true
		state.initialKnown, state.directKnown, state.affectedKnown = false, false, false
		c.states[id] = state
		c.queue = append(c.queue, id)
	}
	for owner, replacing := range c.replace {
		if !replacing || !c.states[owner].changed {
			continue
		}
		c.replace[owner] = false
		rescan(owner)
		for next := c.states[owner].restoration; next != 0; next = restorations[next-1].next {
			rescan(restorations[next-1].child)
		}
	}
	if len(c.queue) == 0 {
		return false, nil
	}

	for i := range c.identities {
		identity := &c.identities[i]
		identity.stableOwner, identity.stableObject = 0, nil
	}
	clear(c.historyProductions)
	for _, captured := range c.capturedRoots {
		captured.supported = false
	}
	//nolint:intrange // rescan MUST extend the worklist during traversal.
	for cursor := 0; cursor < len(c.queue); cursor++ {
		for next := c.states[c.queue[cursor]].consumer; next != 0; next = edges[next-1].next {
			edge := edges[next-1]
			if edge.generation == c.states[edge.consumer].generation {
				rescan(edge.consumer)
			}
		}
	}
	for _, id := range c.queue {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		scan(id)
		state := c.states[id]
		state.rescan = false
		c.states[id] = state
	}
	return true, nil
}

func (c *admissionClosure) prepareInitialChanges(seeds admissionSeeds, edges []admissionStartEdge) {
	c.queue = c.queue[:0]
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		state.changed, state.readinessAffected = state.seed || state.direct, false
		c.states[id] = state
	}
	c.activateInitialSeeds(seeds, edges)
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		if state.changed {
			c.queue = append(c.queue, id)
		}
	}
}

func (c *admissionClosure) admitInitialStates(claims []admissionStartClaim) {
	var entry manifest.NamedResource
	//nolint:gocritic // Map values MUST remain independent snapshots until publication.
	for id, state := range c.states {
		c.recordInitialEntry(id, &entry)
		if state.changed && !id.ReportHidden() && id.Namespace != "" {
			c.proposal.Namespaces = append(c.proposal.Namespaces, id.Namespace)
		}
		c.admitAncestorClaims(id, &state, claims)
		c.selectInitialState(id, &state)
	}
	if entry != (manifest.NamedResource{}) {
		status, _ := c.objects.GetStatus(entry)
		if status.Outcome() == store.OutcomeFailed {
			c.add(entry, admissionRole{needed: true, ordinary: true})
		}
	}
}

func (c *admissionClosure) linkInitialParent(
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	obj manifest.BaseManifest,
	link func(from, to manifest.NamedResource, ordering bool),
) {
	if parent := record.Parent; parent != (manifest.NamedResource{}) && parent != id && !parent.ReportHidden() &&
		!c.unchangedDeclaration(id, parent, obj) {
		link(parent, id, false)
	}
}

func (c *admissionClosure) prepareInitialIdentity(
	id manifest.NamedResource,
) (manifest.BaseManifest, manifest.DiscoveryRecord, bool) {
	state := c.states[id]
	state.generation++
	c.states[id] = state
	obj := c.object(id)
	record := c.record(id)
	// A visible provisional input cannot displace the prepared package's declaration for comparison.
	if c.session.request.Changed && record.Builder != "" && record.Declaration != nil && obj != record.Declaration &&
		c.incoming(id).Obj == nil && c.children[id].Obj == nil && !c.objects.HasDeclaration(id) &&
		c.preparedObject(id).Obj == record.Declaration {
		obj = record.Declaration
	}
	if state.initialKnown {
		return obj, record, state.direct
	}
	c.derive()
	changed := c.affected(id, obj) || c.changedInput(id, id)
	state = c.states[id]
	state.initialKnown = c.proposal.Request.Changes == nil || state.affectedKnown
	if state.initialKnown {
		c.queuePrerequisites(id, &state)
	}
	c.states[id] = state
	return obj, record, changed
}

func (c *admissionClosure) recordInitialRestorations(
	id manifest.NamedResource,
	restorations []admissionStartRestoration,
) []admissionStartRestoration {
	{
		productionValues2 := c.states[id].productions
		for productionIndex2 := range productionValues2 {
			production := productionValues2[productionIndex2]
			if !c.replace[production.Owner] {
				continue
			}
			state := c.states[production.Owner]
			restorations = append(restorations, admissionStartRestoration{child: id, next: state.restoration})
			state.restoration = len(restorations)
			c.states[production.Owner] = state
		}
	}
	return restorations
}

func (c *admissionClosure) admitTransformedOrdering() {
	if !c.session.request.Changed || !c.context.Frozen || !c.context.SideKnown ||
		len(c.context.TransformingProducers) == 0 {
		return
	}
	for source := range c.proposal.Request.Changes.Sources() {
		facts := c.boundSource(source)
		for target := range c.proposal.Request.Changes.DeclarationRemovals(c.context.Side, source, facts.Input, facts.Paired) {
			kind := manifest.NamedResource{Group: target.Group, Kind: target.Kind}
			if !kind.KindInfo().Render || !c.session.request.MatchesScope(kind) ||
				c.objects.HasDeclaration(target) {
				continue
			}
			for _, owner := range c.context.TransformingProducers {
				c.needOrderingOwner(manifest.NamedResource{}, owner)
			}
			return
		}
	}
}
