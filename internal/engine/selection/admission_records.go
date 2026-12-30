package selection

import (
	"cmp"
	"iter"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
)

func (c *admissionClosure) object(id manifest.NamedResource) manifest.BaseManifest {
	if c.incoming(id).Obj != nil {
		return c.incoming(id).Obj
	}
	if child := c.children[id]; child.Obj != nil {
		return child.Obj
	}
	if object := c.objects.GetObject(id); object != nil {
		return object
	}
	record, _ := c.facts.SelectionIndex().Lookup(id)
	return record.Declaration
}

func (c *admissionClosure) references(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
) iter.Seq[manifest.Reference] {
	return func(yield func(manifest.Reference) bool) {
		c.yieldReferences(id, obj, yield)
	}
}

func (c *admissionClosure) yieldReferences(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	yield func(manifest.Reference) bool,
) {
	var occurrence OccurrenceFacts
	evidence := c.referenceEvidence(id, obj, &occurrence)
	active := evidence.Walk(
		&occurrence,
		manifest.ReferenceRelations,
		func() (manifest.BaseManifest, []manifest.NamedResource) {
			return nil, c.record(id).Refs
		},
		yield,
	)
	if active && obj != nil && evidence.Incoming == nil {
		c.yieldHistoricalReferences(id, yield)
	}
}

func (c *admissionClosure) referenceEvidence(
	id manifest.NamedResource,
	object manifest.BaseManifest,
	occurrence *OccurrenceFacts,
) ReferenceEvidence {
	evidence := ReferenceEvidence{Declaration: object, Incoming: c.incoming(id).Obj, Project: c.facts}
	if evidence.Incoming != nil {
		return evidence
	}
	record, _ := c.facts.SelectionIndex().Lookup(id)
	if record.Builder == "" || record.Declaration != nil {
		if value, known := c.catalogOccurrence(id); known {
			*occurrence = value
		}
	}
	child := c.children[id]
	evidence.Indexed, evidence.Projected = record.Declaration, record.Builder != ""
	evidence.Candidate = c.facts.AdmissionCandidate(id).Obj
	evidence.Supported = object == child.Obj && child.SourceSupport != (manifest.NamedResource{})
	return evidence
}

func (c *admissionClosure) declarationSource(id manifest.NamedResource) string {
	if occurrence, ok := c.catalogOccurrence(id); ok {
		return occurrence.Declaration.Source
	}
	if _, input, _ := c.delta(c.source(id)); input != nil {
		return input.OriginPath(input.LocalPath)
	}
	return ""
}

func (c *admissionClosure) source(id manifest.NamedResource) manifest.NamedResource {
	return c.sourceForOccurrence(id, nil)
}

func (c *admissionClosure) sourceForOccurrence(
	id manifest.NamedResource, occurrence *OccurrenceFacts,
) manifest.NamedResource {
	record, _ := c.facts.SelectionIndex().Lookup(id)
	// A pending emission has no file coordinates. Its indexed parent still identifies the source.
	owner := record.BuilderOwner
	if c.incoming(id).Obj != nil {
		owner = c.owner
	}
	prepared := record.Builder != "" && owner == record.BuilderOwner
	var indexed []manifest.Production
	if prepared || owner != (manifest.NamedResource{}) && owner == record.Parent {
		indexed = record.Productions
	}
	for i := range indexed {
		production := &indexed[i]
		if production.Owner == owner && production.Source != (manifest.NamedResource{}) {
			return production.Source
		}
	}
	known := occurrence != nil
	if !known {
		var current OccurrenceFacts
		current, known = c.catalogOccurrence(id)
		occurrence = &current
	}
	{
		pValues := c.productions(id)
		for pIndex := range pValues {
			p := pValues[pIndex]
			if p.Source == (manifest.NamedResource{}) {
				continue
			}
			if !known {
				return p.Source
			}
			evidence := c.boundSource(p.Source)
			origin := occurrence.Declaration.Source
			matches := evidence.Input != nil && (evidence.Input.LocalPath == origin || evidence.Origin == origin)
			if matches {
				return p.Source
			}
		}
	}
	return manifest.BootstrapSourceID
}

func (c *admissionClosure) productions(id manifest.NamedResource) []manifest.Production {
	state := c.states[id]
	productions := state.productions
	if !state.productionsKnown {
		c.derive()
		productions = c.currentSourceProductions(id, &state)
		state.productions, state.productionsKnown = productions, true
		c.queuePrerequisites(id, &state)
		c.states[id] = state
	}
	if len(c.accepted) == 0 {
		return productions
	}
	if cached, known := c.historyProductions[id]; known {
		return cached
	}
	productions, changed := c.mergeHistoricalProductions(id, productions)
	if changed {
		if c.historyProductions == nil {
			c.historyProductions = map[manifest.NamedResource][]manifest.Production{}
		}
		c.historyProductions[id] = productions
	}
	return productions
}

func (c *admissionClosure) producerInventoryAllows(id, owner manifest.NamedResource) bool {
	output, _ := c.objects.GetArtifact(owner, store.ArtifactContent).(*store.Emission)
	return !output.Omits(id)
}

func (c *admissionClosure) coversDeclaration(
	owner *RootCoveringOwner,
	id manifest.NamedResource,
	scope ownerClaimScope,
) bool {
	if owner.Object == nil || !manifest.KindOf(owner.Object).Parent ||
		!owner.Object.EmissionPolicy().MatchesNamespace(id) {
		return false
	}
	if scope == indexedClaimScope {
		record, _ := c.indexedRecord(id)
		matches := slices.ContainsFunc(record.Productions, func(production manifest.Production) bool {
			return production.Materializer(id) == owner.Identity
		})
		return matches && c.producerInventoryAllows(id, owner.Identity)
	}
	return owner.Input != nil && c.completeCoversDeclaration(id, owner, scope)
}

func (c *admissionClosure) unchangedDeclaration(id, owner manifest.NamedResource, object manifest.BaseManifest) bool {
	ownerOrdinal := c.states[owner].ordinal
	ordinal := c.states[id].ordinal
	if c.collecting && ownerOrdinal != 0 && ordinal != 0 {
		identity := c.identities[ordinal-1]
		if identity.stableOwner == ownerOrdinal && identity.stableObject == object {
			return true
		}
	}
	if !c.declarationUnchanged(id, owner, object) {
		return false
	}
	if c.collecting && ownerOrdinal != 0 && ordinal != 0 {
		identity := &c.identities[ordinal-1]
		identity.stableOwner, identity.stableObject = ownerOrdinal, object
	}
	return true
}

func (c *admissionClosure) declarationUnchanged(id, owner manifest.NamedResource, object manifest.BaseManifest) bool {
	declared := c.declarationChanged(id, object, false)
	record := c.record(id)
	produced := owner != (manifest.NamedResource{}) || record.Builder != ""
	authoritative := declared.Known || record.Authored == id || record.Builder != "" && record.BuilderOwner == owner
	if comparison := c.outputChanged(
		id,
		new(manifest.Reference{NamedResource: id}),
		object,
	); produced && comparison.Known && authoritative {
		return !comparison.Changed
	}
	if declared.Known && declared.Changed {
		return false
	}
	if stability := c.generatedDeclarationStability(id, owner, object); stability.known {
		return stability.stable
	}
	if declared.Known &&
		!c.inputsChanged(manifest.BootstrapSourceID, record.Inputs) {
		return true
	}
	if stability := c.compareDeclarationFile(id, owner, &record, false); stability.known {
		return stability.stable
	}
	if c.context.SideKnown && record.Authored != id {
		return false
	}
	if c.context.SideKnown && record.Builder != "" {
		stable := true
		c.checkDeclarationReferences(owner, &stable)
		if !stable {
			return false
		}
	}
	return (record.BuilderOwner == (manifest.NamedResource{}) || owner == record.BuilderOwner) &&
		record.File != record.Builder &&
		record.Declaration != nil &&
		manifest.Equal(record.Declaration, object)
}

func (c *admissionClosure) generatedDeclarationStability(
	id, owner manifest.NamedResource, object manifest.BaseManifest,
) declarationStability {
	if c.compareEntry(owner, nil).child {
		return declarationStability{known: true}
	}
	route := c.proposal.entry
	if route == nil || (!route.ProjectedPatches && !c.session.entryComparisonPending) || !c.session.request.Changed {
		return declarationStability{}
	}
	if !c.session.request.Matches(manifest.NamedResource{}) {
		return declarationStability{}
	}
	if c.session.entryComparisonPending && route.ownsApplication(owner, c.object(owner)) {
		return declarationStability{known: true, stable: true}
	}
	if object == nil || !c.role(owner).dirty || c.ownerDeclarationStable(id, owner) {
		return declarationStability{}
	}
	if c.session.entryComparisonPending {
		return declarationStability{known: true, stable: true}
	}
	// An effective declaration can change while its authored file remains stable.
	occurrence, _ := c.catalogOccurrence(id)
	equal, err := manifest.OutputEqual(cmp.Or(occurrence.Object, occurrence.Catalog), object, [2]map[string]any{})
	return declarationStability{known: true, stable: err == nil && equal}
}

func (c *admissionClosure) ownerDeclarationStable(id, owner manifest.NamedResource) bool {
	state := c.states[id]
	if state.comparingDeclaration {
		return false
	}
	state.comparingDeclaration = true
	c.states[id] = state
	generated := c.proposal.reads.GeneratedDocument(owner)
	stable := !slices.ContainsFunc(c.productions(owner), func(proof manifest.Production) bool {
		if generated {
			return proof.Declaration != owner && c.role(proof.Declaration).dirty
		}
		parent := proof.Materializer(owner)
		return parent != id && parent != owner && c.role(parent).dirty &&
			!c.unchangedDeclaration(owner, parent, c.object(owner))
	})
	state = c.states[id]
	state.comparingDeclaration = false
	c.states[id] = state
	return stable
}

func (c *admissionClosure) completeCoversDeclaration(
	id manifest.NamedResource,
	owner *RootCoveringOwner,
	scope ownerClaimScope,
) bool {
	if owner.Path == "" {
		return false
	}
	record, _ := c.indexedRecord(id)
	facts := RootEvidence{Identity: id, Record: RootRecordFrom(&record)}
	file := record.Path
	if file == "" {
		delta, _, _ := c.delta(owner.Source)
		for dependency, changed := range comparisonInputs(delta, c.comparisonSlot(id)) {
			if dependency.Group != id.Group || dependency.Kind != id.Kind || dependency.Name != id.Name ||
				dependency.Namespace != "" && id.Namespace != "" && dependency.Namespace != id.Namespace {
				continue
			}
			for _, declaration := range changed.Declarations {
				facts.Record.Path = owner.Input.OriginPath(
					filepath.Join(owner.Input.LocalPath, filepath.FromSlash(declaration)),
				)
				facts.DeclarationSource = owner.Root
				if c.declarationClaimed(&facts, owner, scope) {
					return true
				}
			}
		}
		return false
	}
	facts.DeclarationSource = c.declarationSource(id)
	return c.declarationClaimed(&facts, owner, scope)
}

func (c *admissionClosure) declarationClaimed(
	facts *RootEvidence,
	owner *RootCoveringOwner,
	scope ownerClaimScope,
) bool {
	root := c.context.Root
	if scope == fullClaimScope {
		root = c.bootstrapClaimRoot()
	}
	if owner.hasClaimsFor(root) {
		return rootClaimed(facts, owner, owner.claims)
	}
	coordinate, known := rootClaimCoordinate(facts, owner, root)
	return known && claimContains(c.rootOwnerClaims(owner, root, scope), coordinate, facts.Identity, owner)
}

func (c *admissionClosure) currentProductions(id manifest.NamedResource) []manifest.Production {
	state := c.states[id]
	if state.productionObservation != c.productionObservation+1 {
		child := c.incoming(id)
		c.observeProductions(id, &state, &child, &c.proposal.Request)
		if c.states == nil {
			c.states = make(map[manifest.NamedResource]admissionState)
		}
		c.states[id] = state
	}
	return state.observedProductions
}

func (c *admissionClosure) currentSourceProductions(
	id manifest.NamedResource,
	state *admissionState,
) []manifest.Production {
	productions := c.currentProductions(id)
	state.productionObservation = c.productionObservation + 1
	state.observedProductions = productions
	c.extendProductions(id, state, &productions)
	return productions
}

func (c *admissionClosure) observeProductions(
	id manifest.NamedResource,
	state *admissionState,
	child *store.Child,
	request *PrepareRequest,
) []manifest.Production {
	if state.productionObservation != c.productionObservation+1 {
		recaptured := c.prerequisitesMatched && state.captured &&
			state.productionObservation == c.productionObservation
		if recaptured {
			// A matching read set already recaptured stored productions. Incoming
			// productions have a current observation from matchesPreparation.
			state.productionObservation = c.productionObservation + 1
			return state.observedProductions
		}
		index := c.facts.SelectionIndex()
		storedIndex := index
		promotes := child.Obj != nil && len(child.Productions) == 0 && request.Owner == (manifest.NamedResource{})
		if promotes && request.Reads == nil {
			storedIndex = nil
		}
		var productions []manifest.Production
		if child.Obj == nil || !request.AwaitEmission || request.Owner == (manifest.NamedResource{}) {
			productions = c.objects.Productions(id, storedIndex)
		}
		if child.Obj != nil {
			incoming := *child
			switch {
			case promotes && request.Reads != nil:
				incoming.Productions = request.Reads.Promotions(id, nil)
			case promotes:
				incoming.Productions = productions
			case request.Owner != (manifest.NamedResource{}) && request.Owner != id:
				incoming.Productions = append(
					slices.Clone(child.Productions),
					manifest.Production{Owner: request.Owner},
				)
			}
			productions = c.objects.IncomingProductions(incoming, index)
		}
		state.observedProductions = productions
		state.productionObservation = c.productionObservation + 1
	}
	return state.observedProductions
}

func (c *admissionClosure) extendProductions(
	id manifest.NamedResource,
	state *admissionState,
	productions *[]manifest.Production,
) {
	if slices.ContainsFunc(
		(*productions),
		func(p manifest.Production) bool { return p.Owner != (manifest.NamedResource{}) && p.Owner != id },
	) {
		return
	}
	record, indexed := c.indexedRecord(id)
	extended := false
	if !indexed && record.Authored != (manifest.NamedResource{}) {
		c.extendProductionInput(
			id, record.Productions,
			&productionExtension{record: &record, productions: productions, state: state, extended: &extended},
		)
	}
	for source := range c.proposal.Request.Changes.Sources() {
		evidence := c.boundSource(source)
		delta := evidence.Changes
		for dependency, input := range comparisonInputs(delta, c.comparisonSlot(id)) {
			if dependency.Group != id.Group || dependency.Kind != id.Kind || dependency.Name != id.Name ||
				dependency.Namespace != "" && id.Namespace != "" && dependency.Namespace != id.Namespace {
				continue
			}
			if len(input.Productions) == 0 {
				continue
			}
			if evidence.Delta != delta {
				continue
			}
			c.extendProductionInput(
				id, input.Productions,
				&productionExtension{record: &record, productions: productions, state: state, extended: &extended},
			)
		}
	}
}

type productionExtension struct {
	record      *manifest.DiscoveryRecord
	productions *[]manifest.Production
	state       *admissionState
	extended    *bool
}

func (c *admissionClosure) extendProductionInput(
	target manifest.NamedResource,
	input []manifest.Production,
	scope *productionExtension,
) {
	{
		productionValues := input
		for productionIndex := range productionValues {
			production := productionValues[productionIndex]
			owner := production.Owner
			if scope.record.File != "" && scope.record.File != production.File ||
				!c.declarationLocated(owner) || !c.readerEmissionAllowed(target, owner) {
				continue
			}
			if !c.materializerOutputMatches(owner, target).include {
				continue
			}
			c.qualifyProductionSource(&production)
			if !slices.Contains((*scope.productions), production) {
				if !(*scope.extended) {
					next := make(
						[]manifest.Production,
						len((*scope.productions)),
						len((*scope.productions))+len(input),
					)
					copy(next, (*scope.productions))
					(*scope.productions), (*scope.extended) = next, true
				}
				(*scope.productions) = append((*scope.productions), production)
				scope.state.staticOwner = true
			}
		}
	}
}

func (c *admissionClosure) mergeHistoricalProductions(
	id manifest.NamedResource,
	productions []manifest.Production,
) ([]manifest.Production, bool) {
	owned := slices.ContainsFunc(productions, func(p manifest.Production) bool { return c.replace[p.Owner] })
	if owned {
		productions = slices.DeleteFunc(
			slices.Clone(productions),
			func(p manifest.Production) bool { return c.replace[p.Owner] },
		)
	}
	for owner, records := range c.accepted {
		if incoming := c.incoming(id); incoming.Obj != nil && !c.acceptedDeclaration(id, owner, incoming.Obj) {
			continue
		}
		if record, ok := records[id]; ok && len(record.Productions) != 0 {
			if !owned {
				productions = slices.Clone(productions)
				owned = true
			}
			productions = append(productions, record.Productions...)
		}
	}
	return productions, owned
}

func (c *admissionClosure) declarationOwner(
	id, owner manifest.NamedResource,
	parent manifest.NamedResource,
	occurrence *OccurrenceFacts,
) (manifest.NamedResource, bool) {
	located := occurrence.CatalogKnown
	declaration := id
	owned := owner == manifest.Resolve(parent, "", id.Namespace)
	if !located {
		declaration = manifest.NamedResource{}
	}
	{
		pValues := c.productions(id)
		for pIndex := range pValues {
			p := pValues[pIndex]
			if p.Owner != owner {
				continue
			}
			owned = true
			if located {
				continue
			}
			origin := p.Declaration
			if origin == (manifest.NamedResource{}) || origin == id {
				origin = p.Authored
			}
			if origin == (manifest.NamedResource{}) || origin == id ||
				declaration != (manifest.NamedResource{}) && declaration != origin {
				declaration = manifest.NamedResource{}
				break
			}
			declaration = origin
		}
	}
	if !owned {
		return declaration, false
	}
	if declaration != id {
		*occurrence, located = c.catalogOccurrence(declaration)
	}
	return declaration, located
}

func (c *admissionClosure) checkDeclarationReferences(owner manifest.NamedResource, stable *bool) {
	if *stable {
		object := c.object(owner)
		for ref := range c.references(owner, object) {
			if ref.Ordering || !c.reverse(owner, object, &ref) {
				continue
			}
			if c.changedInput(owner, ref.NamedResource) ||
				c.affected(ref.NamedResource, c.object(ref.NamedResource)) ||
				!ref.Artifact && c.role(ref.NamedResource).dirty {
				(*stable) = false
				break
			}
		}
	}
}

func (c *admissionClosure) checkDeclarationFiles(
	source manifest.NamedResource,
	stable *bool,
	declared, record *manifest.DiscoveryRecord,
) {
	if *stable && (len(declared.Inputs) != 0 || len(record.Inputs) != 0) {
		for file := range c.sourceFiles(source) {
			if slices.Contains(declared.Inputs, file) || slices.Contains(record.Inputs, file) {
				(*stable) = false
				break
			}
		}
	}
}

type declarationStability struct{ stable, known bool }

func (c *admissionClosure) compareDeclarationFile(
	id, owner manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	materializer bool,
) declarationStability {
	declaration := id
	occurrence, known := c.catalogOccurrence(id)
	if materializer && occurrence.Declaration.File == "" {
		return declarationStability{}
	}
	rawDeclaration := occurrence.Located && !occurrence.RequiresBuild &&
		record.Authored == id && record.Builder == ""
	direct := materializer && rawDeclaration
	if materializer && !direct {
		owner = c.declarationProductionOwner(id, record.Parent)
	}
	if !direct {
		occurrence.CatalogKnown = known
		declaration, known = c.declarationOwner(id, owner, record.Parent, &occurrence)
	}
	if !known {
		return declarationStability{}
	}

	var indexed string
	if materializer {
		indexed = record.File
	}
	source := c.sourceForOccurrence(declaration, &occurrence)
	evidence := c.boundSource(source)
	input := evidence.Input
	if !evidence.comparisonAvailable(indexed != "") {
		return declarationStability{}
	}
	origin := occurrence.Declaration.Source == evidence.Origin
	local := direct && occurrence.Declaration.Source == input.LocalPath
	if !origin && !local {
		return declarationStability{}
	}
	coordinate := indexed
	if !direct {
		coordinate = c.fileCoordinate(occurrence.Declaration)
	}
	comparison := c.fileChanged(evidence, cmp.Or(indexed, coordinate))
	if !comparison.supportsDeclaration(indexed, occurrence.Declaration.File) {
		return declarationStability{}
	}
	if direct {
		stable := store.RawDeclarationAuthority(c.facts.SelectionIndex(), id, false)
		return declarationStability{stable: stable, known: stable}
	}

	return c.producedDeclarationStability(id, owner, record, &declarationFile{
		coordinate: coordinate, source: source, declaration: declaration, input: input,
		requiresClaim: occurrence.RequiresBuild && declaration == id,
	})
}

// Declaration authority MUST precede the choice of a preparation owner.
type declarationEvidence struct {
	child               store.Child
	owner               manifest.NamedResource
	authored, built     bool
	accepted            bool
	awaitingPublication bool
	qualification       bool
	selectorPending     bool
	independent         bool
}

func (e *declarationEvidence) known() bool { return e.child.Obj != nil || e.authored }

func (e *declarationEvidence) allowsOwner(owner manifest.NamedResource) bool {
	materialized := e.accepted && !e.awaitingPublication
	authored := e.authored && !e.awaitingPublication
	hidden := (authored || materialized) && owner.ReportHidden()
	published := materialized && owner == e.owner
	qualifiedBuild := e.built && e.qualification && owner == e.owner
	return !hidden && !published && !qualifiedBuild
}

// A changed input can arrive before the entry producer publishes the effective reader.
func (c *admissionClosure) promoteReader(id manifest.NamedResource, role admissionRole) {
	route := c.proposal.entry
	if c.context.Frozen && route != nil && route.Producer == (manifest.NamedResource{}) {
		evidence := c.declarationEvidence(id, nil)
		if !evidence.accepted && !evidence.authored && !Root(*c.capturedRoot(id)).InitialIndependent {
			// An indexed reference cannot authorize the reader before its owner publishes it.
			if !c.outsideEntry(evidence.owner, id) {
				c.requireDeclarationParent(evidence.owner, false)
			}
			return
		}
	}
	c.assignRole(id, role)
}

func (c *admissionClosure) declarationEvidence(id manifest.NamedResource, root *RootResult) declarationEvidence {
	record := c.record(id)
	evidence := declarationEvidence{owner: c.declarationProductionOwner(id, record.Parent)}
	if incoming := c.incoming(id); incoming.Obj != nil {
		evidence.child = incoming
		evidence.accepted = c.acceptedDeclaration(id, evidence.owner, incoming.Obj)
		return evidence
	}
	if object := c.objects.GetDeclaration(id); object != nil {
		evidence.child.Obj = object
		evidence.accepted = c.acceptedDeclaration(id, evidence.owner, object)
	}

	if evidence.child.Obj == nil && record.Declaration != nil &&
		c.acceptedDeclaration(id, evidence.owner, record.Declaration) {
		evidence.child.Obj = record.Declaration
		evidence.accepted, evidence.authored = true, true
		// A frozen index MUST NOT substitute historical equality for a producer's publication.
		evidence.awaitingPublication = c.context.Frozen
	}
	if record.Builder == "" {
		if evidence.child.Obj == nil {
			c.classifyAuthoredDeclaration(id, &evidence, root)
		}
		return evidence
	}
	facts := c.capturedRoot(id)
	if !facts.BuiltCurrent || facts.BuiltChild.Obj == nil {
		return evidence
	}
	child := facts.BuiltChild
	if evidence.child.Obj == nil {
		evidence.child = child
	}
	evidence.built = manifest.Equal(evidence.child.Obj, child.Obj)

	return evidence
}

func (c *admissionClosure) acceptedDeclaration(id, owner manifest.NamedResource, object manifest.BaseManifest) bool {
	if !c.scopes.scopes.Scope(owner).IncludesDeclaration(id) {
		return false
	}
	// A producer MUST not authorize its pending generation with its own previous output.
	if owner != (manifest.NamedResource{}) && owner != id && (c.incoming(id).Obj == nil || owner != c.owner) {
		output, _ := c.objects.GetArtifact(owner, store.ArtifactContent).(*store.Emission)
		if output != nil && len(output.Failures) == 0 && output.OutputReads.Valid() &&
			slices.ContainsFunc(output.Children, func(child store.Child) bool {
				return (output.Complete || child.Generated) && manifest.Equal(child.Obj, object)
			}) {
			return true
		}
	}
	if !c.replace[owner] {
		return false
	}
	record := c.accepted[owner][id]
	if record.Application == "" {
		return false
	}
	parsed, valid := parseApplication(record.Application)
	return valid && manifest.Equal(parsed, object)
}

func (c *admissionClosure) declarationProductionOwner(id, owner manifest.NamedResource) manifest.NamedResource {
	for materializer := range c.localMaterializers(id) {
		if !materializer.ReportHidden() {
			return materializer
		}
		owner = materializer
	}
	return owner
}

func (c *admissionClosure) classifyAuthoredDeclaration(
	id manifest.NamedResource,
	evidence *declarationEvidence,
	root *RootResult,
) {
	occurrence, located := c.occurrence(id)
	if root == nil {
		root = new(c.rootEvidence(id))
	}
	scope := &c.capturedRoot(id).Scope
	sourceNeeded := scope.OutsideInventorySource(id) && c.role(id).needed
	rawCandidate := sourceNeeded || root.Admitted && !root.Owner.ReportHidden()
	authored := located && rawCandidate && store.RawDeclarationAuthority(c.facts.SelectionIndex(), id, false)
	inputNeeded := sourceNeeded && authored
	acquire := inputNeeded || c.states[id].requested && c.bootstrapPrerequisite(id)
	// A changed file can identify a reader after its package leaves the active tree.
	if scope.Eligibility == RootInactive && !acquire {
		return
	}
	if root.Owner != (manifest.NamedResource{}) && !acquire && !authored {
		evidence.owner = root.Owner
		return
	}
	if !located || !inputNeeded && root.Occurrence.Declaration == (OccurrenceID{}) {
		return
	}
	if root.Admitted || acquire {
		evidence.owner = manifest.NamedResource{}
	}
	if evidence.owner != (manifest.NamedResource{}) && !evidence.owner.ReportHidden() && evidence.owner != id {
		return
	}
	input, _ := c.hydrationSource(id, occurrence.Mounted)
	if input != nil {
		evidence.authored, evidence.owner = true, manifest.NamedResource{}
	}
}

func (c *admissionClosure) qualifyProductionSource(production *manifest.Production) {
	object := c.object(production.Owner)
	if object == nil {
		object = c.catalogObject(production.Owner)
	}
	if object == nil {
		return
	}
	source, _, applies := object.SourcePath()
	if !applies || source == production.Source {
		return
	}
	location := c.boundSource(source)
	if location.Pinned || location.External {
		production.Source = source
	}
}
