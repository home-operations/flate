package selection

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
)

func (c *admissionClosure) walk(
	ctx context.Context,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	if len(c.queue) == 0 {
		return nil
	}
	//nolint:intrange // add MUST extend the worklist during traversal.
	for cursor := 0; cursor < len(c.queue); cursor++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := c.queue[cursor]
		if c.decision.unrestricted && (c.incoming(id).Obj != nil || c.objects.GetDeclaration(id) != nil) {
			continue
		}
		if state := c.states[id]; state.readinessAffected && !state.walkedOnce {
			if err := c.selectInputReaders(id, true); err != nil {
				return err
			}
		}
		role := c.role(id)
		if !role.needed && !role.readiness {
			continue
		}
		if err := c.walkObject(ctx, id, materializers); err != nil {
			return err
		}
	}
	return nil
}

func (c *admissionClosure) completeHydrate(
	ctx context.Context,
	id, owner manifest.NamedResource,
	record *manifest.DiscoveryRecord,
) manifest.BaseManifest {
	if child := c.facts.AdmissionCandidate(id); child.Obj != nil && record.Path == "" &&
		!Root(*c.capturedRoot(id)).InitialIndependent {
		if c.children == nil {
			c.children = map[manifest.NamedResource]store.Child{}
		}
		c.children[id] = child
		delete(c.hydrated, id)
		return child.Obj
	}
	occurrence, ok := c.occurrence(id)
	if !ok {
		return nil
	}
	prepared := c.prepareOccurrence(ctx, owner, &occurrence, true)
	if prepared == nil {
		return nil
	}
	if c.children == nil {
		c.children = map[manifest.NamedResource]store.Child{}
	}
	if c.hydrated == nil {
		c.hydrated = make(map[manifest.NamedResource]*occurrencePreparation)
	}
	c.children[id] = prepared.child
	c.hydrated[id] = prepared
	return prepared.child.Obj
}

func (c *admissionClosure) hydrationSource(
	id manifest.NamedResource,
	mounted *store.SourceArtifact,
) (*store.SourceArtifact, manifest.NamedResource) {
	if mounted == nil {
		return nil, manifest.NamedResource{}
	}
	input := c.facts.SourceFacts(manifest.BootstrapSourceID, nil)
	source := manifest.BootstrapSourceID
	if mounted != input.ConfiguredInput && mounted != input.Input {
		source = c.source(id)
	}
	mount := declarationMount{mounted: mounted, configuredInput: input.ConfiguredInput}
	if !mount.allows(c.objects, id, source) {
		return nil, manifest.NamedResource{}
	}
	return mounted, source
}

type declarationMount struct {
	mounted, configuredInput *store.SourceArtifact
}

func (m declarationMount) allows(objects rootReader, id, source manifest.NamedResource) bool {
	if m.mounted == nil {
		return false
	}
	candidate, _ := objects.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
	// The canonical identity can publish authored material while the checkout still supplies declarations.
	checkout := source == manifest.BootstrapSourceID && m.mounted == m.configuredInput &&
		candidate != nil && candidate.Provider != store.ProviderInput
	return (m.mounted == candidate || checkout) && m.mounted.Reads.Valid() && objects.SourceAdmission(id, source)
}

func (c *admissionClosure) readerEmissionAllowed(id, readerID manifest.NamedResource) bool {
	object := c.object(readerID)
	if object == nil {
		object = c.catalogObject(readerID)
	}
	return object == nil || object.EmissionPolicy().MatchesNamespace(id)
}

func (c *admissionClosure) selectIncomingProducers(
	id manifest.NamedResource,
	role admissionRole,
	evidence *declarationEvidence,
) {
	if incoming := c.incoming(id); evidence.selectorPending || incoming.Obj == nil || incoming.VisibleGeneration {
		return
	}
	record, _ := c.facts.SelectionIndex().Lookup(id)
	for i := range record.Productions {
		owner := record.Productions[i].Materializer(id)
		if evidence.allowsOwner(owner) && (c.isFileIndexed(owner) || c.object(owner) != nil) {
			c.add(owner, admissionRole{needed: true, ordinary: true, dirty: role.dirty && c.role(owner).selected})
		}
	}
}

func (c *admissionClosure) selectInventoryChildren(id manifest.NamedResource, role admissionRole) {
	if !role.selected || !role.dirty || !c.session.store.HasInventory(id) {
		return
	}
	_, _, output := c.objects.GetEmission(id)
	for i := range output.Children {
		child := &output.Children[i]
		if !c.selectsChild(id, child.Obj.Named()) {
			continue
		}
		if id.ReportHidden() && c.isFileIndexed(child.Obj.Named()) {
			continue
		}
		if comparison, generated := c.generatedRead(child.Obj.Named(), nil); generated && !comparison.Changed {
			continue
		}
		if c.unchangedDeclaration(child.Obj.Named(), id, child.Obj) {
			continue
		}
		c.add(child.Obj.Named(), admissionRole{needed: true, selected: true, dirty: true})
	}
	output.Finish()
}

func (c *admissionClosure) selectReferenceInputs(
	id manifest.NamedResource,
	refValue *manifest.Reference,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	ref := *refValue
	inputs, known, err := c.matchingInputs(new(ref), false)
	if err != nil {
		return err
	}
	if !known {
		return nil
	}
	for _, input := range inputs {
		c.requireSelectorInput(input, false)
	}
	if len(inputs) == 0 {
		materializers(materializerDemand{target: ref.NamedResource, source: c.declarationSource(id)}, id)
	}
	return nil
}

func (c *admissionClosure) requireSelectorInput(id manifest.NamedResource, dirty bool) {
	state := c.states[id]
	dirty = dirty || state.changed
	if state.selectorInput && (!dirty || state.role.dirty) {
		return
	}
	if !state.selectorInput {
		state.selectorInput, state.walkedOnce = true, false
		c.states[id] = state
		if state.role.needed && state.role.ordinary && (!dirty || state.role.dirty) {
			c.queue = append(c.queue, id)
			return
		}
	}
	c.add(id, admissionRole{needed: true, ordinary: true, dirty: dirty})
}

func (c *admissionClosure) materializeReferenceInput(
	id manifest.NamedResource,
	refValue *manifest.Reference,
	wasNeeded bool,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) {
	ref := *refValue
	if ref.Ordering || wasNeeded && (ref.Optional || ref.Acquisition || !ref.ContentInput()) {
		return
	}
	_, indexed := c.facts.SelectionIndex().Lookup(ref.NamedResource)
	unresolved := !indexed && !c.isFileIndexed(ref.NamedResource) && c.object(ref.NamedResource) == nil
	if !unresolved || c.objects.GetArtifact(ref.NamedResource, store.ArtifactContent) != nil {
		return
	}
	input := c.objects.ReferenceFacts(ref.NamedResource, c.facts.SelectionIndex(), id)
	admission := RequiredInput
	if c.missing != nil {
		admission = c.missing.Admission(new(ref), new(input))
	}
	if admission == AvailableInput {
		return
	}
	requiredContent := !ref.Acquisition && ref.ContentInput()
	required := requiredContent && admission == RequiredInput && !c.changedInput(id, ref.NamedResource)
	materializers(
		materializerDemand{
			target:   ref.NamedResource,
			key:      ref.Key,
			use:      ref.Use,
			source:   c.declarationSource(id),
			required: required,
		},
		id,
	)
}

func (c *admissionClosure) productionOwner(
	id manifest.NamedResource,
	pValue *manifest.Production,
	record *manifest.DiscoveryRecord,
	evidence *declarationEvidence,
) manifest.NamedResource {
	p := *pValue
	owner := p.Materializer(id)
	if evidence.independent && owner.ReportHidden() && owner == record.BuilderOwner {
		owner = manifest.NamedResource{}
	}
	unmaterialized := owner == (manifest.NamedResource{}) && !evidence.independent &&
		p.Declaration == (manifest.NamedResource{}) && p.Authored != (manifest.NamedResource{})
	if unmaterialized && (c.incoming(id).Obj == nil) &&
		c.objects.GetDeclaration(id) == nil {
		owner = p.Owner
	}
	return owner
}

func (c *admissionClosure) productionMaterialized(
	id manifest.NamedResource,
	production *manifest.Production,
	record *manifest.DiscoveryRecord,
	evidence *declarationEvidence,
) bool {
	owned := production.Owner != (manifest.NamedResource{}) && production.Owner != id
	declared := production.Declaration != (manifest.NamedResource{}) && production.Declaration != id
	if owned || declared {
		return true
	}
	if !evidence.independent || c.incoming(id).Obj == nil {
		return false
	}
	_, known := c.states[id]
	reached := c.decision.unrestricted || c.decisionRoles(id, known)&needed != 0
	unowned := production.Owner == (manifest.NamedResource{}) && production.Declaration == (manifest.NamedResource{})
	if !reached || !unowned {
		return false
	}
	located := production.Path == record.Path && production.File == record.File && production.Source == c.source(id)
	return located && manifest.Resolve(production.Authored, id.Namespace, "") == id
}

func (c *admissionClosure) walkObject(
	ctx context.Context,
	id manifest.NamedResource,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	selectedPending := c.entryPending[id]
	role := c.role(id)
	state := c.states[id]
	if selectedPending || state.walkedOnce && state.walked == role {
		return nil
	}
	state.walked, state.walkedOnce = role, true
	c.states[id] = state
	if role.evaluationOnly(c.decision.changedOnly) {
		return c.walkOrderingObject(ctx, id, materializers)
	}
	obj := c.object(id)
	record := c.record(id)
	root := c.rootEvidence(id)
	evidence := c.declarationEvidence(id)
	evidence.independent = root.Independent || c.bootstrapPrerequisite(id)
	evidence.qualification = !role.ordinary && !role.readiness
	bootstrap := evidence.independent && Root(*c.capturedRoot(id)).InitialIndependent
	parent := record.Parent
	if !evidence.known() {
		parent = cmp.Or(root.Owner, parent)
	}
	evidence.selectorPending = state.selectorInput && len(record.Productions) != 0 &&
		c.objects.GetDeclaration(id) == nil
	if !evidence.selectorPending && !bootstrap && evidence.allowsOwner(parent) {
		c.add(parent, admissionRole{needed: true, ordinary: true, dirty: c.states[parent].changed})
	}
	applicationSource, pathBearing := c.catalogApplicationSource(id)
	materialized := c.selectProductions(id, &record, role, &evidence)
	c.selectIncomingProducers(id, role, &evidence)

	needsOwner := (!bootstrap || !state.requested) && !materialized
	pending := needsOwner && c.declarationNeedsOwner(id, obj, &record, &evidence) &&
		materializers(materializerDemand{target: id, source: c.declarationSource(id)}, id)
	if !pending && role.selected && pathBearing {
		pending = c.demandEntryPath(id, applicationSource, &record)
	}
	if pending && pathBearing {
		evidence.independent = false
	}

	ordering, prepared := c.orderingDeclaration(id)
	if !pending && !prepared && !c.retainsStoredDeclaration(id, ordering) {
		obj = c.hydrateDeclaration(ctx, id, obj, &evidence)
		ordering = cmp.Or(c.children[id].Obj, ordering)
	}
	c.selectInventoryChildren(id, role)

	return c.walkReferences(id, obj, ordering, materializers)
}

func (c *admissionClosure) walkOrderingObject(
	ctx context.Context,
	id manifest.NamedResource,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	obj, prepared := c.orderingDeclaration(id)
	if prepared || c.retainsStoredDeclaration(id, obj) {
		return c.walkReferences(id, obj, obj, materializers)
	}
	evidence := c.declarationEvidence(id)
	evidence.independent = c.rootEvidence(id).Independent || c.bootstrapPrerequisite(id)
	if evidence.authored || evidence.independent || evidence.built {
		obj = cmp.Or(c.hydrateDeclaration(ctx, id, nil, &evidence), obj)
	}
	if obj != nil {
		return c.walkReferences(id, obj, obj, materializers)
	}
	occurrence, known := c.catalogOccurrence(id)
	if !known {
		return nil
	}
	if occurrence.Uncertain || occurrence.Identity.Name != occurrence.Authored.Name ||
		occurrence.RequiresBuild && !occurrence.OrderingKnown {
		if c.states[id].readinessAffected {
			c.needOrderingOwner(id, evidence.owner)
		}
		return nil
	}
	candidate := c.indexedOrderingDeclaration(ctx, evidence.owner, &occurrence)
	if candidate.object == nil {
		return nil
	}
	if c.proposal.orderingDeclarations == nil {
		c.proposal.orderingDeclarations = make(map[manifest.NamedResource]orderingDeclaration)
	}
	c.proposal.orderingDeclarations[id] = candidate
	return c.walkReferences(id, candidate.object, candidate.object, materializers)
}

func (c *admissionClosure) indexedOrderingDeclaration(
	ctx context.Context,
	owner manifest.NamedResource,
	occurrence *OccurrenceFacts,
) orderingDeclaration {
	// Ordering reads borrow the declaration without granting authority to render it.
	prepared := c.prepareOccurrence(ctx, owner, occurrence, false)
	if prepared == nil {
		return orderingDeclaration{}
	}
	return orderingDeclaration{
		declarationIdentity: prepared.key.declarationIdentity,
		object:              prepared.child.Obj, source: prepared.key.source, owner: owner,
	}
}

func (c *admissionClosure) needOrderingOwner(id, owner manifest.NamedResource) {
	if owner == (manifest.NamedResource{}) || owner == id || c.role(owner).ordinary {
		return
	}
	c.add(owner, admissionRole{needed: true, ordinary: true, dirty: c.states[owner].changed})
}

func (c *admissionClosure) requireOrderingOperand(id manifest.NamedResource) {
	if id.Name == "" {
		return
	}
	if object, _ := c.orderingDeclaration(id); object != nil {
		return
	}
	if _, known := c.catalogOccurrence(id); known {
		c.needOrderingOwner(id, c.declarationEvidence(id).owner)
	}
}

func (c *admissionClosure) declarationNeedsOwner(
	id manifest.NamedResource,
	object manifest.BaseManifest,
	record *manifest.DiscoveryRecord,
	evidence *declarationEvidence,
) bool {
	if evidence.authored || evidence.built {
		return false
	}
	_, pathBearing := c.catalogApplicationSource(id)
	selected := c.role(id).selected
	if record.Path == "" {
		return false
	}
	if c.selectedDeclarationFileChanged(id, object, record, selected) {
		return true
	}
	return (selected || pathBearing) && !evidence.independent && c.objects.GetDeclaration(id) == nil
}

func (c *admissionClosure) catalogApplicationSource(id manifest.NamedResource) (manifest.NamedResource, bool) {
	occurrence, known := c.catalogOccurrence(id)
	if !known {
		return manifest.NamedResource{}, false
	}
	source, _, pathBearing := occurrence.SourcePath()
	return source, pathBearing
}

func (c *admissionClosure) walkReferences(
	id manifest.NamedResource,
	obj, ordering manifest.BaseManifest,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	generatedTargets := c.referenceTargets(id, obj)
	role := c.role(id)
	// Qualification-only work still owes its ordering prerequisites.
	orderingDemand := role.needed || role.ordinary || role.readiness
	evaluationOnly := role.evaluationOnly(c.decision.changedOnly)
	if orderingDemand && !c.decision.unrestricted {
		if effective := cmp.Or(ordering, c.proposal.orderingDeclarations[id].object); effective != nil {
			c.captureOrdering(id, effective)
		}
	}
	references := c.references(id, obj)
	if evaluationOnly {
		references = manifest.References(obj, manifest.ReferenceAll)
	}
	for ref := range references {
		if ref.Ordering && !orderingDemand || evaluationOnly && !ref.Ordering {
			continue
		}
		if c.localGenerationReference(id, new(ref), generatedTargets) ||
			!c.prepareReferenceInput(id, new(ref), materializers) {
			continue
		}
		if err := c.walkReference(id, new(ref), materializers); err != nil {
			return err
		}
	}
	return nil
}

func (c *admissionClosure) withdrawOrdering(owner manifest.NamedResource) {
	if !c.decision.HasOrdering() && len(c.decision.orderingDeclarations) == 0 {
		return
	}
	_, _, previous := c.objects.GetEmission(owner)
	defer previous.Finish()
	for i := range previous.Children {
		id := previous.Children[i].Obj.Named()
		if c.incoming(id).Obj != nil {
			continue
		}
		if c.decision.HasOrderingFor(id) {
			c.setOrdering(id, nil)
		}
		evidence := c.decision.orderingDeclarations[id]
		if evidence.owner == owner && evidence.object != nil {
			if c.proposal.orderingDeclarations == nil {
				c.proposal.orderingDeclarations = make(map[manifest.NamedResource]orderingDeclaration)
			}
			c.proposal.orderingDeclarations[id] = orderingDeclaration{}
		}
	}
}

func (c *admissionClosure) captureOrdering(id manifest.NamedResource, obj manifest.BaseManifest) {
	if obj.ReferenceCapacity().References == 0 && !c.decision.HasOrderingFor(id) && len(c.proposal.ordering[id]) == 0 {
		return
	}
	// This scratch capture MUST NOT register store reads because the next capture resets it.
	if c.orderingReads == nil {
		c.orderingReads = &store.ReadSet{}
	}
	reads := c.orderingReads
	reads.Init(c.session.store, id, nil)
	store.OrderingGates(obj, reads)
	c.publishCapturedOrdering(reads)
	reads.Retire()
}

func (c *admissionClosure) publishCapturedOrdering(reads *store.ReadSet) {
	if !c.decision.PublishesOrdering(reads, c.proposal.ordering) {
		return
	}
	targets := slices.Collect(reads.Ordering())
	slices.SortFunc(targets, store.OrderingEdge.Compare)
	c.setOrdering(reads.ID(), targets)
}

func (c *admissionClosure) setOrdering(id manifest.NamedResource, targets []store.OrderingEdge) {
	if c.proposal.ordering == nil {
		c.proposal.ordering = make(map[manifest.NamedResource][]store.OrderingEdge)
	}
	c.proposal.ordering[id] = targets
}

func (c *admissionClosure) referenceTargets(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
) []manifest.ProducerTarget {
	if obj != nil {
		targets, _ := manifest.GeneratedTargets(obj)
		return targets
	}
	if occurrence, ok := c.catalogOccurrence(id); ok {
		return occurrence.Targets[len(occurrence.AuthoredTargets):]
	}
	return nil
}

func (c *admissionClosure) walkReference(
	id manifest.NamedResource, ref *manifest.Reference,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) error {
	if ref.Name == "" {
		if ref.Selector != nil {
			return c.selectReferenceInputs(id, ref, materializers)
		}
		return nil
	}
	target := ref.NamedResource
	wasNeeded := c.role(target).needed
	c.add(target, admissionRole{
		needed: !ref.Ordering || !c.session.request.Changed, ordinary: !ref.Ordering, readiness: ref.Ordering,
		dirty: !ref.Ordering && c.states[target].changed,
	})
	c.materializeReferenceInput(id, ref, wasNeeded, materializers)
	return nil
}

func (c *admissionClosure) localGenerationReference(
	id manifest.NamedResource, ref *manifest.Reference, targets []manifest.ProducerTarget,
) bool {
	target := ref.NamedResource
	if slices.ContainsFunc(targets, func(candidate manifest.ProducerTarget) bool {
		return manifest.Resolve(candidate.NamedResource, "", id.Namespace) == target
	}) {
		return true
	}
	record, _ := c.facts.SelectionIndex().Lookup(target)
	return slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
		return p.Owner == id && p.Declaration == id
	})
}

func (c *admissionClosure) prepareReferenceInput(
	id manifest.NamedResource,
	refValue *manifest.Reference,
	materializers func(materializerDemand, manifest.NamedResource) bool,
) bool {
	ref := *refValue
	switch {
	case ref.Ordering:
		if ref.Optional {
			return false
		}
		role := c.role(id)
		if c.session.request.Changed &&
			(role.needed && !role.ordinary || ref.ReadyExpr != nil && *ref.ReadyExpr != "") {
			c.requireOrderingOperand(id)
			c.requireOrderingOperand(ref.NamedResource)
		}
		if c.needsOrderingMaterializer(id, ref.NamedResource) {
			materializers(
				materializerDemand{target: ref.NamedResource, source: c.declarationSource(id), ordering: true},
				id,
			)
		}
	case !ref.Optional && !ref.ContentInput() && ref.Gate == 0:
		return false
	}
	state := c.states[ref.NamedResource]
	state.requested = true
	c.states[ref.NamedResource] = state
	return true
}

func (c *admissionClosure) needsOrderingMaterializer(reader, target manifest.NamedResource) bool {
	if !c.session.request.Changed {
		return !c.isFileIndexed(target) && c.object(target) == nil
	}
	if target.Name == "" || !c.role(reader).selected || c.objects.GetDeclaration(target) != nil {
		return false
	}
	if c.incoming(target).Obj != nil || c.children[target].Obj != nil {
		return false
	}
	_, located := c.occurrence(target)
	return !located
}

func (c *admissionClosure) selectProductionReaders(
	id manifest.NamedResource,
	p *manifest.Production,
	owner manifest.NamedResource,
	previous []*manifest.Production,
) bool {
	if c.session.comparisonOnly || !filepath.IsAbs(p.Path) {
		return false
	}
	materializer := p.Materializer(id)
	if slices.ContainsFunc(previous, func(candidate *manifest.Production) bool {
		return candidate.Materializer(id) == materializer &&
			candidate.Source == p.Source && candidate.Path == p.Path
	}) {
		return false
	}
	file := c.coordinates(p).indexed
	for reader := range c.facts.SelectionIndex().ReadersOfFile(file) {
		if c.proposal.Request.Invocation && !c.context.Frozen && c.role(id).selected && id.KindInfo().Runnable &&
			p.Authored == id && c.objects.GetDeclaration(id) == nil &&
			reader.Reader == owner && reader.Source == p.Source && reader.Declaration == (manifest.NamedResource{}) {
			continue
		}
		c.objects.WorkScope().Admission().Add(&manifest.WorkCounts{ReaderEdges: 1})
		if reader.Declaration != (manifest.NamedResource{}) {
			continue
		}
		if !c.readerEmissionAllowed(id, reader.Reader) {
			continue
		}
		location := c.boundSource(p.Source)
		if reader.Source != p.Source && (location.Pinned || location.External) {
			continue
		}
		c.add(reader.Reader, admissionRole{needed: true, ordinary: true})
	}
	return true
}

type productionWalk struct {
	link                    declarationLink
	record                  *manifest.DiscoveryRecord
	evidence                *declarationEvidence
	dirty                   bool
	bootstrap, materialized bool
}

func (c *admissionClosure) selectProductions(
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	role admissionRole,
	evidence *declarationEvidence,
) bool {
	materialized := record.Parent != (manifest.NamedResource{}) && record.Parent != id ||
		record.BuilderOwner != (manifest.NamedResource{}) && record.BuilderOwner != id
	if !role.selected && c.unavailableGeneratedData(id) {
		return true
	}
	walk := productionWalk{
		link: declarationLink{id: id}, record: record, evidence: evidence, dirty: role.dirty,
		bootstrap:    evidence.independent && Root(*c.capturedRoot(id)).InitialIndependent,
		materialized: materialized,
	}
	visible := c.productions(id)
	var indexed []manifest.Production
	if evidence.selectorPending && HasPhysicalDeclaration(record.Path, record.Builder) {
		// Hidden package edges can supply a physical selector input only at its mounted declaration.
		indexed = record.Productions
		occurrence, _ := c.catalogOccurrence(id)
		walk.link.input = &declarationMount{mounted: occurrence.Mounted, configuredInput: c.configuredInput}
	}
	var readerProductions [4]*manifest.Production
	visited := readerProductions[:0]
	for list, productions := range [2][]manifest.Production{visible, indexed} {
		for i := range productions {
			p := &productions[i]
			if list == 0 || !slices.Contains(visible, *p) {
				owner := c.selectProduction(&walk, p, list == 0)
				if owner != (manifest.NamedResource{}) && c.selectProductionReaders(id, p, owner, visited) {
					visited = append(visited, p)
				}
			}
		}
	}
	return walk.materialized
}

func (c *admissionClosure) selectProduction(
	walk *productionWalk, p *manifest.Production, visible bool,
) manifest.NamedResource {
	id := walk.link.id
	ordinary := visible && (!walk.bootstrap || p.Owner == (manifest.NamedResource{}) || p.Owner == id)
	if !ordinary && !walk.evidence.selectorPending {
		return manifest.NamedResource{}
	}
	owner := c.productionOwner(id, p, walk.record, walk.evidence)
	ordinary = ordinary && walk.evidence.allowsOwner(owner)
	pending := walk.evidence.selectorPending && owner != (manifest.NamedResource{}) && owner != id &&
		!slices.Contains(c.accepted[p.Owner][id].Productions, *p)
	if pending {
		location := c.declarationLocation()
		if !location.followsProduction(&walk.link, walk.record, p, owner) ||
			!c.readerEmissionAllowed(id, owner) || !c.materializerOutputMatches(owner, id).include {
			return manifest.NamedResource{}
		}
	}
	if ordinary {
		walk.materialized = walk.materialized || c.productionMaterialized(id, p, walk.record, walk.evidence)
	}
	if pending {
		c.requireSelectorInput(owner, ordinary && walk.dirty && c.role(owner).selected)
	} else if ordinary {
		c.requireProduction(owner, walk.dirty)
	}
	if !ordinary {
		return manifest.NamedResource{}
	}
	if p.Declaration != owner {
		c.requireProduction(p.Declaration, walk.dirty)
	}
	return owner
}

func (c *admissionClosure) requireProduction(id manifest.NamedResource, dirty bool) {
	c.add(id, admissionRole{
		needed: true, ordinary: true, dirty: c.states[id].changed || dirty && c.role(id).selected,
	})
}

func (c *admissionClosure) unavailableGeneratedData(id manifest.NamedResource) bool {
	if !id.KindInfo().Data {
		return false
	}
	input := c.objects.ReferenceFacts(id, c.facts.SelectionIndex(), id)
	return input.Data == nil && input.Generated && !input.Offline &&
		!slices.ContainsFunc(input.Productions, func(p manifest.Production) bool {
			return p.Declaration.KindInfo().Parent
		})
}

func (c *admissionClosure) orderingDeclaration(id manifest.NamedResource) (manifest.BaseManifest, bool) {
	if object := c.incoming(id).Obj; object != nil {
		return object, true
	}
	if object := c.children[id].Obj; object != nil {
		return object, true
	}
	return c.objects.GetDeclaration(id), false
}

func (c *admissionClosure) retainsStoredDeclaration(id manifest.NamedResource, obj manifest.BaseManifest) bool {
	if obj == nil {
		return false
	}
	_, policy := c.objects.Lookup(id)
	return policy.Root || policy.Supplied() && !c.rootEvidence(id).Admitted
}

func (c *admissionClosure) hydrateDeclaration(
	ctx context.Context,
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	evidence *declarationEvidence,
) manifest.BaseManifest {
	if c.awaitsEntryPublication(id) {
		return obj
	}

	if evidence.built && c.hydrateBuilt(id, &evidence.child) {
		return evidence.child.Obj
	}
	if evidence.built {
		return obj
	}
	record := c.record(id)
	if !evidence.independent {
		role := c.role(id)
		demandsHydration := role.readiness || (role.needed && role.ordinary)
		if !demandsHydration || !evidence.authored || evidence.awaitingPublication {
			return obj
		}
	}
	return c.completeHydrate(ctx, id, evidence.owner, &record)
}

func (c *admissionClosure) awaitsEntryPublication(id manifest.NamedResource) bool {
	if !c.context.NativeEntry || !c.role(id).selected {
		return false
	}
	physical := *c.capturedRoot(id)
	physical.Captured = false
	if Root(physical).Independent {
		return false
	}
	owner := c.nativeEntryCoordinate().owner
	status, _ := c.objects.GetStatus(owner)
	return c.decision.Output(manifest.NamedResource{}) ||
		status.Outcome() != store.OutcomeFailed && (c.role(owner).needed || !c.session.request.Changed)
}

func (c *admissionClosure) hydrateBuilt(id manifest.NamedResource, child *store.Child) bool {
	role := c.role(id)
	qualification := !role.selected || c.proposal.Request.construction &&
		slices.ContainsFunc(c.proposal.demands, func(demand Demand) bool {
			return demand.Identity == id && demand.Materialize
		})
	demand := executionDemand(role.ordinary, role.readiness, c.decision.changedOnly)
	preparation := role.needed && demand.AuthorizesController() && qualification && id.KindInfo().Runnable
	if !Root(*c.capturedRoot(id)).InitialIndependent && !c.states[id].requested &&
		!preparation &&
		(role.ordinary || !role.needed) {
		return false
	}
	if c.children == nil {
		c.children = map[manifest.NamedResource]store.Child{}
	}
	c.children[id] = *child
	delete(c.hydrated, id)
	return true
}

func (c *admissionClosure) selectedDeclarationFileChanged(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	record *manifest.DiscoveryRecord,
	selected bool,
) bool {
	return selected &&
		(c.fileChanged(c.boundSource(c.source(id)), record.File).changed ||
			id.Namespace == "" && id.KindInfo().Namespaced() && c.affected(id, obj))
}
