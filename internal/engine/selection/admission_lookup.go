package selection

import (
	"slices"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// CaptureLookupOrdering uses missing declaration evidence when matches is nil.
func (s *Session) CaptureLookupOrdering(reads *store.ReadSet, matches func(manifest.NamedResource) bool) {
	if s == nil {
		return
	}
	if matches == nil {
		matches = s.unlocatedOrderingTarget
	}
	var edges []store.OrderingEdge
	s.visitLookupOrderingEdges(func(edge store.OrderingEdge) {
		if matches(edge.Target) {
			edges = append(edges, edge)
		}
	})
	slices.SortFunc(edges, store.OrderingEdge.Compare)
	for _, edge := range slices.Compact(edges) {
		reads.RequireOrdering(&edge)
	}
}

func (s *Session) unlocatedOrderingTarget(id manifest.NamedResource) bool {
	if id.Name == "" || s.store.HasDeclaration(id) {
		return false
	}
	occurrence, _ := s.facts.Occurrence(id)
	return !occurrence.Located || occurrence.Uncertain || !occurrence.Mounted.Available()
}

func (s *Session) visitLookupOrderingEdges(visit func(store.OrderingEdge)) {
	decision := s.Snapshot()
	for reader, targets := range decision.ordering {
		if !decision.Reconcile(reader) && !decision.OrdinaryDemand(reader) &&
			!decision.ReadinessDemand(reader) && !decision.Output(reader) {
			continue
		}
		for _, edge := range targets {
			visit(edge)
		}
	}
	if s.request.Changed {
		return
	}
	for id := range s.facts.SelectionIndex().Files() {
		if _, assessed := decision.ordering[id]; assessed {
			continue
		}
		for _, gate := range s.initialLookupGates(id) {
			visit(store.OrderingEdgeFor(&gate))
		}
	}
}

func (s *Session) initialLookupGates(id manifest.NamedResource) []manifest.DependencyRef {
	if !id.KindInfo().Runnable || !s.request.Matches(id) {
		return nil
	}
	occurrence, _ := s.facts.Occurrence(id)
	if object := occurrence.EffectiveObject(); object != nil {
		return store.OrderingGates(object, nil)
	}
	return nil
}

func (c *admissionClosure) withdrawInitialLookupOrdering(id manifest.NamedResource) {
	if c.decision.changedOnly {
		return
	}
	if _, assessed := c.decision.ordering[id]; assessed {
		return
	}
	if record, indexed := c.facts.SelectionIndex().Lookup(id); indexed && record.File != "" &&
		len(c.session.initialLookupGates(id)) != 0 {
		c.setOrdering(id, nil)
	}
}

func (c *admissionClosure) qualifySelectionProducers() {
	request := c.session.request
	restricted := request.RestrictedPackageLookup()
	if !restricted && !request.Changed {
		return
	}
	c.qualifyLookupInputs()
	for _, identity := range c.identities {
		id := identity.id
		record, _ := c.facts.SelectionIndex().Lookup(id)
		switch {
		case restricted && record.Builder != "" && request.Matches(id) && !c.outsideEntry(record.BuilderOwner, id):
			c.add(record.BuilderOwner, admissionRole{needed: true, ordinary: true})
			if c.session.RequestsNamedRoot(id) {
				c.proposal.lookups = append(c.proposal.lookups, record.BuilderOwner)
			}
		case record.Builder == "":
			c.qualifyPendingSelection(id, &record, restricted)
		}
	}
}

func (c *admissionClosure) qualifyPendingSelection(
	id manifest.NamedResource, record *manifest.DiscoveryRecord, restricted bool,
) {
	facts, known := c.catalogOccurrence(id)
	if !known {
		return
	}
	request := c.session.request
	// A named diff needs the owner's publication even when the child's identity needs no transformation.
	needsOwner := facts.RequiresBuild || restricted && request.Changed && c.session.RequestsNamedRoot(id)
	if !needsOwner {
		return
	}
	changed := request.Changed && request.MatchesScope(id)
	for owner, production := range PendingPackageProductions(id, record) {
		lookup := false
		if ownerFacts, known := c.catalogOccurrence(owner); restricted && known {
			source, _, applies := ownerFacts.SourcePath()
			lookup = slices.ContainsFunc(request.Roots, func(root manifest.NamedResource) bool {
				return root.Name != "" && root.Group == id.Group && root.Kind == id.Kind &&
					LookupPackageMatches(root, ownerFacts.Policy, source, applies)
			})
		}
		if lookup || changed && c.changedProduction(*production) {
			c.qualifySelectionProduction(id, owner, production, lookup)
		}
	}
}

func (c *admissionClosure) qualifySelectionProduction(
	id, owner manifest.NamedResource, production *manifest.Production, lookup bool,
) {
	c.add(owner, admissionRole{needed: true, ordinary: true, dirty: c.states[owner].changed})
	if lookup {
		c.proposal.lookups = append(c.proposal.lookups, owner)
	}
	if !c.proposal.Request.construction {
		return
	}
	c.requestProducer(id, production)
}

func (c *admissionClosure) admitMatchedMaterializer(
	id manifest.NamedResource,
	demand *materializerDemand,
) bool {
	output := c.materializerOutputMatches(id, demand.target)
	if !output.include {
		return false
	}
	c.admitMaterializer(id, demand)
	if demand.lookup && id.KindInfo().Structural {
		c.proposal.lookups = append(c.proposal.lookups, id)
	}
	return !output.complete
}

// LookupPackageMatches consumes source reach evidence and the qualified producer's namespace policy.
func LookupPackageMatches(
	target manifest.NamedResource, policy *manifest.EmissionPolicy, source manifest.NamedResource, reachable bool,
) bool {
	// A package cannot supply the very artifact it needs to render.
	return reachable && source != target && source.KindInfo().SourceArtifact && policy != nil &&
		policy.MatchesNamespace(target)
}

func (c *admissionClosure) lookupPackageSource(id, target manifest.NamedResource, facts *OccurrenceFacts) bool {
	if !id.KindInfo().Structural {
		return false
	}
	source, _, applies := facts.SourcePath()
	if !LookupPackageMatches(target, facts.Policy, source, applies) {
		return false
	}
	bound := c.boundSource(source)
	if bound.generated() {
		return true
	}
	generated := func(production manifest.Production) bool {
		return production.Declaration != (manifest.NamedResource{}) && production.Declaration != source
	}
	record, _ := c.facts.SelectionIndex().Lookup(source)
	if slices.ContainsFunc(c.productions(source), generated) || slices.ContainsFunc(record.Productions, generated) {
		return true
	}
	// A generator can declare the source before its package contributes indexed productions.
	return bound.Input == nil && c.materializers(materializerDemand{
		target: source, source: c.declarationSource(id), inputChecked: true,
	}, id)
}

func (c *admissionClosure) lookupEligible(id manifest.NamedResource) bool {
	if c.incoming(id).Obj != nil && c.owner != (manifest.NamedResource{}) && c.owner != id {
		return !c.outsideEntry(c.owner, id)
	}
	record, _ := c.indexedRecord(id)
	independent := Root(*c.capturedRoot(id)).InitialIndependent
	var owner manifest.NamedResource
	if !independent {
		owner = record.BuilderOwner
		if owner == (manifest.NamedResource{}) {
			owner, _ = c.session.store.Parent(id, c.facts.SelectionIndex())
		}
	}
	return c.scopes.scopes.lookupAllowsCandidate(id, owner, func() bool {
		return independent || owner == (manifest.NamedResource{}) && c.objects.HasDeclaration(id)
	}, func() []manifest.Production {
		return c.productions(id)
	})
}

func (c *admissionClosure) qualifyLookupInputs() {
	for i := range c.proposal.Request.LookupSources {
		source := &c.proposal.Request.LookupSources[i]
		if source.Materializer != (manifest.NamedResource{}) {
			c.prepareMaterializer(source.Materializer, change.Comparison{}, true)
			continue
		}
		for owner := range c.localMaterializers(source.Source) {
			c.prepareMaterializer(owner, change.Comparison{}, true)
		}
	}
	if c.scopes.scopes != nil && !c.context.Frozen {
		for owner, scope := range *c.scopes.scopes {
			if !scope.Current() && c.object(owner) != nil {
				c.add(owner, admissionRole{needed: true, ordinary: true})
			}
		}
	}
}
