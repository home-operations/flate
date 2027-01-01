package selection

import (
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (c *admissionClosure) rootEvidence(id manifest.NamedResource) RootResult {
	facts := c.rootSupport(id)
	facts.Needed = c.role(id).needed
	return Root(facts)
}

func (c *admissionClosure) rootSupport(id manifest.NamedResource) RootEvidence {
	facts := *c.capturedRoot(id)
	captured := c.capturedRoots[id]
	if captured.supported {
		facts.rootSupport = captured.support
	} else {
		record := c.record(id)
		facts.Record = RootRecordFrom(&record)
		object := c.incoming(id).Obj
		facts.Incoming = object != nil
		facts.Productions = c.productions(id)
		facts.StaticOwner = c.states[id].staticOwner
		facts.DeclarationSource = c.declarationSource(id)
		if object == nil {
			object = c.catalogObject(id)
		}
		c.captureRootApplication(&facts, object)
		facts = CaptureRoot(
			facts,
			c.rootReader(),
			c.facts.SelectionIndex(),
		)
		captured.support, captured.supported = facts.rootSupport, true
	}
	return facts
}

type admissionRootReader struct {
	admissionReader

	closure *admissionClosure
}

func (c *admissionClosure) rootReader() *admissionRootReader {
	c.rootReads.admissionReader, c.rootReads.closure = c.objects, c
	return &c.rootReads
}

func (r *admissionRootReader) GetDeclaration(id manifest.NamedResource) manifest.BaseManifest {
	if child := r.closure.incoming(id); child.Obj != nil {
		return child.Obj
	}
	return r.admissionReader.GetDeclaration(id)
}

func (r *admissionRootReader) ListProductionCandidates(
	group, kind string,
	index *manifest.DiscoveryIndex,
	prospective map[manifest.NamedResource]bool,
) []manifest.BaseManifest {
	candidates := r.admissionReader.ListProductionCandidates(group, kind, index, prospective)
	for i, object := range candidates {
		candidates[i] = r.closure.object(object.Named())
	}
	candidates = slices.DeleteFunc(candidates, func(object manifest.BaseManifest) bool { return object == nil })
	for i := range r.closure.generation {
		object := r.closure.generation[i].Obj
		if object == nil {
			continue
		}
		id := object.Named()
		bare := id
		bare.Namespace = ""
		if id.Group != group || id.Kind != kind || !prospective[id] && !prospective[bare] ||
			slices.ContainsFunc(candidates, func(candidate manifest.BaseManifest) bool {
				return candidate.Named() == id
			}) {
			continue
		}
		candidates = append(candidates, object)
	}
	slices.SortFunc(candidates, func(a, b manifest.BaseManifest) int { return a.Named().Compare(b.Named()) })
	return candidates
}

func (r *admissionRootReader) Productions(
	id manifest.NamedResource,
	index *manifest.DiscoveryIndex,
) []manifest.Production {
	if index == &currentRootIndex {
		productions, _ := r.closure.mergeHistoricalProductions(id, r.admissionReader.Productions(id, index))
		return productions
	}
	return r.closure.productions(id)
}

func (r *admissionRootReader) GetArtifact(id manifest.NamedResource, fields store.ArtifactRead) store.Artifact {
	if id.KindInfo().SourceArtifact || id == manifest.BootstrapSourceID {
		_, input, _ := r.closure.delta(id)
		if input == nil {
			return nil
		}
		return input
	}
	return r.admissionReader.GetArtifact(id, fields)
}

func (r *admissionRootReader) rootOwners(root string) []RootCoveringOwner {
	return r.closure.fullOwnerClaims(root)
}

func (r *admissionRootReader) rootReplacement(
	id manifest.NamedResource,
) (map[manifest.NamedResource]manifest.DiscoveryRecord, bool) {
	return r.closure.accepted[id], r.closure.replace[id]
}

func (r *admissionRootReader) rootOwnerStorage(id manifest.NamedResource) []RootCoveringOwner {
	captured := r.closure.capturedRoots[id]
	if captured == nil || captured.ownersUsed {
		return nil
	}
	// Earlier evidence MUST keep its owner snapshot after a recapture.
	captured.ownersUsed = true
	return captured.owners[:0]
}

type ownerClaimScope uint8

const (
	targetedClaimScope ownerClaimScope = iota
	indexedClaimScope
	fullClaimScope
)

func (c *admissionClosure) bootstrapClaimRoot() string {
	if _, input, _ := c.delta(manifest.BootstrapSourceID); input != nil {
		return input.LocalPath
	}
	return c.context.Root
}

func (c *admissionClosure) fullOwnerClaims(root string) []RootCoveringOwner {
	c.collectOwners()
	captureOwnerClaims(c.ownerCandidates, c.facts.SelectionIndex(), root)
	return c.ownerCandidates
}

func (c *admissionClosure) ownerClaimsFile(
	owner *RootCoveringOwner, root, coordinate string, id manifest.NamedResource,
) bool {
	claim := c.ownerClaims[owner.Object]
	if claim == nil || claim.owner.Input != owner.Input || claim.owner.Path != owner.Path || claim.root != root {
		index := c.facts.SelectionIndex()
		input, ok := owner.claimInput(index, root)
		if !ok {
			return claimContains(index, coordinate, id, owner)
		}
		claim = &ownerClaim{owner: *owner, root: root, match: index.ClaimMatcher(&input)}
		if c.ownerClaims == nil {
			c.ownerClaims = make(ownerClaimCache)
		}
		c.ownerClaims[owner.Object] = claim
	}
	return claim.match(coordinate, owner.Input.ClaimSource(owner.Source), id)
}

func (c *admissionClosure) prospectiveOwner(object manifest.BaseManifest) RootCoveringOwner {
	if claim := c.ownerClaims[object]; claim != nil && c.boundSource(claim.owner.Source).Input == claim.owner.Input {
		return claim.owner
	}
	return rootOwnerFact(object, c.rootReader())
}

func (c *admissionClosure) collectOwners() {
	if c.ownersKnown {
		return
	}
	if c.ownerCandidates == nil {
		c.ownerCandidates = []RootCoveringOwner{}
	}
	var prospective map[manifest.NamedResource]bool
	include := func(id manifest.NamedResource, productions []manifest.Production) {
		if id.KindInfo().Structural && slices.ContainsFunc(productions, func(p manifest.Production) bool {
			return p.Owner != (manifest.NamedResource{}) && p.Owner != id
		}) {
			if prospective == nil {
				prospective = make(map[manifest.NamedResource]bool)
			}
			id.Namespace = ""
			prospective[id] = true
		}
	}
	for source := range c.proposal.Request.Changes.Sources() {
		delta, _, _ := c.proposal.Request.Changes.ForSource(source)
		for id, input := range comparisonInputs(delta, c.comparisonSlot(manifest.NamedResource{})) {
			include(id, input.Productions)
		}
	}
	for _, records := range c.accepted {
		for id := range records {
			include(id, records[id].Productions)
		}
	}
	c.ownerCandidates = appendRootOwnerCandidates(
		c.ownerCandidates,
		c.rootReader(),
		c.facts.SelectionIndex(),
		prospective,
	)
	c.ownersKnown = true
}

func (c *admissionClosure) captureRootApplication(facts *RootEvidence, object manifest.BaseManifest) {
	application, valid := manifest.ApplicationFor(object)
	if !valid {
		return
	}
	facts.Scope.Application = true
	facts.Scope.ApplicationSource, facts.Scope.ApplicationPath = application.Source, application.Path
	location := c.boundSource(application.Source)
	bootstrap := store.BootstrapInput(
		location.ConfiguredInput, func(id manifest.NamedResource, _ store.ArtifactRead) store.Artifact {
			return c.boundSource(id).Input
		},
	)
	facts.Scope.ApplicationFacts = location.Input.ApplicationFacts(
		c.context.Root, bootstrap.OriginPath(c.context.EntryPath), application.Path,
	)
}
