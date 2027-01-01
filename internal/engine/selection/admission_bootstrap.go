package selection

import (
	"iter"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type bootstrapInputTarget struct {
	id, parent manifest.NamedResource
}

// A bootstrap lookup can enumerate every structural owner. Only resolve it when
// independence can change the declaration's admission.
func (c *admissionClosure) independentDeclaration(id manifest.NamedResource, evidence *declarationEvidence) bool {
	if !evidence.independent && !evidence.bootstrapChecked {
		evidence.independent = c.bootstrapPrerequisite(id)
		evidence.bootstrapChecked = true
	}
	return evidence.independent
}

func (c *admissionClosure) bootstrapPrerequisite(
	id manifest.NamedResource,
) bool {
	record := c.record(id)
	if !HasPhysicalDeclaration(record.Path, record.Builder) || !c.directBootstrap(id) {
		return false
	}
	target := bootstrapInputTarget{id: id, parent: record.Parent}
	required := func(object manifest.BaseManifest) bool {
		owner := RootCoveringOwner{Object: object}
		if object != nil {
			owner.Identity = object.Named()
			if owner.Identity != record.Parent {
				owner = c.prospectiveOwner(object)
			}
		}
		return c.bootstrapInputRequired(&owner, &target)
	}
	if required(c.object(record.Parent)) || c.incoming(id).Obj != nil && required(c.incoming(id).Obj) {
		return true
	}
	owners := c.capturedRoot(id).Scope.Owners
	for i := range owners {
		owner := &owners[i]
		if required(c.objects.GetDeclaration(owner.Identity)) {
			return true
		}
	}
	return c.fullBootstrapInputRequired(&target)
}

func (c *admissionClosure) directBootstrap(id manifest.NamedResource) bool {
	occurrence, found := c.occurrence(id)
	input, _ := c.objects.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	if !found || input == nil {
		return false
	}
	origin := occurrence.Declaration.Source
	matchesPath := input.LocalPath == origin || input.OriginPath(input.LocalPath) == origin
	return matchesPath && c.objects.SourceAdmission(id, manifest.BootstrapSourceID)
}

func (c *admissionClosure) bootstrapInputRequired(
	owner *RootCoveringOwner, target *bootstrapInputTarget,
) bool {
	for ref := range bootstrapReferences(owner.Object) {
		if ref == target.id {
			return c.bootstrapOwnerCoversInput(owner, target, targetedClaimScope)
		}
		for id, production := range c.bootstrapProducers(ref) {
			if id == target.id && c.bootstrapProductionCurrent(ref, production) {
				return c.bootstrapOwnerCoversInput(owner, target, targetedClaimScope)
			}
		}
	}
	return false
}

func (c *admissionClosure) bootstrapOwnerCoversInput(
	owner *RootCoveringOwner, target *bootstrapInputTarget, scope ownerClaimScope,
) bool {
	return target.parent == owner.Identity || c.coversDeclaration(owner, target.id, scope)
}

func bootstrapReferences(object manifest.BaseManifest) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		for ref := range manifest.References(object, manifest.ReferenceRelations) {
			if (ref.Ordering || ref.ContentInput()) && !yield(ref.NamedResource) {
				return
			}
		}
	}
}

func (c *admissionClosure) bootstrapProducers(
	id manifest.NamedResource,
) iter.Seq2[manifest.NamedResource, *manifest.Production] {
	return func(yield func(manifest.NamedResource, *manifest.Production) bool) {
		productions := c.productions(id)
		if len(productions) == 0 {
			record, _ := c.indexedRecord(id)
			if len(record.Productions) == 0 && record.Parent.Name != "" {
				yield(record.Parent, nil)
			}
			return
		}
		for i := range productions {
			production := &productions[i]
			materializer := production.Materializer(id)
			if materializer.Name != "" && materializer != id && !yield(materializer, production) {
				return
			}
			if declaration := production.Declaration; declaration.Name != "" && declaration != materializer &&
				declaration != id && !yield(declaration, production) {
				return
			}
		}
	}
}

func (c *admissionClosure) bootstrapProductionCurrent(id manifest.NamedResource, production *manifest.Production) bool {
	if production == nil {
		return true
	}
	location := c.boundSource(production.Source)
	if location.Pinned || location.External || escapedPath(production.File) {
		return false
	}
	if c.incoming(id).Obj != nil {
		return true
	}
	return c.producerInventoryAllows(id, production.Materializer(id))
}

type bootstrapReaders struct {
	direct []*RootCoveringOwner
	via    []bootstrapProducer
}

type bootstrapProducer struct {
	ref        manifest.NamedResource
	production *manifest.Production
}

func (c *admissionClosure) indexBootstrapReaders() {
	c.collectOwners()
	c.bootstrapOwners = make(map[manifest.NamedResource]bootstrapReaders)
	for i := range c.ownerCandidates {
		owner := &c.ownerCandidates[i]
		if owner.Object == nil || !manifest.KindOf(owner.Object).Structural {
			continue
		}
		for ref := range bootstrapReferences(owner.Object) {
			readers := c.bootstrapOwners[ref]
			readers.direct = append(readers.direct, owner)
			c.bootstrapOwners[ref] = readers
			if len(readers.direct) > 1 {
				continue
			}
			for id, production := range c.bootstrapProducers(ref) {
				indirect := c.bootstrapOwners[id]
				indirect.via = append(indirect.via, bootstrapProducer{ref: ref, production: production})
				c.bootstrapOwners[id] = indirect
			}
		}
	}
}

func (c *admissionClosure) fullBootstrapInputRequired(target *bootstrapInputTarget) bool {
	if c.bootstrapOwners == nil {
		c.indexBootstrapReaders()
	}
	// Publication authority MUST be read for this target after the input lookup.
	required := func(owners []*RootCoveringOwner) bool {
		for _, owner := range owners {
			if c.bootstrapOwnerCoversInput(owner, target, fullClaimScope) &&
				slices.ContainsFunc(c.productions(owner.Identity), func(p manifest.Production) bool {
					return p.Owner != (manifest.NamedResource{}) && p.Owner != owner.Identity
				}) {
				return true
			}
		}
		return false
	}
	readers := c.bootstrapOwners[target.id]
	if required(readers.direct) {
		return true
	}
	for _, producer := range readers.via {
		if c.bootstrapProductionCurrent(producer.ref, producer.production) &&
			required(c.bootstrapOwners[producer.ref].direct) {
			return true
		}
	}
	return false
}
