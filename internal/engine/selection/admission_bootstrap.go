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
				owner = rootOwnerFact(object, c.rootReader())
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
	for id, input := range c.bootstrapInputs(owner.Object) {
		if id == target.id && c.bootstrapOwnerCoversInput(owner, target, targetedClaimScope, &input) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) bootstrapOwnerCoversInput(
	owner *RootCoveringOwner, target *bootstrapInputTarget, scope ownerClaimScope, input *bootstrapOwnerInput,
) bool {
	if input.production != nil && !c.bootstrapProductionCurrent(input.ref, input.production) {
		return false
	}
	return target.parent == owner.Identity || c.coversDeclaration(owner, target.id, scope)
}

func (c *admissionClosure) bootstrapInputs(
	object manifest.BaseManifest,
) iter.Seq2[manifest.NamedResource, bootstrapOwnerInput] {
	return func(yield func(manifest.NamedResource, bootstrapOwnerInput) bool) {
		for ref := range manifest.References(object, manifest.ReferenceRelations) {
			if !ref.Ordering && !ref.ContentInput() {
				continue
			}
			id := ref.NamedResource
			if !yield(id, bootstrapOwnerInput{}) || !c.yieldBootstrapProducers(id, yield) {
				return
			}
		}
	}
}

func (c *admissionClosure) yieldBootstrapProducers(
	id manifest.NamedResource,
	yield func(manifest.NamedResource, bootstrapOwnerInput) bool,
) bool {
	record := c.record(id)
	productions := c.productions(id)
	if len(productions) == 0 {
		return len(record.Productions) != 0 || record.Parent.Name == "" || yield(record.Parent, bootstrapOwnerInput{})
	}
	for i := range productions {
		production := &productions[i]
		input := bootstrapOwnerInput{ref: id, production: production}
		materializer := production.Materializer(id)
		if materializer.Name != "" && materializer != id && !yield(materializer, input) {
			return false
		}
		if declaration := production.Declaration; declaration.Name != "" && declaration != materializer &&
			declaration != id && !yield(declaration, input) {
			return false
		}
	}
	return true
}

func (c *admissionClosure) bootstrapProductionCurrent(id manifest.NamedResource, production *manifest.Production) bool {
	location := c.boundSource(production.Source)
	if location.Pinned || location.External || escapedPath(production.File) {
		return false
	}
	if c.incoming(id).Obj != nil {
		return true
	}
	return c.producerInventoryAllows(id, production.Materializer(id))
}

type bootstrapOwnerInput struct {
	owner      int
	ref        manifest.NamedResource
	production *manifest.Production
}

func (c *admissionClosure) fullBootstrapInputRequired(target *bootstrapInputTarget) bool {
	if c.bootstrapOwners == nil {
		c.collectOwners()
		c.bootstrapOwners = make(map[manifest.NamedResource][]bootstrapOwnerInput)
		for i := range c.ownerCandidates {
			owner := &c.ownerCandidates[i]
			if owner.Object == nil || !manifest.KindOf(owner.Object).Structural {
				continue
			}
			for target, input := range c.bootstrapInputs(owner.Object) {
				input.owner = i
				c.bootstrapOwners[target] = append(c.bootstrapOwners[target], input)
			}
		}
	}
	// Publication authority MUST be read for this target after the input lookup.
	inputs := c.bootstrapOwners[target.id]
	for i := range inputs {
		input := &inputs[i]
		owner := &c.ownerCandidates[input.owner]
		if c.bootstrapOwnerCoversInput(owner, target, fullClaimScope, input) &&
			slices.ContainsFunc(c.productions(owner.Identity), func(p manifest.Production) bool {
				return p.Owner != (manifest.NamedResource{}) && p.Owner != owner.Identity
			}) {
			return true
		}
	}
	return false
}
