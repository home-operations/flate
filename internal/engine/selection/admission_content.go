package selection

import (
	"context"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/pkg/manifest"
)

func (c *admissionClosure) qualifyPossibleContentReaders(ctx context.Context) error {
	changes := c.proposal.Request.Changes
	if !c.session.request.Changed || changes == nil {
		return nil
	}
	var changed []manifest.NamedResource
	collected := false
	changedInputs := func() []manifest.NamedResource {
		if !collected {
			changed, collected = c.changedContentInputs(), true
		}
		return changed
	}
	for _, identity := range c.identities {
		id := identity.id
		structural := id.KindInfo().Structural
		if c.role(id).ordinary || !structural && (id.Kind != manifest.KindResourceSet || !c.matchesChangedScope(id)) {
			continue
		}
		facts, _ := c.catalogOccurrence(id)
		if incoming := c.incoming(id).Obj; incoming != nil {
			facts = c.facts.ProducerFacts(incoming).Occurrence
		}
		if structural {
			if err := c.qualifyGeneratedReaders(ctx, &facts, changedInputs); err != nil {
				return err
			}
		} else if possibleContentReader(id, facts.TemplateInputs, changedInputs) {
			c.add(id, admissionRole{needed: true, ordinary: true})
		}
	}
	return nil
}

func (c *admissionClosure) qualifyGeneratedReaders(
	ctx context.Context, facts *OccurrenceFacts, changed func() []manifest.NamedResource,
) error {
	source, path, applies := facts.SourcePath()
	if !applies || !source.KindInfo().SourceArtifact || facts.Policy == nil || facts.Policy.Remote {
		return nil
	}
	bound := c.boundSource(source)
	if !bound.generated() {
		return nil
	}
	if !c.matchesChangedScope(facts.Identity) {
		// An unindexed release can enter the requested scope only through its generated package.
		if !slices.ContainsFunc(c.session.request.Roots, func(target manifest.NamedResource) bool {
			return target.Name == "" && target.KindInfo().Render && facts.Policy.MatchesNamespace(target)
		}) {
			return nil
		}
		state := c.states[facts.Identity]
		if state.changed {
			c.requireDeclarationParent(facts.Identity, false)
		} else if c.proposal.Request.construction && !state.affectedKnown {
			c.initialSourceChanged(source)
		}
		return nil
	}
	// An unchanged copy can contain readers of inputs published outside the artifact.
	if !slices.ContainsFunc(changed(), facts.Policy.MatchesNamespace) {
		return nil
	}
	// After construction an unpublished reader still needs admission to reach its declaration parent.
	if !bound.Input.Available() && (c.proposal.Request.construction || c.object(facts.Identity) != nil) {
		for producer := range c.generatedSourceOwners(source) {
			c.demandMaterialization(producer)
		}
		return nil
	}
	possible, err := c.facts.EntryFrontier(ctx, bound.Input, path, facts.inputFilter(changed()))
	if err != nil {
		return err
	}
	if possible {
		c.add(facts.Identity, admissionRole{needed: true, ordinary: true})
	}
	return nil
}

func (o *OccurrenceFacts) inputFilter(changed []manifest.NamedResource) *EntryFilter {
	// An outer transformation can introduce or rename a reference after the census.
	owner := o.Structural
	if owner == nil || len(owner.Patches) != 0 || len(owner.Components) != 0 ||
		owner.PostBuild != nil || owner.TargetNamespace != "" {
		return nil
	}
	return &EntryFilter{Inputs: changed}
}

// PossibleReader must preserve opaque producers, but a concrete source-only declaration has explicit inputs.
func (f *EntryFilter) PossibleReader(id manifest.NamedResource, references []manifest.NamedResource) bool {
	if !id.KindInfo().SourceOnly {
		return true
	}
	for _, ref := range references {
		for _, input := range f.Inputs {
			if ref.Kind == input.Kind && possibleOperand(ref.Name, input.Name) &&
				(id.Namespace == "" || possibleOperand(ref.Namespace, input.Namespace)) {
				return true
			}
		}
	}
	return false
}

func (c *admissionClosure) changedContentInputs() []manifest.NamedResource {
	content := func(id manifest.NamedResource) bool {
		kind := id.KindInfo()
		return kind.Data || kind.TypedLabels && !kind.Runnable
	}
	var changed []manifest.NamedResource
	for _, identity := range c.identities {
		id := identity.id
		if c.states[id].changed && content(id) {
			changed = append(changed, id)
		}
	}
	for source := range c.proposal.Request.Changes.Sources() {
		delta, _, _ := c.delta(source)
		for id := range delta.Inputs(manifest.NamedResource{}) {
			if content(id) {
				changed = append(changed, id)
			}
		}
	}
	return changed
}

func possibleContentReader(
	reader manifest.NamedResource,
	inputs []manifest.TemplateInput,
	changedInputs func() []manifest.NamedResource,
) bool {
	for i := range inputs {
		input := &inputs[i]
		if input.Reader != reader || !input.UnresolvedPath || input.Reference.Use != resourcesetinput.DataUse {
			continue
		}
		changed := changedInputs()
		if len(changed) == 0 {
			return false
		}
		ref := input.Reference.NamedResource
		for _, candidate := range changed {
			if candidate.KindInfo().Data && (ref == (manifest.NamedResource{}) ||
				possibleOperand(ref.Kind, candidate.Kind) && possibleOperand(ref.Namespace, candidate.Namespace) &&
					possibleOperand(ref.Name, candidate.Name)) {
				return true
			}
		}
	}
	return false
}

func possibleOperand(projected, actual string) bool {
	if actual == "" || projected == actual || manifest.HasEnvsubstReference(projected) {
		return true
	}
	prefix, template, dynamic := strings.Cut(projected, "<<")
	if !dynamic {
		return false
	}
	_, suffix, closed := strings.Cut(template, ">>")
	if end := strings.LastIndex(suffix, ">>"); end >= 0 {
		suffix = suffix[end+2:]
	}
	if !closed {
		suffix = ""
	}
	return strings.HasPrefix(actual, prefix) && strings.HasSuffix(actual, suffix)
}

func (c *admissionClosure) qualifyContentReads(owner manifest.NamedResource, references []manifest.Reference) {
	if c.role(owner).dirty || !c.session.request.Changed || !c.matchesChangedScope(owner) {
		return
	}
	for i := range references {
		ref := &references[i]
		id := ref.NamedResource
		if c.reverseInputChanged(owner, id, ref) {
			c.markChanged(owner)
			c.add(owner, admissionRole{needed: true, ordinary: true, dirty: true, selected: c.lookupEligible(owner)})
			return
		}
	}
}
