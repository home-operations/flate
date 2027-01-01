package selection

import (
	"context"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/pkg/manifest"
)

func (c *admissionClosure) qualifyPossibleContentReaders(ctx context.Context, edges []admissionStartEdge) error {
	changes := c.proposal.Request.Changes
	if !c.session.request.Changed || changes == nil {
		return nil
	}
	var candidates []manifest.NamedResource
	collected := false
	inputs := func() []manifest.NamedResource {
		if !collected {
			candidates, collected = c.packageInputs(edges), true
		}
		return candidates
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
			if err := c.qualifyGeneratedReaders(ctx, &facts, inputs); err != nil {
				return err
			}
		} else if possibleContentReader(id, facts.TemplateInputs, inputs) {
			c.add(id, admissionRole{needed: true, ordinary: true})
		}
	}
	return nil
}

func (c *admissionClosure) qualifyGeneratedReaders(
	ctx context.Context, facts *OccurrenceFacts, inputs func() []manifest.NamedResource,
) error {
	source, _, applies := facts.SourcePath()
	if !applies || !source.KindInfo().SourceArtifact || facts.Policy == nil || facts.Policy.Remote {
		return nil
	}
	bound := c.boundSource(source)
	// An unindexed release can enter the requested scope only through its generated package.
	inScope := func() bool {
		return !c.matchesChangedScope(facts.Identity) &&
			slices.ContainsFunc(c.session.request.Roots, func(target manifest.NamedResource) bool {
				return target.Name == "" && target.KindInfo().Render && facts.Policy.MatchesNamespace(target)
			})
	}
	if !bound.generated() {
		if c.proposal.Request.construction && bound.Declaration == nil && bound.Input == nil && inScope() {
			c.add(source, admissionRole{needed: true, ordinary: true})
		}
		return nil
	}
	candidates := inputs()
	if inScope() {
		state := c.states[facts.Identity]
		if state.changed || !bound.Input.Available() {
			c.requireDeclarationParent(facts.Identity, false)
		} else if c.proposal.Request.construction && !state.affectedKnown {
			c.initialSourceChanged(source)
		}
	}
	return c.qualifyPackageInputs(ctx, facts, bound, candidates)
}

// A package can publish a required source in another namespace. Inspect each
// generated package once for all newly reached inputs before scheduling its owner.
func (c *admissionClosure) qualifySourceInputs(ctx context.Context, inputs []manifest.NamedResource) error {
	candidates := c.materializerCandidates(false)[0]
	filter := EntryFilter{Inputs: slices.Clip(inputs)}
	for _, facts := range candidates {
		if !facts.Identity.KindInfo().Structural || !facts.HasPath || !facts.Source.KindInfo().SourceArtifact ||
			facts.Policy == nil || facts.Policy.Remote || c.role(facts.Identity).ordinary {
			continue
		}
		bound := c.boundSource(facts.Source)
		if !bound.Input.Available() {
			// A direct copy can rule out competing declarations before its generator runs.
			if c.session.request.Changed || bound.generated() && !c.mayProduceRunnable(facts.Identity, facts) {
				continue
			}
			filter.Inputs = append(filter.Inputs, facts.Source)
		} else if bound.generated() {
			if err := c.qualifyPackageInputs(ctx, facts, bound, inputs); err != nil {
				return err
			}
		}
	}
	for _, facts := range candidates {
		if c.canProduceSource(facts, &filter) {
			c.demandMaterialization(facts.Identity)
		}
	}
	return nil
}

func (c *admissionClosure) canProduceSource(facts *OccurrenceFacts, filter *EntryFilter) bool {
	if facts.Identity.KindInfo().Structural || len(facts.Targets) == 0 && !facts.NeedsCandidates ||
		!filter.producesSource(facts.EffectiveObject()) {
		return false
	}
	if !c.session.request.Changed {
		return true
	}
	// Another generated package can still supply an unindexed input during comparison.
	owner := facts.Identity
	for ref := range c.references(owner, c.object(owner)) {
		if requiredSourceInput(&ref) && !c.states[ref.NamedResource].listed {
			return false
		}
	}
	return true
}

func (c *admissionClosure) qualifyPackageInputs(
	ctx context.Context, facts *OccurrenceFacts, bound *SourceFacts, inputs []manifest.NamedResource,
) error {
	// An unchanged copy can read changed data or declare the winning producer of a requested source.
	producer := slices.ContainsFunc(inputs, func(input manifest.NamedResource) bool {
		return input.KindInfo().SourceArtifact && LookupPackageMatches(input, facts.Policy, facts.Source, facts.HasPath)
	}) && c.mayProduceRunnable(facts.Identity, facts)
	reader := slices.ContainsFunc(inputs, func(input manifest.NamedResource) bool {
		return !input.KindInfo().SourceArtifact && facts.Policy.MatchesNamespace(input)
	}) && c.matchesChangedScope(facts.Identity)
	if !producer && !reader {
		return nil
	}
	// After construction an unpublished reader still needs admission to reach its declaration parent.
	if !bound.Input.Available() && (c.proposal.Request.construction || c.object(facts.Identity) != nil) {
		if producer {
			c.add(facts.Source, admissionRole{needed: true, ordinary: true})
		}
		for owner := range c.generatedSourceOwners(facts.Source) {
			c.demandMaterialization(owner)
		}
		return nil
	}
	filter := facts.inputFilter(inputs, producer, reader)
	if !producer || !filter.Empty() {
		proof := dataPackage{input: bound.Input, dir: ".", path: facts.Path}
		possible, err := c.packageFrontier(ctx, proof, filter)
		if err != nil || !possible {
			return err
		}
	}
	if producer {
		c.demandMaterialization(facts.Identity)
	}
	if reader {
		c.add(facts.Identity, admissionRole{needed: true, ordinary: true})
	}
	return nil
}

func (f *EntryFilter) producesSource(obj manifest.BaseManifest) bool {
	if obj == nil {
		return false
	}
	outputs := manifest.ProducerTargets(obj, f.Inputs...)
	for _, input := range f.Inputs {
		if !input.KindInfo().SourceArtifact {
			continue
		}
		if matchesMaterializerIdentity(input, obj.Named()) || matchesDeclaredTarget(input, outputs) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) pendingSourceInputs(edges []admissionStartEdge) []manifest.NamedResource {
	inputs := []manifest.NamedResource{}
	for source := range c.states {
		if !source.KindInfo().SourceArtifact {
			continue
		}
		state := c.states[source]
		if state.role.ordinary || c.hasInitialConsumer(state.consumer, edges, true) {
			inputs = append(inputs, source)
		}
	}
	slices.SortFunc(inputs, manifest.NamedResource.Compare)
	return inputs
}

func (c *admissionClosure) publishesNeededSource(
	id manifest.NamedResource, edges []admissionStartEdge, inScope bool, filter *EntryFilter,
) bool {
	if kind := id.KindInfo(); !kind.Runnable || kind.Render || kind.IsSource() {
		return false
	}
	occurrence, _ := c.occurrenceFacts(id)
	// A published generator's targets can differ from its declaration after a patch.
	if current := c.objects.GetObject(id); current != nil && current != occurrence.Catalog {
		occurrence = c.facts.ProducerFacts(current).Occurrence
	}
	changed := c.states[id].changed
	if occurrence.NeedsCandidates {
		if changed && inScope {
			return true
		}
		if filter.Inputs == nil {
			filter.Inputs = c.pendingSourceInputs(edges)
		}
		if filter.producesSource(occurrence.EffectiveObject()) {
			return true
		}
	}
	for _, target := range occurrence.Targets {
		source := manifest.Resolve(target.NamedResource, "", id.Namespace)
		if !source.KindInfo().SourceArtifact {
			continue
		}
		input := c.states[source]
		if input.role.ordinary || changed && (inScope || c.hasInitialConsumer(input.consumer, edges, true)) {
			return true
		}
	}
	return false
}

// An outer transformation can introduce or rename a reference after the census.
func canFilterInputs(owner *manifest.Kustomization) bool {
	return owner != nil && len(owner.Patches) == 0 && len(owner.Components) == 0 &&
		owner.PostBuild == nil && owner.TargetNamespace == ""
}

func (o *OccurrenceFacts) inputFilter(inputs []manifest.NamedResource, producer, reader bool) EntryFilter {
	if !canFilterInputs(o.Structural) {
		// Namespace and substitution can change references. Only a search for
		// a competing source can rule out the package by resource kind.
		if producer && !reader && o.Structural != nil && len(o.Structural.Patches) == 0 &&
			!manifest.HasEnvsubstReference(o.Path) {
			return EntryFilter{SourceOwner: o.Structural, Inputs: inputs}
		}
		return EntryFilter{}
	}
	filter := EntryFilter{Inputs: inputs}
	if producer {
		filter.Projected = filter.producesSource
	}
	return filter
}

// PossibleReader must preserve opaque producers, but a concrete source-only declaration has explicit inputs.
func (f *EntryFilter) PossibleReader(
	id manifest.NamedResource,
	version string,
	references []manifest.NamedResource,
	obj manifest.BaseManifest,
) bool {
	kind := id.KindInfo()
	if f.SourceOwner != nil &&
		(id.Kind == "" || manifest.HasEnvsubstReference(version) || manifest.HasEnvsubstReference(id.Kind) || id.CanDeclareGeneratedEntry()) {
		return true
	}
	if !kind.SourceOnly {
		if owner := f.SourceOwner; owner != nil && owner.PostBuild == nil && len(owner.Components) == 0 &&
			owner.TargetNamespace != "" && manifest.ProducerNeedsCandidates(obj) {
			return f.producesSource(obj.WithNamespace(owner.TargetNamespace))
		}
		return f.SourceOwner == nil || kind.Runnable
	}
	for _, ref := range references {
		for _, input := range f.Inputs {
			if possibleOperand(ref.Kind, input.Kind) && possibleOperand(ref.Name, input.Name) &&
				(f.SourceOwner != nil || id.Namespace == "" || possibleOperand(ref.Namespace, input.Namespace)) {
				return true
			}
		}
	}
	return false
}

// An unchanged source can still have an undiscovered competing producer.
func (c *admissionClosure) packageInputs(edges []admissionStartEdge) []manifest.NamedResource {
	content := func(id manifest.NamedResource) bool {
		kind := id.KindInfo()
		return kind.Data || kind.TypedLabels && !kind.Runnable
	}
	var candidates []manifest.NamedResource
	for id := range c.states {
		state := c.states[id]
		if state.listed && state.changed && content(id) {
			candidates = append(candidates, id)
			continue
		}
		if !c.proposal.Request.construction || !id.KindInfo().SourceArtifact ||
			!c.hasInitialConsumer(state.consumer, edges, true) {
			continue
		}
		bound := c.boundSource(id)
		if bound.generated() || bound.Declaration == nil && bound.Input == nil {
			candidates = append(candidates, id)
			c.includeSourceInputs(id)
		}
	}
	//nolint:intrange // A generator can append its own inputs to the queue.
	for i := 0; i < len(c.sourceInputs); i++ {
		c.includeSourceInputs(c.sourceInputs[i])
	}
	slices.SortFunc(c.sourceInputs, manifest.NamedResource.Compare)
	for source := range c.proposal.Request.Changes.Sources() {
		delta, _, _ := c.delta(source)
		for id := range delta.Inputs(manifest.NamedResource{}) {
			if content(id) {
				candidates = append(candidates, id)
			}
		}
	}
	slices.SortFunc(candidates, manifest.NamedResource.Compare)
	return candidates
}

func (c *admissionClosure) includeSourceInputs(source manifest.NamedResource) {
	productions := c.productions(source)
	for i := range productions {
		owner := productions[i].Declaration
		if !change.GeneratedMaterializer(owner, source) {
			continue
		}
		for ref := range c.references(owner, c.object(owner)) {
			if requiredSourceInput(&ref) {
				c.queueSourceInput(ref.NamedResource)
			}
		}
	}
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
