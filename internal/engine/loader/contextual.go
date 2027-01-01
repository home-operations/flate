package loader

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/pkg/manifest"
)

type visitContext struct {
	owner, source manifest.NamedResource
	context       graphContext
	file          string
}

type occurrenceContext struct {
	declaration   occurrenceID
	owner, source manifest.NamedResource
	context       graphContext
	file          string
}

func (c *occurrenceContext) substituted(facts *occurrenceFacts) bool {
	return facts.substituted || manifest.HasEnvsubstReference(c.context.namePrefix) ||
		manifest.HasEnvsubstReference(c.context.nameSuffix)
}

func (l *Loader) contextualDeclaration(file string, authored manifest.NamedResource) bool {
	for key := range l.scopes.contextual {
		occurrence := l.scopes.contextual[key]
		if key.file == file && occurrence.Authored == authored {
			return true
		}
	}
	return false
}

func (l *Loader) contextualParents() map[manifest.NamedResource]manifest.NamedResource {
	var parents map[manifest.NamedResource]manifest.NamedResource
	for key := range l.scopes.contextual {
		occurrence := l.scopes.contextual[key]
		id := occurrence.Identity
		if !id.KindInfo().Parent || occurrence.facts.uncertain {
			continue
		}
		owner, known := parents[id]
		if known && owner != key.owner {
			parents[id] = manifest.NamedResource{}
			continue
		}
		if parents == nil {
			parents = map[manifest.NamedResource]manifest.NamedResource{}
		}
		parents[id] = key.owner
	}
	return parents
}

func (l *Loader) projectOccurrence(
	o *authoredOccurrence,
	visit *graphVisit,
	version string,
) (authoredOccurrence, error) {
	key := occurrenceContext{o.Declaration, visit.owner, visit.source, visit.graphContext, visit.file}
	projected, known := l.scopes.contextual[key]
	cached := projected.facts

	if !known {
		projected = *o
		id, err := l.projectIdentity(o.Authored, visit, version, o.facts.namespaced)
		if err != nil {
			return projected, err
		}
		projected.setIdentity(id)
	}
	uncertain := projected.Identity.Name == "" || identitySubstituted(projected.Identity)
	owned := visit.owner != (manifest.NamedResource{})
	structureChanged := owned && projected.facts.structural != nil &&
		projected.facts.structural.Named() != projected.Identity
	switch {
	case known:
	case uncertain != projected.facts.uncertain, structureChanged:
		facts := *projected.facts
		facts.uncertain = uncertain
		projected.facts = &facts
		if owned && facts.structural != nil && !uncertain {
			previous := l.locations[projected.Identity]
			projected.projectStructure(&previous)
		}
	}
	previous, found := l.locations[projected.Identity]
	sameCensus := found && previous.facts.census != nil && previous.facts.census == projected.facts.census
	inheritedNamespace := ""
	// Namespace prediction MUST survive later visits of the same immutable declaration.
	if sameCensus && previous.facts.structural != nil {
		inheritedNamespace = previous.facts.structural.TargetNamespace
	}
	switch structural := projected.facts.structural; {
	case structural == nil, o.facts.structural == nil:
	default:
		namespace := cmp.Or(structural.TargetNamespace, o.facts.structural.TargetNamespace, inheritedNamespace)
		facts := *projected.facts
		if facts.projectNamespace(namespace) {
			target := *structural
			target.TargetNamespace = facts.policy.Namespace
			facts.structural = &target
			facts.catalog = o.facts.catalog
			projected.facts = new(facts)
		}
	}
	unchanged := sameCensus && sameOccurrenceProjection(&previous, &projected)
	if projected.facts.structural != nil && unchanged &&
		projected.facts.structural != previous.facts.structural &&
		projected.facts.structural.ProjectionCompatible(previous.facts.structural) {
		facts := *projected.facts
		facts.structural = previous.facts.structural
		projected.facts = &facts
	}
	if known && projected.facts != cached {
		l.scopes.contextual[key] = projected
	}
	return projected, nil
}

func (l *Loader) resolveAuthored(ctx context.Context, repoRoot string) error {
	inputs := map[manifest.NamedResource]bool{}
	prediction := map[string]nsResolution{}
	full := false
	for pending := true; pending && ctx.Err() == nil; {
		// Expanded applications MUST retain ordinary discovery of their producers.
		for key := range l.scopes.contextual {
			occurrence := l.scopes.contextual[key]
			if occurrence.hasPath && !occurrence.facts.uncertain && key.substituted(occurrence.facts) {
				inputs[occurrence.Identity] = true
			}
		}
		l.refreshIndexParents(repoRoot)
		resolution := substitutionResolution{loader: l, applicationInputs: inputs, full: full}
		if err := resolution.resolveContextual(ctx); err != nil {
			return err
		}
		// Absent bindings MUST retain discovery of possible input producers.
		previousFull := full
		full = full || resolution.needsInputs
		changed := resolution.contextualChanged || full != previousFull
		for key := range l.scopes.contextual {
			_, present := resolution.contextual[key]
			changed = changed || !present
		}
		l.scopes.contextual = resolution.contextual
		if !changed {
			return nil
		}
		construction := l.compactConstructionRevision()
		l.projectAuthored(repoRoot, prediction)
		if err := l.admit(ctx, repoRoot, prediction); err != nil {
			return err
		}
		pending = full != previousFull || l.compactConstructionRevision() != construction
	}
	return ctx.Err()
}

func (l *Loader) compactConstructionRevision() uint64 {
	if !l.documents.compact {
		return 0
	}
	return l.construction
}

func (p *substitutionResolution) resolveContextual(
	ctx context.Context,
) error {
	l := p.loader
	for i := range l.scopes.contributions {
		contribution := &l.scopes.contributions[i]
		if !contribution.active || contribution.membershipOnly {
			continue
		}
		for j := range contribution.visits {
			visit := contribution.visits[j]
			readable := visit.readable ||
				l.documents.compact && visit.deferDecode && safepath.Contains(visit.root, visit.file)
			if visit.role != kustomizeinput.Resource || visit.document != nil || !readable {
				continue
			}
			visit.owner, visit.source = contribution.owner, contribution.source
			if err := p.resolveVisit(ctx, &visit); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *substitutionResolution) resolveVisit(
	ctx context.Context,
	visit *graphVisit,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := visitContext{visit.owner, visit.source, visit.graphContext, visit.file}
	if p.visited[key] {
		return nil
	}
	reader := p.loader.documents
	if reader.cache[visit.file].objects == nil {
		reader.restore(visit.file)
	}
	if cached := reader.cache[visit.file]; cached.objects != nil && !p.full && !p.applicationInputs[visit.owner] {
		reader.intent = cached.coverage
	}
	var objects []parsedObject
	var err error
	if reader.compact {
		objects, err = reader.censusFile(ctx, visit.file, manifest.ParseDocOptions{})
	} else {
		objects, err = reader.fileObjects(ctx, visit.file, manifest.ParseDocOptions{})
	}
	if err != nil {
		return err
	}
	for i := range objects {
		if err := p.resolveContextualObject(ctx, &objects[i], visit); err != nil {
			return err
		}
	}
	if p.visited == nil {
		p.visited = map[visitContext]bool{}
	}
	p.visited[key] = true
	return nil
}

func (p *substitutionResolution) resolveContextualObject(
	ctx context.Context,
	childValue *parsedObject,
	visit *graphVisit,
) error {
	l := p.loader
	child := *childValue
	if child.fact == nil && child.Obj != nil {
		child, _ = l.authoredOccurrence(visit.file, child.Obj.Named())
	}
	if child.fact == nil || child.outcome.Err != nil {
		return nil //nolint:nilerr // Production finalization MUST report malformed declarations with their resource context.
	}
	o := child.fact
	if !o.indexed() && !o.Identity.CanDeclareGeneratedEntry() {
		return nil
	}
	key := occurrenceContext{o.Declaration, visit.owner, visit.source, visit.graphContext, visit.file}
	structural := l.documents.compact && o.facts.structural != nil
	if !key.substituted(o.facts) && !o.Identity.CanDeclareGeneratedEntry() && !structural {
		return nil
	}
	projected, err := p.resolveOccurrence(ctx, o, visit, child.version)
	if err != nil {
		return err
	}
	hasSubstitutions := key.substituted(projected.facts)
	if !hasSubstitutions && !structural {
		return nil
	}
	structuralEvidence := visit.deferDecode && !hasSubstitutions
	if !structuralEvidence && !projected.facts.uncertain && sameOccurrenceProjection(&projected, o) {
		return nil
	}
	old, known := l.scopes.contextual[key]
	if known && old.facts.census == projected.facts.census && sameOccurrenceProjection(&old, &projected) {
		projected = old
	} else if hasSubstitutions || projected.facts.uncertain || structuralEvidence {
		p.contextualChanged = true
	}
	if p.contextual == nil {
		p.contextual = map[occurrenceContext]authoredOccurrence{}
	}
	p.contextual[key] = projected
	return nil
}

func sameOccurrenceProjection(o, other *authoredOccurrence) bool {
	if o.Identity != other.Identity || o.facts.uncertain != other.facts.uncertain ||
		o.source != other.source {
		return false
	}
	return slices.Equal(o.facts.projection, other.facts.projection)
}

func (l *Loader) retainUnknownOwnerReach() {
	for key := range l.scopes.contextual {
		occurrence := l.scopes.contextual[key]
		if !occurrence.facts.uncertain || key.owner == (manifest.NamedResource{}) || !occurrence.hasPath {
			continue
		}
		l.retainUnknownOccurrenceReach(key.owner, &occurrence)
	}
}

func (l *Loader) retainUnknownOccurrenceReach(ownerID manifest.NamedResource, occurrence *authoredOccurrence) {
	source, path, _ := occurrence.SourcePath()
	if manifest.HasEnvsubstReference(path) {
		path = ""
	}
	owner := l.Index.Records[ownerID]
	if owner.ContentRoots == nil {
		owner.ContentRoots = map[manifest.NamedResource][]string{}
		if known, ok := l.locations[ownerID]; ok {
			ownSource, _, _ := known.SourcePath()
			owner.ContentRoots[ownSource] = known.facts.roots
		}
	}
	if path != "" {
		path = filepath.ToSlash(filepath.Clean(path))
	}
	// A pending substitution comparison can still borrow the original file list.
	paths := append(slices.Clip(owner.ContentRoots[source]), path)
	slices.Sort(paths)
	owner.ContentRoots[source] = slices.Compact(paths)
	owner.StaticOutput = false
	l.Index.Records[ownerID] = owner
}

func (p *substitutionResolution) resolveOccurrence(
	ctx context.Context,
	occurrence *authoredOccurrence,
	visit *graphVisit,
	version string,
) (authoredOccurrence, error) {
	o := *occurrence
	id, err := p.loader.projectIdentity(o.Authored, visit, version, o.facts.namespaced)
	if err != nil {
		return o, err
	}
	unresolvedIdentity := identitySubstituted(id)
	uncertain := id.Name == "" || unresolvedIdentity
	substitute := !o.facts.substituteDisabled && visit.owner != (manifest.NamedResource{}) &&
		(o.facts.substituted || unresolvedIdentity || id.CanDeclareGeneratedEntry())
	if substitute && unresolvedIdentity {
		uncertain = !p.resolveIdentity(ctx, visit.owner, &id)
	}
	o.setIdentity(id)
	substitutedPath := manifest.HasEnvsubstReference(o.path) || identitySubstituted(o.source)
	substitute = substitute && (o.facts.substituted || unresolvedIdentity || substitutedPath)
	if !substitute && (o.facts.structural == nil || o.facts.structural.Named() == id) &&
		uncertain == o.facts.uncertain {
		return o, nil
	}
	facts := *o.facts
	facts.projection = nil
	facts.uncertain = uncertain
	o.facts = &facts
	changed := false
	if substitute {
		facts.substituted = true
		changed = p.resolveScalars(ctx, visit.owner, &o)
	}
	switch err := ctx.Err(); {
	case err != nil:
		return o, err
	case !changed && o.Identity == occurrence.Identity && o.source == occurrence.source &&
		facts.uncertain == occurrence.facts.uncertain:
		o.facts = occurrence.facts
	case facts.structural != nil && !facts.uncertain:
		previous := p.loader.locations[o.Identity]
		o.projectStructure(&previous)
		facts.roots = slices.Collect(manifest.RenderRoots(facts.structural))
	case id.CanDeclareGeneratedEntry() && o.hasPath && o.path == "":
		o.occurrencePath = occurrencePath{}
	}
	return o, nil
}

func (f *occurrenceFacts) projectNamespace(namespace string) bool {
	if namespace == "" || manifest.HasEnvsubstReference(namespace) || namespace == f.policy.Namespace {
		return false
	}
	policy := *f.policy
	policy.Namespace = namespace
	f.policy = &policy
	return true
}

func (o *authoredOccurrence) projectStructure(previous *authoredOccurrence) {
	f, id := o.facts, o.Identity
	structural := *f.structural
	structural.Name, structural.Namespace = id.Name, id.Namespace
	structural.Path = o.path
	if f.policy != nil {
		if f.policy.Namespace == "" {
			f.projectNamespace(structural.TargetNamespace)
		}
		structural.TargetNamespace = f.policy.Namespace
	}
	if structural.SourceRef.Name != "" {
		structural.SourceRef.Name = o.source.Name
		if structural.SourceRef.Namespace != "" {
			structural.SourceRef.Namespace = o.source.Namespace
		}
	}
	// The projection can stay on the stack when the census reuses the prior structure.
	o.source = structural.EffectiveSourceID()
	o.setApplication(&structural, true)
	sameCensus := previous.facts != nil && previous.facts.census != nil && previous.facts.census == f.census
	if sameCensus && sameOccurrenceProjection(previous, o) &&
		structural.ProjectionCompatible(previous.facts.structural) {
		f.structural = previous.facts.structural
	} else {
		f.structural = new(structural)
	}
}

func (p *substitutionResolution) resolveScalars(
	ctx context.Context,
	owner manifest.NamedResource,
	occurrence *authoredOccurrence,
) bool {
	facts := occurrence.facts
	changed := false
	resolve := func(value string) string {
		if !manifest.HasEnvsubstReference(value) {
			return value
		}
		resolved, known := p.resolveValue(ctx, owner, value)
		if known {
			changed = changed || value != resolved
			value = resolved
		}
		facts.projection = append(facts.projection, value)
		return value
	}
	p.resolveIdentity(ctx, owner, &occurrence.source)
	if occurrence.source.Name != "" {
		occurrence.source = manifest.Resolve(occurrence.source, "", occurrence.Identity.Namespace)
	}
	occurrence.path = resolve(occurrence.path)
	facts.roots = projectStrings(facts.roots, resolve)
	facts.labels = projectLabels(facts.labels, resolve)
	if facts.hasImplicitGate {
		facts.implicitGate = projectReference(&facts.implicitGate, resolve)
	}
	facts.refs = projectReferences(facts.refs, resolve)
	facts.reverse = nil
	for i := range facts.refs {
		ref := &facts.refs[i]
		if ref.AffectedInput() {
			facts.reverse = append(facts.reverse, ref.NamedResource)
		}
	}
	facts.targets = projectTargets(facts.targets, resolve)
	facts.authoredTargets = projectTargets(facts.authoredTargets, resolve)
	if facts.structural != nil {
		structural := *facts.structural
		structural.Components = projectStrings(structural.Components, resolve)
		facts.structural = &structural
	}
	if facts.policy != nil && manifest.HasEnvsubstReference(facts.policy.Namespace) {
		policy := *facts.policy
		policy.Namespace = resolve(policy.Namespace)
		facts.policy = &policy
	}
	templatesChanged := p.resolveTemplates(ctx, owner, facts, resolve)
	return changed || templatesChanged
}

func (p *substitutionResolution) resolveTemplates(
	ctx context.Context,
	owner manifest.NamedResource,
	facts *occurrenceFacts,
	resolve func(string) string,
) bool {
	changed := false
	facts.templateInputs = slices.Clone(facts.templateInputs)
	for i := range facts.templateInputs {
		input := &facts.templateInputs[i]
		if identitySubstituted(input.Reader) {
			previous := input.Reader
			p.resolveIdentity(ctx, owner, &input.Reader)
			changed = changed || input.Reader != previous
			facts.projection = append(facts.projection, input.Reader.Name, input.Reader.Namespace)
		}
		input.Reference = projectReference(&input.Reference, resolve)
	}
	facts.templateObjects = slices.Clone(facts.templateObjects)
	for i, object := range facts.templateObjects {
		identity := object.Named()
		if !identitySubstituted(identity) {
			continue
		}
		if p.resolveIdentity(ctx, owner, &identity) && identity != object.Named() {
			changed = true
			facts.templateObjects[i] = manifest.CatalogObject(object, identity)
		}
		facts.projection = append(facts.projection, identity.Name, identity.Namespace)
	}
	return changed
}
