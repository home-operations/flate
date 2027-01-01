package discovery

import (
	"cmp"
	"context"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type syncSource struct {
	source, application     manifest.BaseManifest
	owner                   manifest.NamedResource
	occurrence              selection.OccurrenceID
	predicted               bool
	installerUsesSyncSource bool
}

func (s *syncSource) equal(other *syncSource) bool {
	return s == other || s != nil && other != nil && *s == *other
}

func (s *syncSource) emitted() bool {
	return s != nil && s.owner != (manifest.NamedResource{})
}

func currentSyncDeclarations(
	source, application manifest.BaseManifest, declaration func(manifest.NamedResource) manifest.BaseManifest,
) bool {
	return declaration(source.Named()) == source && declaration(application.Named()) == application
}

// Reference resolution needs the resolved source even when the occurrence cannot run.
func runnableApplication(
	object manifest.BaseManifest, occurrence *selection.OccurrenceFacts,
) (manifest.EntryApplication, bool) {
	runnable := manifest.KindOf(object).Runnable
	if occurrence != nil {
		application, valid := occurrence.EntryApplication()
		return application, valid && runnable
	}
	if !runnable {
		return manifest.EntryApplication{}, false
	}
	return manifest.ApplicationFor(object)
}

func generationSource(application *manifest.EntryApplication, children []store.Child) *store.Child {
	for i := range children {
		child := &children[i]
		if manifest.KindOf(child.Obj).IsSource() && child.Obj.Named() == application.Source {
			return child
		}
	}
	return nil
}

func (w *qualificationWalk) captureConstructed(
	ctx context.Context, evidence *applicationEvidence, id manifest.NamedResource,
) (bool, error) {
	if evidence.builtRoot == "" || w.q.session == nil || manifest.KindOf(evidence.object).Structural {
		return true, nil
	}
	w.reads.RequireQualification(id)
	return w.admitConstructed(ctx, evidence)
}

func (w *qualificationWalk) visitGeneration(ctx context.Context, evidence *applicationEvidence) (bool, error) {
	if _, applies := manifest.ApplicationFor(evidence.object); !applies {
		return false, nil
	}
	if evidence.owner != (manifest.NamedResource{}) {
		if evidence.builtRoot != "" && !evidence.owner.ReportHidden() {
			w.await(evidence, evidence.owner)
		}
		if evidence.builtRoot == "" || !evidence.owner.ReportHidden() {
			return false, nil
		}
	}
	if w.reads.Policy(evidence.object.Named()).Supplied() {
		matched, err := w.readApplication(ctx, w.reads, evidence)
		if matched {
			w.q.recordMatch(evidence)
		}
		return matched, err
	}
	output, err := w.admission.prepareGeneration(evidence.object, w.reads.WorkScope())
	if evidence.private {
		if canceled := ctx.Err(); canceled != nil || err != nil {
			return false, canceled
		}
	}
	if err != nil {
		return false, err
	}
	for i := range output.Children {
		child := &output.Children[i]
		if _, applies := runnableApplication(child.Obj, nil); applies {
			return w.visitSyncRoot(ctx, evidence, &output, i)
		}
	}
	return false, nil
}

func (w *qualificationWalk) visitSyncRoot(
	ctx context.Context, evidence *applicationEvidence, output *store.ChildDocuments, root int,
) (bool, error) {
	child := &output.Children[root]
	application, _ := runnableApplication(child.Obj, nil)
	generated := &applicationEvidence{
		object: child.Obj, document: child.Doc, owner: evidence.owner, declaration: evidence.object.Named(),
		builtRoot: evidence.builtRoot, child: child, root: cmp.Or(evidence.root, w.q.root),
		visibleGeneration: child.VisibleGeneration, private: evidence.private,
	}
	current := w.reads.GetDeclaration(child.Obj.Named())
	if manifest.Equal(current, child.Obj) {
		generated.object = current
	}
	source := generationSource(&application, output.Children)
	if source != nil {
		generated.generatedSource = source.Obj
		occurrence := w.admission.syncOccurrence(evidence.object.Named(), w.reads)
		declared := w.reads.GetDeclaration(evidence.object.Named()) == evidence.object
		if w.admission.syncInScope(&application, &occurrence, declared) {
			generated.source.sync = &syncSource{
				source: source.Obj, application: child.Obj, occurrence: occurrence.Declaration,
			}
		}
	}
	if reused, pending := w.matchReceipt(ctx, generated, nil); reused || pending {
		return reused, nil
	}
	eligible, err := w.readApplication(ctx, w.reads, generated)
	if err != nil {
		return false, err
	}
	if !eligible {
		if generated.private || w.store.GetDeclaration(generated.object.Named()) == nil {
			return false, nil
		}
		return w.continueRoute(ctx, generated)
	}
	if current, err := w.captureSyncGeneration(ctx, evidence, output, root); err != nil || !current {
		return false, err
	}
	w.q.recordMatch(generated)
	return true, nil
}

func (w *qualificationWalk) captureSyncGeneration(
	ctx context.Context, evidence *applicationEvidence, output *store.ChildDocuments, root int,
) (bool, error) {
	if w.q.session == nil {
		return true, nil
	}
	source := manifest.BootstrapSourceID
	if owner := w.reads.GetDeclaration(evidence.owner); owner != nil {
		if id, _, applies := owner.SourcePath(); applies {
			source = id
		}
	}
	generation := slices.Clone(output.Children)
	for i := range generation {
		generation[i].Productions = []manifest.Production{{
			Owner: evidence.owner, Declaration: evidence.object.Named(), Source: source,
		}}
	}
	application, _ := runnableApplication(generation[root].Obj, nil)
	generation[root].Entry = &application
	committed, err := w.commit(ctx, &selection.PrepareRequest{
		Generation: generation, Reads: w.reads, Invocation: true,
	})
	if err != nil {
		return false, err
	}
	if !committed || !w.reads.Valid() {
		w.q.changed = w.q.changed || !w.reads.Valid()
		w.q.pending = true
		return false, nil
	}
	return true, nil
}

func (p *entryPlanner) scopeGeneration(
	occurrence *selection.OccurrenceFacts, object manifest.BaseManifest,
) ([]selection.OccurrenceFacts, error) {
	object = loader.ProjectedSyncDeclaration(occurrence, object)
	output, err := p.session.admission().prepareGeneration(object, p.session.cfg.Work.Source(occurrence.Identity))
	if err != nil {
		return nil, err
	}
	return p.preparedOccurrences(p.inputs[occurrence.Declaration.Source], occurrence.Declaration, output.Children), nil
}

func (p *entryPlanner) preparedOccurrences(
	input *store.SourceArtifact,
	declaration selection.OccurrenceID,
	children []store.Child,
) []selection.OccurrenceFacts {
	facts := make([]selection.OccurrenceFacts, 0, len(children))
	for i := range children {
		child := &children[i]
		occurrence := p.session.loader.ProducerFacts(child.Obj).Occurrence
		occurrence.Declaration, occurrence.Mounted = declaration, input
		key := objectKey(&occurrence, input)
		if p.objects == nil {
			p.objects = map[occurrenceKey]store.Child{}
		}
		p.objects[key] = *child
		facts = append(facts, occurrence)
	}
	return facts
}

func (a *Admission) classifyEmittedSource(
	id manifest.NamedResource, candidate, previous *entryResolution, reads *store.ReadSet,
) bool {
	owner := a.emittedSourceOwner(id, candidate, previous)
	if owner == (manifest.NamedResource{}) {
		return false
	}
	getDeclaration := a.store.GetDeclaration
	if reads != nil {
		getDeclaration = reads.GetDeclaration
	}
	// Capture the pair's declarations. The source can supply the producer's input, so
	// it MUST NOT subscribe to the producer's entire output.
	output, _ := a.store.GetArtifact(owner, store.ArtifactContent).(*store.Emission)
	priorOwned := previous.sync.emitted() && previous.sync.owner == owner
	if output == nil || !output.Complete {
		if priorOwned {
			candidate.provider, candidate.entry = store.ProviderGenerator, false
			return true
		}
		output = a.keepCheckout(id, owner, candidate, reads)
		if output == nil {
			return false
		}
	}
	// The checkout can invalidate the producer's reads without changing either declaration.
	// Both declarations MUST still belong to the complete inventory.
	for i := range output.Children {
		child := &output.Children[i]
		application, applies := runnableApplication(child.Obj, nil)
		if !applies || !child.VisibleGeneration || application.Source != id {
			continue
		}
		source := generationSource(&application, output.Children)
		if source == nil || !source.VisibleGeneration || source.Obj != candidate.object ||
			!currentSyncDeclarations(source.Obj, child.Obj, getDeclaration) {
			continue
		}
		occurrence := a.syncOccurrence(owner, reads)
		if !a.syncInScope(&application, &occurrence, true) {
			continue
		}
		candidate.sync = &syncSource{
			source: source.Obj, application: child.Obj, owner: owner, occurrence: occurrence.Declaration,
		}
		candidate.entry = true
		return false
	}
	if priorOwned &&
		!slices.ContainsFunc(output.Children, func(child store.Child) bool { return child.Obj == candidate.object }) {
		candidate.object, candidate.provider, candidate.entry = nil, store.ProviderAbsent, false
		return true
	}
	return false
}

func (a *Admission) emittedSourceOwner(
	id manifest.NamedResource, candidate, previous *entryResolution,
) manifest.NamedResource {
	owner := a.store.EmissionOwner(id)
	if owner == (manifest.NamedResource{}) && previous.sync.emitted() && previous.sameDeclaration(candidate) {
		return previous.sync.owner
	}
	return owner
}

// A producer that is republishing MUST NOT turn its checkout into a remote source.
func (a *Admission) keepCheckout(
	id, owner manifest.NamedResource, candidate *entryResolution, reads *store.ReadSet,
) *store.Emission {
	current, _ := a.store.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	if !current.WorkingTree() {
		return nil
	}
	// DeclarationProducers subscribes to the producer. It MUST precede the read, or an
	// output that completes between them never reclassifies the source.
	if reads != nil {
		reads.DeclarationProducers(id)
	}
	output, _ := a.store.GetArtifact(owner, store.ArtifactContent).(*store.Emission)
	if output == nil || !output.Complete {
		candidate.provisional = true
		return nil
	}
	return output
}

func (a *Admission) syncOccurrence(id manifest.NamedResource, reads *store.ReadSet) selection.OccurrenceFacts {
	if a.loader != nil {
		return a.loader.RootEvidence(id, reads).Occurrence
	}
	return selection.OccurrenceFacts{}
}

// An exact application origin requires observed authority. A projected pair needs its declaration in scope.
func (a *Admission) syncInScope(
	application *manifest.EntryApplication, occurrence *selection.OccurrenceFacts, observed bool,
) bool {
	entry := a.input.OriginPath(a.path)
	facts := a.input.ApplicationFacts("", entry, application.Path)
	if observed && facts.SameEntryOrigin {
		return true
	}
	if facts.Origin() == "" {
		return false
	}
	return occurrence != nil && occurrence.Declaration.File != "" &&
		containsDeclaration(entry, &occurrence.Declaration, occurrence.Mounted, a.input)
}

func (d *Session) releasePaths(paths []selection.OccurrenceFacts) {
	clear(paths)
	d.pathScratch = paths[:0]
}

func (d *Session) addPathSources(groups map[manifest.NamedResource]*entrySourceGroup, allowMissing bool) error {
	paths := d.loader.PathObjects(d.pathScratch)
	defer d.releasePaths(paths)
	for i := range paths {
		child := &paths[i]
		if child.RequiresBuild {
			continue
		}
		object := child.EffectiveObject()
		if !child.Identity.KindInfo().Runnable {
			if err := d.addGenerationSources(groups, object, child); err != nil {
				return err
			}
			continue
		}

		if err := d.addPathSource(groups, child, object, allowMissing); err != nil {
			return err
		}
	}
	return nil
}

func (d *Session) addPathSource(
	groups map[manifest.NamedResource]*entrySourceGroup, child *selection.OccurrenceFacts,
	object manifest.BaseManifest, allowMissing bool,
) error {
	if application, runnable := runnableApplication(object, child); runnable {
		group := entrySourceGroupFor(groups, application.Source)
		if !group.entry {
			reaches, err := d.occurrenceReachesEntry(&application, child, object, group.object)
			if err != nil {
				return err
			}
			group.entry = reaches
		}
	}
	ref, _, _ := child.SourcePath()
	group := groups[ref]
	declared := group != nil && group.object != nil
	if allowMissing || declared || d.cfg.Store.GetObject(ref) != nil {
		reference := sourceReference(object, ref)
		addEntrySource(groups, ref, child.Identity, &reference)
	}
	return nil
}

func (d *Session) addGenerationSources(
	groups map[manifest.NamedResource]*entrySourceGroup, object manifest.BaseManifest,
	occurrence *selection.OccurrenceFacts,
) error {
	admission := d.admission()
	output, err := admission.prepareGeneration(object, d.cfg.Work.Source(object.Named()))
	if err != nil {
		return err
	}
	evidence := selection.CaptureRoot(d.loader.RootEvidence(object.Named(), nil), d.loader.Store, d.loader.Index)
	owner := selection.Root(evidence).Owner
	owned := owner != (manifest.NamedResource{}) && !owner.ReportHidden()
	var declaration *selection.OccurrenceFacts
	if !owned {
		declaration = &evidence.Occurrence
	}
	for i := range output.Children {
		child := &output.Children[i]
		if !manifest.KindOf(child.Obj).IsSource() {
			continue
		}
		id := child.Obj.Named()
		group := entrySourceGroupFor(groups, id)
		if group.object == nil {
			group.object, group.document, group.projected = child.Obj, child.Doc, true
			group.projectedFromParent = owned
		}
		group.required = true
	}
	for i := range output.Children {
		root := &output.Children[i]
		application, valid := runnableApplication(root.Obj, nil)
		if !valid {
			continue
		}
		source := generationSource(&application, output.Children)
		if source == nil {
			continue
		}
		group := groups[application.Source]
		reaches, err := d.occurrenceReachesEntry(&application, occurrence, root.Obj, group.object)
		if err != nil {
			return err
		}
		group.entry = group.entry || reaches
		if group.object == source.Obj && admission.syncInScope(&application, declaration, reaches) {
			group.sync = &syncSource{
				source:      source.Obj,
				application: root.Obj,
				occurrence:  evidence.Occurrence.Declaration,
				installerUsesSyncSource: installerUsesSource(
					&evidence,
					owner,
					application.Source,
					admission.input.LocalPath,
				),
			}
		}
	}
	return nil
}

func installerUsesSource(evidence *selection.RootEvidence, owner, source manifest.NamedResource, checkout string) bool {
	if owner == (manifest.NamedResource{}) || owner.ReportHidden() {
		return evidence.Occurrence.Declaration.Source == checkout
	}
	// The declaration's working-tree location can also be observed through another source.
	return slices.ContainsFunc(evidence.Productions, func(production manifest.Production) bool {
		return production.Owner == owner && production.Source == source
	})
}

func (p *entryPlanner) scopedSyncSource(
	selected *selection.OccurrenceFacts, source manifest.BaseManifest, scope *rootScope, reached bool,
) *syncSource {
	admission := p.session.admission()
	for occurrence := range scope.objects() {
		if occurrence.Declaration != selected.Declaration || occurrence.Mounted != selected.Mounted {
			continue
		}
		root := p.objects[objectKey(occurrence, p.inputs[occurrence.Declaration.Source])]
		application, applies := runnableApplication(root.Obj, nil)
		if !applies || !root.VisibleGeneration || application.Source != source.Named() {
			continue
		}
		inEntry := admission.syncInScope(&application, selected, false)
		seed := scope.seed
		// A bootstrap package outside the entry can only project the entry's own sync.
		byRoute := seed != nil && seed.Source == application.Source &&
			admission.syncInScope(&application, seed, false) &&
			admission.input.MatchesOrigin(admission.path, admission.input.ApplicationOrigin(application.Path))
		if inEntry || byRoute {
			return &syncSource{source: source, application: root.Obj, occurrence: selected.Declaration}
		}
	}
	before := p.session.resolvedSources.snapshot()[source.Named()]
	mounted := selected.Mounted != nil && selected.Mounted == before.artifact
	if reached && mounted && before.object == source {
		return before.sync
	}
	return nil
}

func (p *entryPlanner) rootRequiresPreparation(root *clusterRoot, input *store.SourceArtifact) bool {
	if p.session.cfg.Trees == nil {
		return false
	}
	scope := rootScope{occurrences: root.seeds}
	for i := range root.seeds {
		occurrence := &root.seeds[i]
		if occurrence.RequiresBuild && p.occurrenceRequiresPreparation(occurrence, input, &scope) {
			return true
		}
	}
	return false
}

func (p *entryPlanner) occurrenceRequiresPreparation(
	occurrence *selection.OccurrenceFacts, input *store.SourceArtifact, scope *rootScope,
) bool {
	request := p.session.cfg.Selection
	kind := occurrence.Identity.KindInfo()
	lookupOwner := request.RestrictedPackageLookup() && kind.Structural && !request.Matches(occurrence.Identity)
	path, generated := generatedEntryPath(occurrence)
	if lookupOwner || p.directoryInventory && rootPreparationProducer(kind, generated) {
		if !generated || generatedEntryDirectory(input, path) {
			return true
		}
	}
	application, applies := occurrence.EntryApplication()
	if !applies {
		return false
	}
	target := p.provisionalApplicationTarget(&application, occurrence, input, scope)
	return containsDeclaration(target, &occurrence.Declaration, occurrence.Mounted, input)
}

func rootProducerCount(occurrences []selection.OccurrenceFacts) int {
	count := 0
	for i := range occurrences {
		occurrence := &occurrences[i]
		_, generated := generatedEntryPath(occurrence)
		if rootPreparationProducer(occurrence.Identity.KindInfo(), generated) {
			count++
		}
	}
	return count
}

func rootPreparationProducer(kind manifest.KindInfo, generated bool) bool {
	return kind.Parent || kind.IsSource() || generated
}

func generatedEntryPath(occurrence *selection.OccurrenceFacts) (string, bool) {
	if !occurrence.Identity.CanDeclareGeneratedEntry() {
		return "", false
	}
	_, path, valid := occurrence.SourcePath()
	return path, valid
}

func generatedEntryDirectory(input *store.SourceArtifact, path string) bool {
	name := filepath.ToSlash(filepath.Join(".", manifest.NormalizeClaimBase(path)))
	info, err := fs.Stat(input.FS, name)
	return err == nil && info.IsDir()
}

func (p *entryPlanner) canProjectSync(
	ctx context.Context, occurrence *selection.OccurrenceFacts, boundary string,
) bool {
	if occurrence.RequiresBuild || occurrence.Declaration.File == "" || len(occurrence.TemplateObjects) == 0 {
		return false
	}
	if producer := occurrence.EffectiveObject(); producer != nil && producer.Suspended() {
		return false
	}
	input := p.session.cfg.Input
	if !containsDeclaration(boundary, &occurrence.Declaration, occurrence.Mounted, input) {
		return false
	}
	mount := cmp.Or(occurrence.Mounted, p.inputs[occurrence.Declaration.Source])
	sameCheckout := mount.WorkingTree() && input.MatchesOrigin(input.LocalPath, mount.OriginPath(mount.LocalPath))
	return sameCheckout && !projectionUnavailable(ctx, p.session.loader, occurrence, nil)
}

func (p *entryPlanner) projectedSyncSource(
	ctx context.Context,
	scope *rootScope,
	group *entrySourceGroup,
	producers sourceProducers,
) (*selection.OccurrenceFacts, *syncSource) {
	if len(producers) == 0 {
		return nil, nil
	}
	input := p.session.cfg.Input
	boundary := input.OriginPath(filepath.Join(input.LocalPath, group.rootPath))
	var selected *selection.OccurrenceFacts
	var sync *syncSource
	for _, occurrence := range producers {
		if !p.canProjectSync(ctx, occurrence, boundary) {
			continue
		}
		for _, object := range occurrence.TemplateObjects {
			candidate, pair := p.projectedSyncCandidate(occurrence, object, group.reference.NamedResource, scope.seed)
			if pair == nil {
				continue
			}
			if sync != nil {
				return nil, nil
			}
			selected, sync = candidate, pair
		}
	}
	return selected, sync
}

func (p *entryPlanner) projectedSyncCandidate(
	occurrence *selection.OccurrenceFacts, object manifest.BaseManifest, id manifest.NamedResource,
	seed *selection.OccurrenceFacts,
) (*selection.OccurrenceFacts, *syncSource) {
	if !object.Named().CanDeclareGeneratedEntry() {
		return nil, nil
	}
	application, applies := manifest.ApplicationFor(object)
	if !applies || application.Source != id {
		return nil, nil
	}
	projection := selection.OccurrenceFacts{
		Identity: occurrence.Identity, Declaration: occurrence.Declaration,
		Source: application.Source, Path: application.Path, HasPath: true,
	}
	generated, err := p.scopeGeneration(&projection, object)
	if err != nil {
		return nil, nil
	}
	scope := rootScope{occurrences: generated, seed: seed}
	selected, _ := scope.source(id)
	if selected == nil {
		return nil, nil
	}
	child := p.objects[objectKey(selected, p.inputs[selected.Declaration.Source])]
	if !child.VisibleGeneration {
		return nil, nil
	}
	return selected, p.scopedSyncSource(selected, child.Obj, &scope, false)
}
