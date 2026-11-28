package discovery

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type sourceRequest struct {
	sync      *syncSource
	object    manifest.BaseManifest
	reference manifest.Reference
	required  bool
	reads     *store.ReadSet
	work      manifest.WorkScope
	scoped    bool
	producers []occurrenceKey
	entry     bool
	projected bool
}

type entrySourceGroup struct {
	sync                *syncSource
	reference           manifest.Reference
	producers           []occurrenceKey
	object              manifest.BaseManifest
	document            map[string]any
	refs                []manifest.NamedResource
	scoped              bool
	required            bool
	entry               bool
	projected           bool
	projectedFromParent bool
}

func entrySourceGroupFor(
	groups map[manifest.NamedResource]*entrySourceGroup,
	id manifest.NamedResource,
) *entrySourceGroup {
	group := groups[id]
	if group == nil {
		group = &entrySourceGroup{}
		groups[id] = group
	}
	return group
}

func addEntrySource(
	groups map[manifest.NamedResource]*entrySourceGroup,
	id, requester manifest.NamedResource,
	reference *manifest.Reference,
) {
	group := entrySourceGroupFor(groups, id)
	group.required = true
	if reference != nil && (reference.ReadsSourceTree() || reference.RequiresDeclaration) {
		requiresDeclaration := group.reference.RequiresDeclaration || reference.RequiresDeclaration
		group.reference = *reference
		group.reference.RequiresDeclaration = requiresDeclaration
	}
	if requester != (manifest.NamedResource{}) && !slices.Contains(group.refs, requester) {
		group.refs = append(group.refs, requester)
	}
}

func sourceReference(object manifest.BaseManifest, id manifest.NamedResource) manifest.Reference {
	if object != nil {
		for ref := range manifest.References(object, manifest.ReferenceRelations) {
			if ref.BindsSource() && ref.NamedResource == id {
				return ref
			}
		}
	}
	return manifest.Reference{}
}

func (r *sourceRequest) generatedDocument(id manifest.NamedResource, candidate, observed manifest.BaseManifest) bool {
	return r.reads != nil && candidate == observed && r.reads.GeneratedDocument(id)
}

func (a *Admission) classifySource(id manifest.NamedResource, request *sourceRequest) entryResolution {
	previous := a.resolvedSources.snapshot()[id]
	candidate := entryResolution{
		object: request.object, input: a.input, entry: request.entry, producers: request.producers,
	}
	authored := candidate.selectDeclaration(a, id, request, &previous)
	candidate.inheritEntry(&previous, request.scoped)
	if request.sync != nil && request.sync.source == candidate.object {
		candidate.sync = request.sync
	}
	if candidate.synthetic {
		return candidate
	}
	if !request.scoped && candidate.needsEmittedSync(&previous) &&
		a.classifyEmittedSource(id, &candidate, &previous, request.reads) {
		return candidate
	}
	if candidate.projected && !authored && previous.reusesProjection(&candidate) {
		if !request.projected && a.projectedProvider(id, request) == store.ProviderAbsent {
			return entryResolution{input: a.input, producers: previous.producers, provider: store.ProviderAbsent}
		}
		return previous
	}
	// A pending projection MUST have an admitted sync pair or a checkout descriptor.
	pending := candidate.projected && !authored && (request.scoped || len(request.producers) == 0)
	if pending && !candidate.classifyCheckout(id, a.remotes, true) {
		candidate.provider, candidate.entry = a.projectedProvider(id, request), false
		return candidate
	}
	switch {
	case previous.ownsDeclaration(candidate.object), candidate.object == nil:
		return a.classifyMissingSource(id, request, &candidate, &previous)
	case previous.reuseClassification(&candidate, request, a):
		return previous
	}
	if !pending {
		candidate.classifyCheckout(id, a.remotes, false)
	}
	return candidate
}

func (r *entryResolution) needsEmittedSync(previous *entryResolution) bool {
	unbound := r.sync == nil && (!r.entry || previous.sync.emitted())
	return r.projected && !r.entryScoped && unbound
}

type checkoutRole uint8

const (
	checkoutAlias checkoutRole = iota
	checkoutBootstrap
	checkoutDefaultSync
)

func (r *entryResolution) classifyCheckout(id manifest.NamedResource, remotes []string, pending bool) bool {
	r.checkout = checkoutAlias
	if id == manifest.BootstrapSourceID {
		r.checkout = checkoutBootstrap
		if r.synthetic && r.checkoutSubdirectory() == "" {
			r.provider, r.artifact = store.ProviderInput, r.input
			return true
		}
	}
	source, hasDescriptor := r.object.(entrySource)
	// A predicted sync MUST preserve checkout descriptors' own eligibility rules.
	syncEntry := r.sync != nil && (!r.sync.predicted || !hasDescriptor)
	entry := syncEntry || r.entry && (!pending || hasDescriptor)
	if !r.synthetic && !manifest.BootstrapSourceEligible(r.object, entry || r.directory != "", remotes) {
		return false
	}
	r.entry = r.entry || syncEntry
	r.provider = store.ProviderAlias
	if r.checkout == checkoutAlias && r.sync != nil && !r.sync.predicted {
		application := r.sync.application.Named()
		if application.Name == application.Namespace {
			r.checkout = checkoutDefaultSync
		}
	}
	if source != nil {
		_, r.git = source.BootstrapAlias(r.input.LocalPath)
		if r.git.BootstrapPinned() {
			r.provider = store.ProviderCommit
		}
	}
	return true
}

func (r *entryResolution) requiresGitResolution() bool {
	return r.provider == store.ProviderCommit || r.git != nil && r.git.RecurseSubmodules
}

func (a *Admission) projectedProvider(id manifest.NamedResource, request *sourceRequest) store.SourceProvider {
	if provider, known := a.sourceProduction(id, request, a.loaderIndex()); known {
		return provider
	}
	return store.ProviderGenerator
}

func (r *entryResolution) inheritEntry(previous *entryResolution, scoped bool) {
	if scoped || previous.input != r.input {
		return
	}
	// A synthetic alias carries source-specific checkout authority.
	if r.projected && previous.synthetic && previous.provider == store.ProviderAlias &&
		previous.artifact.WorkingTree() {
		r.entry = true
		return
	}
	if !previous.sameDeclaration(r) {
		return
	}
	if previous.sync != nil && !previous.sync.emitted() &&
		(len(r.producers) == 0 || slices.Equal(r.producers, previous.producers)) {
		r.sync, r.entry = previous.sync, r.entry || previous.entry
		if len(r.producers) == 0 {
			r.producers = previous.producers
		}
	}
	if previous.entryScoped {
		r.entryScoped, r.entry = true, previous.entry
		return
	}
	if !r.entry && previous.sync == nil && previous.entry {
		r.entry = !previous.projected || previous.provider != store.ProviderFetch
	}
}

func (r *entryResolution) sameDeclaration(candidate *entryResolution) bool {
	return r.input == candidate.input && r.object == candidate.object
}

func (r *entryResolution) sameCheckout(candidate *entryResolution) bool {
	return r.input == candidate.input && r.directory == candidate.directory
}

func (r *entryResolution) reusesProjection(candidate *entryResolution) bool {
	return r.input == candidate.input && r.artifact != nil &&
		len(r.producers) != 0 && r.sameClassification(candidate)
}

func (r *entryResolution) selectDeclaration(
	a *Admission, id manifest.NamedResource, request *sourceRequest, previous *entryResolution,
) bool {
	var bootstrap manifest.BaseManifest
	if a.resolvedSources != nil {
		bootstrap = a.resolvedSources.bootstrap
	}
	object := r.authoredSource(a, id, request, previous)
	if !a.authoredDeclaration(r.object, previous) {
		r.object = nil
	}
	// An unscoped declaration MUST establish authority before replacing a synthetic binding.
	unscoped := !request.scoped && !request.projected && !r.entry
	r.directory = previous.directory
	r.selectSourceRoot(a, id, request, object)
	challengesSynthetic := previous.synthetic && object == nil && r.object != nil && unscoped
	if challengesSynthetic && !manifest.BootstrapSourceEligible(r.object, r.directory != "", a.remotes) {
		r.object = nil
	}
	// Producer predictions MUST NOT displace the checkout that supplies their construction input.
	undeclared := r.object == nil && object == nil
	if id == manifest.BootstrapSourceID && undeclared && !previous.projected && !request.reference.RequiresDeclaration {
		r.bindCheckout(bootstrap, previous, request.scoped)
		return false
	}
	if request.reads != nil {
		observed := request.reads.GetObject(id)
		if !a.authoredDeclaration(observed, previous) {
			observed = nil
		}
		r.object = cmp.Or(r.object, observed, previous.object)
	}
	switch {
	case !request.scoped && object != nil:
		r.object = object
	case r.object == nil && !request.scoped && a.loader != nil && a.loader.IsFileIndexed(id):
		r.object = a.loader.CatalogObject(id)
	}
	if r.object == nil && !request.scoped && previous.projected {
		r.object = previous.object
	}
	r.projected = r.isProjected(id, request, previous, object)
	return object != nil
}

func (r *entryResolution) bindCheckout(
	bootstrap manifest.BaseManifest, previous *entryResolution, scoped bool,
) {
	if !scoped && previous.sameCheckout(r) && previous.object != nil && !previous.projected {
		*r = *previous
		return
	}
	r.object = bootstrap
	r.synthetic = true
	r.classifyCheckout(manifest.BootstrapSourceID, nil, false)
}

func (r *entryResolution) authoredSource(
	a *Admission, id manifest.NamedResource, request *sourceRequest, previous *entryResolution,
) manifest.BaseManifest {
	object := a.sourceDeclaration(id, request.reads)
	if a.authoredDeclaration(object, previous) {
		return object
	}
	if previous.ownsDeclaration(object) {
		r.placeholder = previous.placeholder
		if r.placeholder == nil && r.object != nil && !previous.ownsDeclaration(r.object) {
			r.placeholder = new(object)
		}
	}
	return nil
}

func (a *Admission) sourceDeclaration(id manifest.NamedResource, reads *store.ReadSet) manifest.BaseManifest {
	if reads != nil {
		return reads.GetDeclaration(id)
	}
	return a.store.GetDeclaration(id)
}

func (a *Admission) authoredDeclaration(object manifest.BaseManifest, previous *entryResolution) bool {
	if object == nil || previous.ownsDeclaration(object) {
		return false
	}
	return a.resolvedSources == nil || object != a.resolvedSources.bootstrap
}

func (a *Admission) hasSourceDeclaration(id manifest.NamedResource, reads *store.ReadSet) bool {
	previous := a.resolvedSources.snapshot()[id]
	return a.authoredDeclaration(a.sourceDeclaration(id, reads), &previous)
}

func (r *entryResolution) isProjected(
	id manifest.NamedResource, request *sourceRequest, previous *entryResolution, authored manifest.BaseManifest,
) bool {
	projectedRequest := request.projected && r.object == request.object
	projectedDeclaration := previous.projected && r.object == previous.object
	return projectedRequest || projectedDeclaration || request.generatedDocument(id, r.object, authored)
}

func (r *entryResolution) sameClassification(candidate *entryResolution) bool {
	sameRole := r.entry == candidate.entry && r.entryScoped == candidate.entryScoped &&
		r.projected == candidate.projected
	return sameRole && r.sync.equal(candidate.sync) && r.object == candidate.object &&
		r.directory == candidate.directory
}

func (a *Admission) reachesEntry(application *manifest.EntryApplication) bool {
	return a.input != nil && a.path != "" && a.input.MatchesOrigin(a.path, a.entryOrigin(application, nil))
}

func checkoutNamespaceMatches(occurrence *selection.OccurrenceFacts, object manifest.BaseManifest) bool {
	return object != nil && object.EmissionPolicy().MatchesNamespace(occurrence.Identity)
}

func (a *Admission) checkoutTarget(
	application *manifest.EntryApplication, occurrence *selection.OccurrenceFacts,
	owner manifest.BaseManifest, source *scopedSource,
) string {
	if !a.input.WorkingTree() || a.input.FS == nil || occurrence.RequiresBuild || occurrence.Declaration.File == "" {
		return ""
	}
	target := a.applicationTarget(application, owner, a.input, source)
	if target == "" || application.Path == "" && !a.input.MatchesOrigin(a.path, target) {
		return ""
	}
	mount := occurrence.Mounted
	if occurrence.Declaration.Source == a.input.LocalPath {
		mount = a.input
	}
	if !mount.WorkingTree() || mount.LocalPath != occurrence.Declaration.Source {
		return ""
	}
	if !containsDeclaration(target, &occurrence.Declaration, mount, nil) {
		return ""
	}
	return target
}

func (a *Admission) applicationTarget(
	application *manifest.EntryApplication, owner manifest.BaseManifest,
	configured *store.SourceArtifact, source *scopedSource,
) string {
	path := filepath.Clean(manifest.NormalizeClaimBase(application.Path))
	if !filepath.IsLocal(path) {
		return ""
	}
	origin := configured.OriginPath(filepath.Join(configured.LocalPath, path))
	id := application.Source
	if a == nil || a.sourceRoots.directory(id) == "" {
		return origin
	}
	var input *store.SourceArtifact
	var object manifest.BaseManifest
	if source != nil {
		input, object = source.input, source.object
	}
	resolved := a.resolvedSources.snapshot()[id]
	published := input.Available() && (input != configured || resolved.artifact == input && resolved.directory != "")
	if published {
		if input.WorkingTree() {
			return input.ApplicationOrigin(path)
		}
		if mounted := input.OriginPath(input.LocalPath); mounted != input.LocalPath {
			return filepath.Join(mounted, path)
		}
		return origin
	}
	planned := a.classifySource(id, &sourceRequest{
		object: object, reference: sourceReference(owner, id), entry: true, scoped: true,
	})
	local := planned.provider.WorkingTree() || planned.provider == store.ProviderCommit
	if directory := planned.checkoutSubdirectory(); directory != "" && local {
		return configured.OriginPath(filepath.Join(configured.LocalPath, directory, path))
	}
	return origin
}

func containsDeclaration(
	target string, declaration *selection.OccurrenceID, mount, configured *store.SourceArtifact,
) bool {
	mount = cmp.Or(mount, configured)
	file := filepath.Join(declaration.Source, declaration.File)
	if mount != nil && mount.OriginPath(mount.LocalPath) != mount.LocalPath &&
		safepath.Contains(mount.LocalPath, file) {
		file = mount.OriginPath(file)
	}
	return safepath.Contains(target, file)
}

func (a *Admission) entryOrigin(application *manifest.EntryApplication, observed *store.SourceArtifact) string {
	return a.entryArtifact(application.Source, observed, nil).ApplicationOrigin(application.Path)
}

func (a *Admission) entryArtifact(
	id manifest.NamedResource, observed *store.SourceArtifact, scope *scopedSource,
) *store.SourceArtifact {
	if id == (manifest.NamedResource{}) {
		return nil
	}
	if scope != nil {
		binding, known := a.resolvedSources.snapshot()[id]
		if !known && scope.object == nil {
			return a.session.sourceMaterial(id, nil)
		}
		material := a.session.sourceMaterial(id, &binding)
		if material == nil ||
			!manifest.Equal(binding.object, scope.object) && (scope.object != nil || !binding.synthetic) {
			return nil
		}
		return material
	}
	if observed == nil && a.store != nil {
		observed, _ = a.store.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	}
	if observed == nil || !observed.Reads.Valid() {
		selected := a.resolvedSources.snapshot()[id]
		if selected.input == a.input {
			observed = selected.artifact
		}
	}
	return observed
}

// A source MUST NOT replace its construction input with its own rendered declaration.
func (r *entryResolution) reuseClassification(
	candidate *entryResolution,
	request *sourceRequest,
	a *Admission,
) bool {
	if candidate.object != nil && r.sameClassification(candidate) {
		switch {
		case r.input == candidate.input:
			return true
		case r.artifact.WorkingTree():
			r.input, r.artifact = candidate.input, nil
			return true
		}
	}
	if request.scoped || r.synthetic || r.artifact == nil {
		return false
	}
	if !r.sameCheckout(candidate) || r.object == candidate.object {
		return false
	}
	id := r.object.Named()
	index := a.loaderIndex()
	owner := a.store.EmissionOwner(id)
	if owner == (manifest.NamedResource{}) {
		record, _ := index.Lookup(id)
		if record.Builder == "" || record.Declaration != candidate.object {
			return false
		}
		owner = record.BuilderOwner
	}
	if owner == (manifest.NamedResource{}) {
		return false
	}
	ownsInput := func(production manifest.Production) bool {
		return production.Source == id && production.Owner == owner
	}
	if request.reads != nil {
		return slices.ContainsFunc(request.reads.Productions(id, index), ownsInput)
	}
	return slices.ContainsFunc(a.store.Productions(id, index), ownsInput)
}

func (a *Admission) classifyMissingSource(
	id manifest.NamedResource,
	request *sourceRequest,
	candidate *entryResolution,
	previous *entryResolution,
) entryResolution {
	*candidate = entryResolution{
		input: a.input, producers: candidate.producers, provider: store.ProviderAbsent, directory: candidate.directory,
	}
	if !request.scoped && previous.input == a.input && len(candidate.producers) == 0 {
		candidate.producers = previous.producers
	}
	var observed store.Artifact
	if request.reads != nil && request.reads.ID() != id && id != manifest.BootstrapSourceID {
		observed = request.reads.GetArtifact(id, store.ArtifactContent)
	} else {
		observed = a.store.GetArtifact(id, store.ArtifactContent)
	}
	if owned, ok := observed.(*store.SourceArtifact); ok && owned.Reads.Valid() &&
		!owned.SameMaterial(previous.artifact, store.ArtifactContent|store.ArtifactRevision|store.ArtifactOrigin) &&
		owned.Provider != store.ProviderInput {
		candidate.provider = owned.Provider
		return *candidate
	}
	if provider, known := a.sourceProduction(id, request, a.loaderIndex()); known {
		candidate.provider = provider
		return *candidate
	}
	for i := range candidate.producers {
		if a.sourceOutput(candidate.producers[i].identity, nil) == nil {
			candidate.provider = store.ProviderGenerator
			return *candidate
		}
	}
	switch {
	case len(candidate.producers) != 0, request.reference.RequiresDeclaration:
		return *candidate
	case id == manifest.BootstrapSourceID:
		candidate.bindCheckout(a.resolvedSources.bootstrap, previous, request.scoped)
		return *candidate
	case previous.synthetic && previous.directory == candidate.directory:
		if previous.input != a.input {
			previous.input, previous.artifact = a.input, nil
		}
		return *previous
	case request.reference.ReadsSourceTree() && id.CanBindLocal():
		candidate.synthetic = true
		candidate.classifyCheckout(id, a.remotes, false)
	}
	return *candidate
}

// Provider captures the same source decision for diagnostics before material exists.
func (a *Admission) Provider(
	id manifest.NamedResource,
	reads *store.ReadSet,
	index *manifest.DiscoveryIndex,
) store.SourceProvider {
	var objects interface {
		GetArtifact(manifest.NamedResource, store.ArtifactRead) store.Artifact
		GetDeclaration(manifest.NamedResource) manifest.BaseManifest
	} = reads
	if reads == nil {
		objects = a.store
	}
	artifact, _ := objects.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	resolution, accepted := a.resolvedSources.snapshot()[id]
	composes := resolution.object != nil && resolution.object.Composition().Composed()
	if !composes && resolution.sync.emitted() {
		current := a.classifySource(id, &sourceRequest{reads: reads})
		return current.provider
	}
	if artifact.Available() && (!composes || artifact.Extent == store.ExtentComposed) {
		return artifact.Provider
	}
	// A local checkout can supply the base of a Git include, but acquisition supplies the composed source.
	if composes {
		return store.ProviderFetch
	}
	if accepted && resolution.object != nil {
		return resolution.provider
	}
	declaration := objects.GetDeclaration(id)
	indexed, _ := index.Lookup(id)
	if id.KindInfo().Runnable && (declaration != nil || indexed.Declaration != nil) {
		return store.ProviderFetch
	}
	if provider, known := a.sourceProduction(id, &sourceRequest{reads: reads, scoped: true}, index); known {
		return provider
	}
	if accepted {
		return resolution.provider
	}
	if id == manifest.BootstrapSourceID && declaration == nil {
		return store.ProviderInput
	}
	if declaration != nil || id.KindInfo().SourceArtifact {
		return store.ProviderFetch
	}
	return store.ProviderAbsent
}

func (a *Admission) sourceProduction(
	id manifest.NamedResource,
	request *sourceRequest,
	index *manifest.DiscoveryIndex,
) (store.SourceProvider, bool) {
	var productions []manifest.Production
	if request.reads != nil {
		productions = request.reads.Productions(id, index)
	} else {
		productions = a.store.Productions(id, index)
	}
	local := func(p manifest.Production) bool {
		return p.Declaration != id &&
			(p.Declaration != (manifest.NamedResource{}) || p.Owner != (manifest.NamedResource{}))
	}
	produced := false
	for i := range productions {
		production := &productions[i]
		if !local(*production) {
			continue
		}
		produced = true
		owner := production.Owner
		if production.Declaration.KindInfo().Runnable {
			owner = production.Declaration
		}
		output := a.sourceOutput(owner, request.reads)
		if output == nil ||
			slices.ContainsFunc(output.Children, func(child store.Child) bool {
				return child.Obj != nil && child.Obj.Named() == id
			}) {
			return store.ProviderGenerator, true
		}
	}
	if record, _ := index.Lookup(id); produced || slices.ContainsFunc(record.Productions, local) {
		return store.ProviderAbsent, true
	}
	if request.scoped || a.loader == nil {
		return store.ProviderAbsent, false
	}
	projections := a.loader.SourceFacts(manifest.BootstrapSourceID, request.reads).Context.TemplateProjections
	for i := range projections {
		if slices.ContainsFunc(projections[i].Targets, func(target manifest.ProducerTarget) bool {
			return target.NamedResource == id
		}) {
			return store.ProviderGenerator, true
		}
	}
	return store.ProviderAbsent, false
}

func (a *Admission) sourceOutput(owner manifest.NamedResource, reads *store.ReadSet) *store.Emission {
	var observed store.Artifact
	if reads == nil {
		observed = a.store.GetArtifact(owner, store.ArtifactContent)
	} else {
		observed = reads.GetArtifact(owner, store.ArtifactContent)
	}
	output, _ := observed.(*store.Emission)
	if output == nil || !output.Complete || !output.OutputReads.Valid() {
		return nil
	}
	return output
}

func (a *Admission) loaderIndex() *manifest.DiscoveryIndex {
	if a.loader != nil {
		return a.loader.Index
	}
	return nil
}

func (d *Session) entrySourceGroups(
	ctx context.Context,
	allowMissing bool,
) (map[manifest.NamedResource]*entrySourceGroup, error) {
	// Sparse group maps MUST hold pointers to avoid reserving inline storage for empty slots.
	groups := d.sourceGroups
	if groups == nil {
		groups = map[manifest.NamedResource]*entrySourceGroup{}
		d.sourceGroups = groups
	}
	for _, group := range groups {
		*group = entrySourceGroup{refs: group.refs[:0]}
	}
	addEntrySource(groups, manifest.BootstrapSourceID, manifest.NamedResource{}, nil)
	for kind := range manifest.Kinds() {
		if !kind.IsSource() {
			continue
		}
		for _, obj := range d.cfg.Store.ListObjects(kind.Group, kind.Kind) {
			if obj.Named().CanBindLocal() {
				addEntrySource(groups, obj.Named(), manifest.NamedResource{}, nil)
			}
		}
	}
	if d.loader != nil {
		for id := range d.loader.Index.Files() {
			application, valid := manifest.ApplicationFor(d.loader.CatalogObject(id))
			if valid && d.admission().reachesEntry(&application) {
				entrySourceGroupFor(groups, application.Source).entry = true
			}
		}
		if err := d.addLoadedSources(ctx, groups, allowMissing); err != nil {
			return nil, err
		}
	}
	if allowMissing {
		d.addMissingSources(groups)
	}
	return groups, nil
}

func (d *Session) addLoadedSources(
	ctx context.Context,
	groups map[manifest.NamedResource]*entrySourceGroup,
	allowMissing bool,
) error {
	restricted := !d.loader.Options.Session.Snapshot().Output(manifest.NamedResource{})
	for child, err := range d.loader.Sources(ctx) {
		if err != nil {
			return err
		}
		id := child.Obj.Named()
		evidence := selection.CaptureRoot(d.loader.RootEvidence(id, nil), d.loader.Store, d.loader.Index)
		if evidence.Occurrence.RequiresBuild && evidence.Record.Builder == "" {
			continue
		}
		root := selection.Root(evidence)
		if root.Owner != (manifest.NamedResource{}) && d.resolvedSources.snapshot()[id].synthetic &&
			d.cfg.Store.GetDeclaration(id) == nil {
			continue
		}
		group := entrySourceGroupFor(groups, id)
		group.object, group.document = child.Obj, child.Doc
		group.projectedFromParent = false
		group.projected = !root.Admitted && evidence.Occurrence.Declaration == (selection.OccurrenceID{}) &&
			evidence.Record.Builder == "" && d.cfg.Store.GetDeclaration(id) == nil
		for ref := range manifest.References(child.Obj, manifest.ReferenceRelations) {
			if ref.BindsSource() && ref.RequiresDeclaration {
				addEntrySource(groups, ref.NamedResource, id, &ref)
			}
		}
		group.required = group.required || restricted && root.Admitted
	}
	return d.addPathSources(groups, allowMissing)
}

func (d *Session) addMissingSources(groups map[manifest.NamedResource]*entrySourceGroup) {
	for kind := range manifest.Kinds() {
		if !kind.Runnable {
			continue
		}
		for _, obj := range d.cfg.Store.ListObjects(kind.Group, kind.Kind) {
			for ref := range manifest.References(obj, manifest.ReferenceRelations) {
				if ref.IsSource() && ref.NamedResource.KindInfo().IsSource() {
					addEntrySource(groups, ref.NamedResource, obj.Named(), &ref)
				}
			}
		}
	}
	d.addMissingIndexedSources(groups)
}

func (d *Session) addMissingIndexedSources(groups map[manifest.NamedResource]*entrySourceGroup) {
	if d.loader == nil {
		return
	}
	for id := range d.loader.Index.Files() {
		if !id.KindInfo().Runnable || d.cfg.Store.GetObject(id) != nil ||
			!slices.ContainsFunc(d.loader.Index.Records[id].Refs, func(ref manifest.NamedResource) bool {
				return ref.KindInfo().IsSource()
			}) {
			continue
		}
		evidence := selection.CaptureRoot(d.loader.RootEvidence(id, nil), d.loader.Store, d.loader.Index)
		prepared := !evidence.Occurrence.RequiresBuild || evidence.Record.Builder != ""
		eager := d.loader.Options.Session.Snapshot().Output(manifest.NamedResource{}) &&
			evidence.Scope.EntryKustomize && evidence.Scope.Eligibility != selection.RootInactive && prepared
		if !prepared || !selection.Root(evidence).Admitted && !eager {
			continue
		}
		for ref := range d.loader.References(id) {
			if ref.IsSource() && ref.NamedResource.KindInfo().IsSource() {
				addEntrySource(groups, ref.NamedResource, id, &ref)
			}
		}
	}
}

func (d *Session) addPathSources(groups map[manifest.NamedResource]*entrySourceGroup, allowMissing bool) error {
	childValues := d.loader.PathObjects()
	for childIndex := range childValues {
		child := &childValues[childIndex]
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

		if application, runnable := runnableApplication(object, child); runnable {
			group := entrySourceGroupFor(groups, application.Source)
			group.entry = group.entry || d.occurrenceReachesEntry(&application, child, object, group.object)
		}
		ref, _, _ := child.SourcePath()
		group := groups[ref]
		declared := group != nil && group.object != nil
		if allowMissing || declared || d.cfg.Store.GetObject(ref) != nil {
			reference := sourceReference(object, ref)
			addEntrySource(groups, ref, child.Identity, &reference)
		}
	}
	return nil
}

func (d *Session) occurrenceReachesEntry(
	application *manifest.EntryApplication, occurrence *selection.OccurrenceFacts,
	owner, declaration manifest.BaseManifest,
) bool {
	admission := d.admission()
	if admission.reachesEntry(application) {
		return true
	}
	// An occurrence outside a planned scope MUST belong to an entry package.
	if !d.hasEntryBuilder(d.cfg.Input) || admission.input == nil || admission.path == "" {
		return false
	}
	if occurrence.Declaration == (selection.OccurrenceID{}) {
		evidence := d.loader.RootEvidence(occurrence.Identity, nil)
		occurrence = &evidence.Occurrence
		if evidence.Record.Builder != "" && evidence.PreparedRoot != "" {
			prepared := *occurrence
			prepared.RequiresBuild = false
			occurrence = &prepared
		}
	}
	if !checkoutNamespaceMatches(occurrence, occurrence.EffectiveObject()) {
		return false
	}
	var source scopedSource
	if id := application.Source; admission.sourceRoots.directory(id) != "" {
		resolved := d.resolvedSources.snapshot()[id]
		authored := admission.sourceDeclaration(id, nil)
		if admission.authoredDeclaration(authored, &resolved) {
			declaration = authored
		} else if !admission.authoredDeclaration(declaration, &resolved) {
			declaration = d.loader.CatalogObject(id)
		}
		source.object = declaration
		source.input = admission.entryArtifact(id, nil, &source)
	}
	target := admission.checkoutTarget(application, occurrence, owner, &source)
	return admission.input.MatchesOrigin(admission.path, target)
}
