package discovery

import (
	"cmp"
	"context"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type sourceExpansion struct {
	ks     *manifest.Kustomization
	source *store.SourceArtifact
}

func (d *Session) loadEntryPreparation(ctx context.Context, total *int) (bool, error) {
	l := d.loader
	if err := d.loadEntryInput(ctx, l, total); err != nil {
		return false, err
	}
	registered, err := d.preparePlannedPackages(ctx)
	if err != nil {
		return false, err
	}
	// The sync scan must preserve the prepared bootstrap owner's claims.
	l.PreferExisting = true
	if d.entryScanPath() == d.cfg.Path {
		return registered, nil
	}
	work := d.cfg.Work.Record(manifest.WorkPreparation, d.cfg.Path)
	_, err = d.loadAt(ctx, d.cfg.Path, total, &sourceLoad{work: work})
	return registered, err
}

func (d *Session) loadEntryInput(ctx context.Context, l *loader.Loader, total *int) error {
	if d.loading {
		return nil
	}
	input := store.BootstrapInput(d.cfg.Input, d.cfg.Store.GetArtifact)
	d.cfg.Input = input
	name, err := filepath.Rel(input.LocalPath, d.cfg.Path)
	if err != nil {
		return fmt.Errorf("rel: %w", err)
	}
	if info, err := fs.Stat(input.FS, filepath.ToSlash(name)); err != nil {
		return fmt.Errorf("input path %q: %w", d.cfg.Path, err)
	} else if !info.IsDir() {
		return fmt.Errorf("input path %q is not a directory", d.cfg.Path)
	}
	path := d.entryScanPath()
	l.EntryReachPath = d.cfg.Path
	l.IgnoreFile = d.cfg.KRMIgnoreFile
	work := d.cfg.Work.Record(manifest.WorkPreparation, path)
	if _, err := d.loadAt(ctx, path, total, &sourceLoad{work: work}); err != nil {
		return err
	}
	l.IgnoreFile = ""
	if _, err := d.prepareEnclosingPackages(ctx, input, filepath.ToSlash(name), true); err != nil {
		return err
	}
	d.loading = true
	return nil
}

func (d *Session) prepareEnclosingPackages(
	ctx context.Context, input *store.SourceArtifact, entry string, lookup bool,
) (bool, error) {
	if d.cfg.Trees == nil || entry == "." || d.entryCoordinates.isPartitioned() {
		return false, nil
	}
	lookup = lookup && d.cfg.Selection.RestrictedPackageLookup()
	var ordering store.ReadSet
	ordering.Init(d.cfg.Store, manifest.NamedResource{}, nil)
	defer ordering.Retire()
	builder, err := d.hasEntryBuilder(input)
	if err != nil {
		return false, err
	}
	if builder {
		d.loader.Options.Session.CaptureLookupOrdering(&ordering, nil)
	}
	if !lookup && !ordering.HasOrdering() {
		return false, nil
	}
	search := enclosingLookup{input: input, entry: entry, origin: input.OriginPath(d.cfg.Path), ordering: &ordering}
	registered, err := d.prepareEnclosingApplications(ctx, lookup, &search)
	if err != nil || !lookup {
		return registered, err
	}
	return registered, d.prepareEnclosingLookupPackages(ctx, input, entry, search.owners)
}

func (d *Session) prepareEnclosingLookupPackages(
	ctx context.Context, input *store.SourceArtifact, entry string, owned map[string]bool,
) error {
	var packages []string
	for _, target := range d.cfg.Selection.Roots {
		if target.Name == "" && target.Namespace == "" {
			continue
		}
		var matches func(manifest.NamedResource) bool
		if target.Name == "" {
			matches = func(id manifest.NamedResource) bool { return id.Group == target.Group && id.Kind == target.Kind }
		}
		enclosing, err := d.loader.EnclosingPackages(ctx, input, entry, matches)
		if err != nil {
			return err
		}
		for _, path := range enclosing {
			origin := kustpath.HostKey(input.OriginPath(filepath.Join(input.LocalPath, path)))
			if !owned[origin] {
				packages = append(packages, path)
				owned[origin] = true
			}
		}
	}
	for _, path := range packages {
		owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, path, manifest.NamedResource{})
		if _, err := d.prepareLookupPackage(ctx, owner, input, nil); err != nil {
			return err
		}
	}
	return nil
}

type enclosingApplicationPlan struct {
	source             *store.SourceArtifact
	entry              string
	standalone         []store.Child
	recipes            []loader.ApplicationPackage
	includesStandalone bool
}

func (d *Session) prepareEnclosingApplications(
	ctx context.Context, lookup bool, search *enclosingLookup,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	plan, err := d.enclosingApplicationPackages(ctx, search.input, search.entry, lookup)
	if err != nil {
		return false, err
	}
	if lookup {
		search.owners = map[string]bool{}
		d.lookupSources = nil
		if qualifyErr := d.qualifyLookupOwners(ctx, plan.standalone, false, search.owners); qualifyErr != nil {
			return false, qualifyErr
		}
	}
	registered, err := d.prepareEnclosingRecipes(ctx, plan.recipes, search)
	if err != nil {
		return false, err
	}
	slices.SortFunc(d.lookupSources, func(a, b selection.LookupSource) int {
		return cmp.Or(a.Source.Compare(b.Source), a.Materializer.Compare(b.Materializer))
	})
	d.lookupSources = slices.Compact(d.lookupSources)
	return registered, nil
}

func (d *Session) enclosingApplicationPackages(
	ctx context.Context, input *store.SourceArtifact, entry string, lookup bool,
) (enclosingApplicationPlan, error) {
	input = inputprojection.Authored(input)
	plan := d.enclosingPlan
	const facets = store.ArtifactContent | store.ArtifactRevision | store.ArtifactOrigin
	if plan.entry == entry && input.SameMaterial(plan.source, facets) && (!lookup || plan.includesStandalone) {
		return plan, nil
	}
	applications, recipes, err := loader.ApplicationPackages(ctx, input, loader.ApplicationPackageScope{
		Root: ".", Exclude: entry, IncludeStandalone: lookup,
	})
	if err != nil {
		return enclosingApplicationPlan{}, err
	}
	plan = enclosingApplicationPlan{
		source: input, entry: entry, standalone: applications, recipes: recipes, includesStandalone: lookup,
	}
	d.enclosingPlan = plan
	return plan, nil
}

type enclosingLookup struct {
	input         *store.SourceArtifact
	entry, origin string
	owners        map[string]bool
	ordering      *store.ReadSet
	reads         store.ReadSet
	appInputs     []string
	checkedInputs bool
}

type enclosingRecipe struct {
	ordering *store.ReadSet
	owners   map[string]bool
}

func (d *Session) prepareEnclosingRecipes(
	ctx context.Context, recipes []loader.ApplicationPackage, search *enclosingLookup,
) (bool, error) {
	search.reads.Init(d.cfg.Store, manifest.BootstrapSourceID, nil)
	defer d.cfg.Store.Retire(&search.reads)
	defer search.reads.ReleaseCapture()
	var registered bool
	named := search.owners != nil && slices.ContainsFunc(d.cfg.Selection.Roots, func(id manifest.NamedResource) bool {
		return id.Name != ""
	})
	for i := range recipes {
		pkg := &recipes[i]
		recipe, err := d.qualifyEnclosingRecipe(ctx, pkg, search)
		if err != nil {
			return false, err
		}
		if recipe.ordering == nil && recipe.owners == nil {
			continue
		}
		published, err := d.prepareEnclosingRecipe(ctx, pkg, &recipe, named)
		if err != nil {
			return false, err
		}
		registered = registered || published
	}
	return registered, nil
}

func (d *Session) qualifyEnclosingRecipe(
	ctx context.Context, pkg *loader.ApplicationPackage, search *enclosingLookup,
) (enclosingRecipe, error) {
	var recipe enclosingRecipe
	input := search.input
	hasOrdering := search.ordering.HasOrdering()
	reached := hasOrdering && d.loader.EntryPackageReached(input, pkg.Path, nil, search.origin)
	if search.owners == nil && pkg.RequiresBuild && !reached {
		return recipe, nil
	}
	if !search.checkedInputs {
		inputs, err := d.lookupApplicationInputs(ctx, input, search.entry)
		if err != nil {
			return recipe, err
		}
		search.appInputs, search.checkedInputs = inputs, true
	}
	pkgOrigin := input.OriginPath(filepath.Join(input.LocalPath, pkg.Path))
	if slices.ContainsFunc(search.appInputs, func(origin string) bool { return safepath.Contains(origin, pkgOrigin) }) {
		return recipe, nil
	}
	var authoredReach bool
	if !pkg.RequiresBuild && (search.owners != nil || hasOrdering && !reached) {
		var err error
		authoredReach, err = d.admission().authoredOwnersReachEntry(ctx, &search.reads, pkg.Owners, search.origin)
		if err != nil {
			return enclosingRecipe{}, err
		}
	}
	if hasOrdering && (reached || authoredReach) {
		recipe.ordering = search.ordering
	}
	if search.owners != nil && (pkg.RequiresBuild || authoredReach) {
		recipe.owners = search.owners
	}
	return recipe, nil
}

func (d *Session) prepareEnclosingRecipe(
	ctx context.Context, pkg *loader.ApplicationPackage, recipe *enclosingRecipe, named bool,
) (bool, error) {
	mode := requiredLookup
	if recipe.owners == nil || pkg.RequiresBuild && named {
		mode = exploratoryLookup
	}
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, pkg.Path, manifest.NamedResource{})
	frame, replacement, err := d.lookupInventory(ctx, owner, d.cfg.Input, mode)
	if err != nil || !frame.inventoryReady() {
		return false, err
	}
	var published bool
	if recipe.ordering != nil {
		published, err = d.publishLookupInventory(ctx, frame, &lookupPublication{
			ordering: recipe.ordering, replacement: replacement,
		})
		if err != nil {
			return false, err
		}
	}
	if recipe.owners != nil {
		entry := d.cfg.Input.OriginPath(d.cfg.Path)
		reached := d.loader.EntryPackageReached(d.cfg.Input, pkg.Path, owner, entry)
		err = d.qualifyLookupOwners(ctx, frame.children, reached, recipe.owners)
	}
	return published, err
}

type lookupPublication struct {
	document    map[string]any
	ordering    *store.ReadSet
	replacement bool
}

func (d *Session) publishLookupInventory(
	ctx context.Context, frame *declarationPreparation, publication *lookupPublication,
) (bool, error) {
	id := frame.owner.Named()
	prior := d.loader.EntryScope(id)
	scope, match, err := d.lookupPublicationScope(ctx, frame, publication, prior)
	if err != nil {
		return false, err
	}
	if !frame.inventoryReady() {
		d.loader.SetEntryScope(id, scope)
		if scope != nil && !frame.complete {
			d.loader.AdmitDeclarations([]store.Declaration{{Obj: frame.owner, Doc: publication.document}})
		}
		return false, nil
	}

	ordinary := publication.ordering == nil
	replacingScope := publication.replacement && prior != nil

	if canceled := ctx.Err(); canceled != nil {
		return false, canceled
	}
	retainsOrdering := scope.RetainsPrerequisites()
	// An ordering probe alone cannot reserve membership without a matching declaration.
	if !ordinary && !retainsOrdering && !replacingScope {
		return false, nil
	}
	match = match || retainsOrdering
	if match {
		d.loader.AdmitDeclarations([]store.Declaration{{Obj: frame.owner, Doc: publication.document}})
	}
	changed := d.loader.SetEntryScope(id, scope) && (scope == nil || scope.Current())
	if !match {
		return changed || ordinary && publication.replacement && frame.support.Valid(), nil
	}
	registered, err := d.registerProducer(ctx, frame)
	changed = changed || registered
	if err != nil || !changed || !retainsOrdering {
		return changed, err
	}
	return changed, d.admitBuiltPrerequisites(ctx, frame)
}

func (d *Session) admitBuiltPrerequisites(ctx context.Context, frame *declarationPreparation) error {
	id := frame.owner.Named()
	var reads store.ReadSet
	reads.Init(d.cfg.Store, id, nil)
	defer reads.Retire()
	defer reads.ReleaseCapture()
	children, available := d.loader.BuiltChildren(
		filepath.Join(frame.source.LocalPath, frame.owner.Path), id, &reads,
	)
	if !available {
		return nil
	}
	_, _, err := d.loader.Options.Session.Admit(ctx, selection.AdmissionOptions{
		Request: selection.PrepareRequest{
			Owner: id, Generation: children, Reads: &reads, Missing: d.loader.Options.Missing,
		},
		Stage: selection.Construction,
	})
	return err
}

func (d *Session) lookupPublicationScope(
	ctx context.Context, frame *declarationPreparation, publication *lookupPublication, prior *selection.EntryScope,
) (*selection.EntryScope, bool, error) {
	ordering := publication.ordering
	var scope *selection.EntryScope
	var match bool
	if ordering == nil {
		scope, match = d.lookupScope(ctx, frame)
		if scope == nil || !frame.inventoryReady() {
			return scope, match, nil
		}
	} else {
		scope = &selection.EntryScope{}
	}
	scope.Preparation = &frame.support
	scope.Source = frame.source
	scope.SourceID = frame.owner.EffectiveSourceID()
	current := prior != nil && prior.Preparation == scope.Preparation &&
		prior.Source == scope.Source && prior.SourceID == scope.SourceID && prior.Current()
	if current {
		if ordering == nil {
			scope.Prerequisites = prior.Prerequisites
			return scope, match, nil
		}
		scope.Children = prior.Children
	}
	var err error
	if frame.err == nil && (publication.replacement || ordering.HasOrdering()) {
		scope.Prerequisites, err = d.lookupPrerequisites(ctx, frame, scope, publication)
		if current && len(scope.Prerequisites) != 0 {
			maps.Copy(scope.Prerequisites, prior.Prerequisites)
		}
	}
	return scope, match, err
}

func (d *Session) qualifyReplacementOrdering(
	ctx context.Context, frame *declarationPreparation, entry string, ordering *store.ReadSet,
) (bool, error) {
	input := frame.source
	relative, err := filepath.Rel(input.OriginPath(input.LocalPath), entry)
	if err != nil || !filepath.IsLocal(relative) {
		return false, nil
	}
	relative = filepath.ToSlash(relative)
	builder, err := d.lookupEntryBuilder(input, filepath.Join(input.LocalPath, relative), relative)
	if err != nil || builder == "" {
		return false, err
	}
	plan, err := d.enclosingApplicationPackages(ctx, input, relative, false)
	if err != nil {
		return false, err
	}
	search := enclosingLookup{input: input, entry: relative, origin: entry, ordering: ordering}
	search.reads.Init(d.cfg.Store, frame.owner.EffectiveSourceID(), nil)
	defer search.reads.Retire()
	defer search.reads.ReleaseCapture()
	for i := range plan.recipes {
		pkg := &plan.recipes[i]
		if pkg.Path == manifest.NormalizeClaimBase(frame.owner.Path) {
			recipe, err := d.qualifyEnclosingRecipe(ctx, pkg, &search)
			return recipe.ordering != nil, err
		}
	}
	return false, nil
}

func (d *Session) lookupPrerequisites(
	ctx context.Context, frame *declarationPreparation, scope *selection.EntryScope, publication *lookupPublication,
) (map[manifest.NamedResource]bool, error) {
	ordering := publication.ordering
	var active store.ReadSet
	if publication.replacement {
		active.Init(d.cfg.Store, manifest.NamedResource{}, nil)
		defer active.Retire()
		targets := make(map[manifest.NamedResource]bool, len(frame.children))
		for i := range frame.children {
			targets[frame.children[i].Obj.Named()] = true
		}
		d.loader.Options.Session.CaptureLookupOrdering(&active, func(id manifest.NamedResource) bool {
			return targets[id]
		})
		ordering = &active
	} else if !slices.ContainsFunc(frame.children, func(child store.Child) bool {
		return ordering.RequiresOrdering(child.Obj.Named())
	}) {
		return nil, nil
	}
	if !ordering.HasOrdering() {
		return nil, nil
	}
	if publication.replacement && publication.ordering == nil {
		entry := d.cfg.Input.OriginPath(d.cfg.Path)
		qualified, err := d.qualifyReplacementOrdering(ctx, frame, entry, ordering)
		if err != nil || !qualified {
			return nil, err
		}
	}
	lookup := *scope
	lookup.Support = &frame.support
	proposal, err := d.loader.Options.Session.Prepare(ctx, selection.PrepareRequest{
		Owner: frame.owner.Named(), Generation: frame.children, Reads: ordering,
		LookupScope: &lookup, Missing: d.loader.Options.Missing,
	})
	if err != nil {
		return nil, err
	}
	defer proposal.Retire()
	return proposal.EntryPrerequisites(), nil
}

func (d *Session) lookupApplicationInputs(
	ctx context.Context, input *store.SourceArtifact, entry string,
) ([]string, error) {
	directory := filepath.Join(input.LocalPath, entry)
	builder, err := d.lookupEntryBuilder(input, directory, entry)
	if err != nil || builder == "" {
		return nil, err
	}
	_, recipes, err := loader.ApplicationPackages(
		ctx,
		inputprojection.Authored(input),
		loader.ApplicationPackageScope{Root: entry},
	)
	if err != nil || len(recipes) == 0 {
		return nil, err
	}
	recipe := &recipes[0]
	owners := recipe.Owners
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, entry, manifest.NamedResource{})
	if recipe.RequiresBuild {
		frame, err := d.preparePackageInventory(ctx, owner, input, nil)
		if frame == nil || ctx.Err() != nil {
			return nil, err
		}
		if !frame.inventoryReady() {
			return nil, nil
		}
		owners = frame.children
	}
	entryOrigin := input.OriginPath(directory)
	admission := d.admission()
	var inputs []string
	var reads store.ReadSet
	reads.Init(d.cfg.Store, owner.Named(), nil)
	defer reads.ReleaseCapture()
	defer reads.Retire()
	for i := range owners {
		child := &owners[i]
		if _, applies := manifest.ApplicationFor(child.Obj); !applies || child.Obj.Suspended() {
			continue
		}
		evidence := applicationEvidence{object: child.Obj, visibleGeneration: true}
		_, err := admission.readApplication(ctx, d.cfg.Store, &reads, &evidence)
		if err != nil {
			return nil, err
		}
		origin := evidence.source.artifact.ApplicationOrigin(evidence.application.Path)
		if origin != "" && !kustpath.RelateHost(origin, entryOrigin).Overlaps() {
			inputs = append(inputs, origin)
		}
	}
	return inputs, nil
}

func (d *Session) qualifyLookupOwners(
	ctx context.Context, inventory []store.Child, reached bool, owned map[string]bool,
) error {
	admission := d.admission()
	for i := range inventory {
		child := &inventory[i]
		ks, ok := child.Obj.(*manifest.Kustomization)
		if !ok || ks.Suspended() {
			continue
		}
		evidence := applicationEvidence{
			object: ks, document: child.Doc, visibleGeneration: true, lookup: true, lookupReach: reached,
		}
		origin, err := admission.qualifyLookupOwner(ctx, ks, &evidence, inventory)
		if err != nil {
			return err
		}
		if origin != "" {
			owned[kustpath.HostKey(origin)] = true
		}
	}
	return nil
}

func (a *Admission) qualifyLookupOwner(
	ctx context.Context,
	ks *manifest.Kustomization,
	evidence *applicationEvidence,
	inventory []store.Child,
) (string, error) {
	d := a.session
	var reads store.ReadSet
	reads.Init(a.store, ks.Named(), nil)
	defer reads.ReleaseCapture()
	defer reads.Retire()
	if index := slices.IndexFunc(inventory, func(member store.Child) bool {
		return member.Obj.Named() == ks.EffectiveSourceID()
	}); index != -1 {
		evidence.generatedSource = inventory[index].Obj
	}
	matches, err := a.readApplication(ctx, a.store, &reads, evidence)
	if err != nil {
		return "", err
	}
	application, material := evidence.application, evidence.source.artifact
	var origin string
	if matches {
		origin = material.ApplicationOrigin(application.Path)
		if origin == "" {
			origin = a.input.OriginPath(a.path)
		}
	}
	policy := ks.EmissionPolicy()
	if !slices.ContainsFunc(d.cfg.Selection.Roots, func(target manifest.NamedResource) bool {
		return selection.LookupPackageMatches(
			target, &policy, application.Source, matches || evidence.lookupReach && material == nil,
		)
	}) {
		return origin, nil
	}
	if !material.Available() {
		if d.loader.EntryScope(ks.Named()) == nil {
			d.loader.SetEntryScope(ks.Named(), &selection.EntryScope{})
		}
		d.awaitLookupSource(a, inventory, application.Source)
		return origin, nil
	}
	if material.Provider.Generated() {
		_, err = d.prepareLookupPackage(ctx, ks, material, evidence.document)
		return origin, err
	}
	if _, resolveErr := d.resolveEntrySource(ctx, a, application.Source, &entrySourceGroup{
		reference: sourceReference(ks, application.Source),
		object:    evidence.generatedSource,
		projected: evidence.generatedSource != nil,
		entry:     true,
	}); resolveErr != nil {
		return "", resolveErr
	}
	published, _ := d.cfg.Store.GetArtifact(application.Source, store.ArtifactContent).(*store.SourceArtifact)
	evidence.source.artifact = published
	if !published.Available() || !a.applicationReach(evidence, a.inventoryPath()) {
		return origin, nil
	}
	_, err = d.prepareLookupPackage(ctx, ks, published, evidence.document)
	return origin, err
}

func (d *Session) awaitLookupSource(admission *Admission, inventory []store.Child, source manifest.NamedResource) {
	for i := range inventory {
		child := &inventory[i]
		if slices.ContainsFunc(manifest.ProducerTargets(child.Obj, source), func(target manifest.ProducerTarget) bool {
			return target.NamedResource == source
		}) {
			d.loader.AdmitDeclarations([]store.Declaration{{Obj: child.Obj, Doc: child.Doc}})
			d.lookupSources = append(
				d.lookupSources,
				selection.LookupSource{Source: source, Materializer: child.Obj.Named()},
			)
		}
	}
	productions := d.cfg.Store.Productions(source, d.loader.Index)
	for i := range productions {
		if owner := productions[i].Materializer(source); owner != (manifest.NamedResource{}) && owner != source {
			d.lookupSources = append(d.lookupSources, selection.LookupSource{Source: source, Materializer: owner})
		}
	}
	if provider, _ := admission.sourceProduction(
		source,
		&sourceRequest{},
		d.loader.Index,
	); provider.Generated() {
		d.lookupSources = append(d.lookupSources, selection.LookupSource{Source: source})
	}
}

// LookupSources borrows generated sources that can complete a restricted package lookup.
func (d *Session) LookupSources() []selection.LookupSource {
	if d == nil {
		return nil
	}
	return d.lookupSources
}

func (d *Session) prepareLookupPackage(
	ctx context.Context, owner *manifest.Kustomization, input *store.SourceArtifact, document map[string]any,
) (bool, error) {
	frame, replacement, err := d.lookupInventory(ctx, owner, input, requiredLookup)
	if err != nil {
		return false, err
	}
	return d.publishLookupInventory(ctx, frame, &lookupPublication{
		document: document, replacement: replacement,
	})
}

func (d *Session) lookupScope(ctx context.Context, frame *declarationPreparation) (*selection.EntryScope, bool) {
	id, input := frame.owner.Named(), frame.source
	entry := d.cfg.Input.OriginPath(d.cfg.Path)
	var scope *selection.EntryScope
	if input.LocalPath != "" && input.WorkingTree() &&
		!kustpath.RelateHost(entry, input.ApplicationOrigin(frame.owner.Path)).Contains() {
		scope = &selection.EntryScope{}
	}
	if !frame.inventoryReady() {
		return scope, false
	}
	matches := d.cfg.Selection.Matches
	match := matches(id) || slices.ContainsFunc(frame.children, func(child store.Child) bool {
		return matches(child.Obj.Named())
	})
	if scope != nil {
		if match {
			scope.Children, frame.lookupErr = d.entryMembership(ctx, frame, entry)
		}
		matchesInside := func(child store.Child) bool {
			childID := child.Obj.Named()
			return matches(childID) && scope.Children[childID]
		}
		match = frame.lookupErr == nil && (matches(id) || slices.ContainsFunc(frame.children, matchesInside))
	}
	return scope, match
}

type lookupMode uint8

const (
	noLookup lookupMode = iota
	exploratoryLookup
	requiredLookup
)

func (d *Session) finishLookup(result *Result) {
	for id, frame := range d.prepared {
		err := cmp.Or(frame.lookupErr, frame.inventoryError())
		if frame.lookup == noLookup || !frame.complete || !frame.support.Valid() || err == nil {
			continue
		}
		if frame.lookup == exploratoryLookup {
			result.LookupEvidence = append(result.LookupEvidence, selection.LookupFailure{
				Package: manifest.DiagnosticFor(id, frame.owner), Path: d.cfg.Path, Cause: err,
			})
			continue
		}
		d.cfg.Store.AddDeclaration(store.Declaration{Obj: frame.owner})
		d.cfg.Store.SetPreflight(id, store.PreflightFailure{Message: err.Error()})
		d.cfg.Store.UpdateFailure(id, err)
		result.LookupFailures = append(result.LookupFailures, id)
	}
	for i := range d.lookupSources {
		owner := d.lookupSources[i].Materializer
		if status, _ := d.cfg.Store.GetStatus(owner); status.Outcome() == store.OutcomeFailed {
			result.LookupFailures = append(result.LookupFailures, owner)
		}
	}
	slices.SortFunc(result.LookupFailures, manifest.NamedResource.Compare)
	result.LookupFailures = slices.Compact(result.LookupFailures)
	slices.SortFunc(result.LookupEvidence, func(a, b selection.LookupFailure) int {
		return a.Package.ID.Compare(b.Package.ID)
	})
}

func (d *Session) lookupInventory(
	ctx context.Context, owner *manifest.Kustomization, input *store.SourceArtifact, mode lookupMode,
) (*declarationPreparation, bool, error) {
	previous := d.prepared[owner.Named()]
	frame, err := d.preparePackageInventory(ctx, owner, input, nil)
	if frame == nil {
		return nil, false, err
	}
	if canceled := ctx.Err(); canceled != nil {
		if err == nil {
			err = canceled
		}
		return nil, false, err
	}
	frame.lookup = max(frame.lookup, mode)
	return frame, previous != nil && previous != frame, nil
}

func (d *Session) enqueueExpansions(
	kustomizations []store.Child,
	pending []sourceExpansion,
) []sourceExpansion {
	for i := range kustomizations {
		child := &kustomizations[i]
		ks := child.Obj.(*manifest.Kustomization) //nolint:errcheck // This branch handles an admitted Kustomization.
		art, _ := d.cfg.Store.GetArtifact(ks.EffectiveSourceID(), store.ArtifactContent).(*store.SourceArtifact)
		key := sourceExpansion{ks: ks, source: art}
		pending = append(pending, key)
	}
	return pending
}

func (d *Session) loadExpansions(
	ctx context.Context,
	repoRoot string,
	pending []sourceExpansion,
	total *int,
) ([]sourceExpansion, int, error) {
	added := 0
	next := pending[:0]
	for _, key := range pending {
		ks := key.ks
		if ks.IsFragment() {
			continue
		}
		sourceRoot := loader.SourceView(d.cfg.Store, ks.EffectiveSourceID(), repoRoot).Path
		if sourceRoot == "" {
			next = append(next, key)
			continue
		}
		target := filepath.Join(sourceRoot, manifest.NormalizeClaimBase(ks.Path))
		if !safepath.Contains(sourceRoot, target) {
			continue
		}
		loaded, loadErr := d.loadSourcePath(ctx, target, &key, total)
		if loadErr != nil {
			return next, added, loadErr
		}
		added += loaded
	}
	return next, added, nil
}

func (d *Session) refreshEnclosingLookups(ctx context.Context, root string) (bool, error) {
	changed := slices.ContainsFunc(d.lookupSources, func(source selection.LookupSource) bool {
		material, _ := d.cfg.Store.GetArtifact(source.Source, store.ArtifactContent).(*store.SourceArtifact)
		return material.Available()
	})
	if changed || d.loader.Options.Session.Snapshot().HasOrdering() {
		relative, _ := filepath.Rel(root, d.cfg.Path)
		registered, err := d.prepareEnclosingPackages(ctx, d.cfg.Input, filepath.ToSlash(relative), changed)
		if err != nil {
			return false, err
		}
		changed = changed || registered
	}
	for _, id := range slices.SortedFunc(maps.Keys(d.prepared), manifest.NamedResource.Compare) {
		frame := d.prepared[id]
		scope := d.loader.EntryScope(id)
		if frame.lookup == noLookup || scope == nil || scope.Current() || frame.support.Valid() {
			continue
		}
		owner, _ := d.cfg.Store.GetDeclaration(id).(*manifest.Kustomization)
		prepared, err := d.preparePendingProducer(ctx, cmp.Or(owner, frame.owner), nil)
		if err != nil {
			return false, err
		}
		changed = changed || prepared
	}
	return changed, nil
}
