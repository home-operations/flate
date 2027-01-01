package loader

import (
	"cmp"
	"context"
	"iter"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// EntryFrontier must conservatively retain packages whose applications cannot be ruled out.
func (l *Loader) EntryFrontier(
	ctx context.Context, input *store.SourceArtifact, path string, filter selection.EntryFilter,
) (selection.EntryMatch, error) {
	if err := ctx.Err(); err != nil {
		return selection.EntryPossible, err
	}
	if !input.Available() {
		return selection.EntryPossible, nil
	}
	producer := filter.ProducerRoot != ""
	root := input.LocalPath
	if producer {
		root = filepath.Join(root, filter.ProducerRoot)
	}
	generated := input.Provider.Generated() || producer
	if l.serialDiscovery() && !generated {
		l.refreshSources(input)
	}
	reader := l.documents
	reader.intent = filter.DocumentRole()
	l.mountQualification(&reader, input, generated)
	if reader.intent == manifest.RequiredDocuments && !reader.compact {
		// A noncompact census can skip templated names and unexpanded Lists.
		reader.borrowed = nil
		reader.compact = true
	}
	// Qualification reserves an empty enclosing path for visits outside a package.
	relative := cmp.Or(manifest.NormalizeClaimBase(path), ".")
	dir := filepath.Join(root, relative)
	if !safepath.Contains(input.LocalPath, root) || !safepath.Contains(root, dir) {
		return selection.EntryPossible, nil
	}
	body := reader.read(dir).body
	entry := reader.cache[dir]
	switch {
	case (producer || filter.SourceOwner != nil) && (body == nil || isKustomizeComponent(body)):
		return selection.EntryPossible, nil
	case entry.pathState == pathMissing:
		return selection.EntryNoMatch, nil
	// A generated artifact can copy a directory containing nested packages without a root recipe.
	case body == nil && (!generated || entry.pathState != pathDirectory || entry.file != ""):
		return selection.EntryPossible, nil
	}
	walk := traversal{
		documents: reader, policy: traversalScope, qualify: true, standalone: generated,
		sourceOwner: filter.SourceOwner,
	}
	visit := graphVisit{root: root, dir: relative, role: kustomizeinput.Resource, qualifyData: producer}
	yield := func(v graphVisit) bool { return !reader.frontierVisit(ctx, &v, &filter) }
	if !walk.walk(ctx, visit, yield) {
		return selection.EntryPossible, ctx.Err()
	}
	// Metadata-only roots require every resource leaf to prove it contains only data.
	if filter.SourceOwner == nil && generated && body != nil && !isKustomizeComponent(body) &&
		(producer || entry.recipe&recipeMetadataOnly != 0) {
		return selection.EntryDataOnly, ctx.Err()
	}
	return selection.EntryNoMatch, ctx.Err()
}

// An isolated probe may borrow immutable material but must never invalidate mounted ownership evidence.
func (l *Loader) mountQualification(reader *documentReader, input *store.SourceArtifact, isolated bool) {
	if isolated {
		// Isolated probes never publish declarations or render inputs.
		reader.skipDeclarations, reader.recordInputs = true, false
	}
	if input.SameMaterial(l.documents.artifacts[input.LocalPath], sourceMaterialFacets) {
		if !isolated && l.serialDiscovery() {
			return
		}
		reader.borrowed = l.documents.cache
	}
	share := isolated && l.serialDiscovery() && l.scopes != nil
	if share {
		if l.scopes.recipes == nil {
			l.scopes.recipes = make(map[string]builderDocument)
		}
		reader.recipes = l.scopes.recipes
	}
	reader.cache, reader.views, reader.artifacts = nil, nil, nil
	reader.setSources(map[string]*store.SourceArtifact{input.LocalPath: input})
	// Mounting invalidates the reader. Only sequential discovery can reuse
	// complete documents for the same immutable generated input.
	if share && input.Provider.Generated() && reader.intent == manifest.RequiredDocuments {
		if l.scopes.frontiers == nil {
			l.scopes.frontiers = make(map[*store.SourceArtifact]map[string]document)
		}
		reader.cache = l.scopes.frontiers[input]
		if reader.cache == nil {
			reader.cache = make(map[string]document)
			l.scopes.frontiers[input] = reader.cache
		}
	} else {
		reader.cache = make(map[string]document)
	}
}

// PathDeclarations includes indexed applications even when a declaration is not yet admitted.
func (l *Loader) PathDeclarations() iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord] {
	return func(yield func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {
		for id := range l.Index.Records {
			if !id.KindInfo().Structural && !id.CanDeclareGeneratedEntry() {
				continue
			}
			if record := l.Index.Records[id]; record.File != "" && !yield(id, record) {
				return
			}
		}
	}
}

// EntryProducerHints MUST affect ordering only. Its view includes declarations awaiting a build.
func (l *Loader) EntryProducerHints(
	ctx context.Context, input *store.SourceArtifact, operands []selection.OccurrenceFacts,
) (map[manifest.NamedResource]int, error) {
	var reader documentReader
	var seen map[string]bool
	hints := make(map[manifest.NamedResource]int)
	for i := range operands {
		operand := &operands[i]
		_, target, applies := operand.SourcePath()
		if !applies || !operand.Identity.KindInfo().Structural {
			continue
		}
		if seen == nil {
			l.refreshSources(input)
			reader = l.documents
			reader.intent = manifest.IncidentalDocuments
			reader.compact = false
			reader.skipDeclarations = true
			reader.cache = nil
			seen = make(map[string]bool)
		}
		visits := l.packageResources(input.LocalPath, target, nil)
		hint, err := reader.producerHint(ctx, visits, seen)
		if err != nil {
			return nil, err
		}
		if hint {
			hints[operand.Identity] = 1
		}
	}
	return hints, ctx.Err()
}

func (r *documentReader) producerHint(ctx context.Context, visits []graphVisit, seen map[string]bool) (bool, error) {
	for i := range visits {
		visit := &visits[i]
		readable := visit.readable || visit.deferDecode && safepath.Contains(visit.root, visit.file)
		if visit.role != kustomizeinput.Resource || visit.document != nil || !readable {
			continue
		}
		hint, known := seen[visit.file]
		if !known {
			err := r.decodeFileObjects(ctx, visit.file, manifest.ParseDocOptions{}, func(child parsedObject) {
				if kind := manifest.KindOf(child.Obj); !hint && kind.Render && !kind.Structural {
					_, hint = manifest.ProjectProducer(child.Obj, func(func([]byte) bool) {})
				}
				manifest.ReleaseDoc(child.outcome.Document)
			})
			if err != nil {
				continue
			}
			seen[visit.file] = hint
		}
		if hint {
			return true, ctx.Err()
		}
	}
	return false, ctx.Err()
}

func (r *documentReader) dataOnly(ctx context.Context, file string) bool {
	reader := *r
	reader.intent = manifest.RequiredDocuments
	reader.declarationsOnly, reader.skipDeclarations = true, false
	declarations, err := reader.completeFile(ctx, file)
	if err != nil || !declarations.Complete || len(declarations.Objects) == 0 {
		return false
	}
	for id, fingerprint := range declarations.Objects {
		if fingerprint == "" || !id.KindInfo().Data {
			return false
		}
	}
	return true
}

func (r *documentReader) frontierVisit(
	ctx context.Context, visit *graphVisit, filter *selection.EntryFilter,
) bool {
	if visit.role == kustomizeinput.File {
		return false
	}
	if visit.requiresBuild || visit.incomplete != "" || !visit.readable {
		return true
	}
	if visit.document != nil {
		// An absent filter can mean outer transformations may introduce application inputs.
		return visit.qualifyData && filter.Empty()
	}
	if visit.role != kustomizeinput.Resource {
		return false
	}
	objects, err := r.censusFile(ctx, visit.file, manifest.ParseDocOptions{})
	if err != nil {
		return true
	}
	possible := filter.SourceOwner != nil || r.cache[visit.file].possible
	if possible && (len(objects) == 0 || len(filter.Inputs) == 0) {
		return true
	}
	for i := range objects {
		child := &objects[i]
		if parsedApplication(child) ||
			filter.Projected != nil && filter.Projected(parsedFactObject(child)) {
			return true
		}
		if possible && (child.fact == nil || child.fact.facts == nil ||
			filter.PossibleReader(child.fact.Identity, child.version, child.fact.facts.reverse, parsedFactObject(child))) {
			return true
		}
	}
	return false
}

// EntryPackageReached uses the source's resource graph to establish a descendant entry.
func (l *Loader) EntryPackageReached(
	input *store.SourceArtifact,
	root string,
	owner *manifest.Kustomization,
	entry string,
) bool {
	l.refreshSources(input)
	return packageReached(input, l.packageResources(input.LocalPath, root, owner), entry)
}

func (l *Loader) packageResources(
	root, target string, ks *manifest.Kustomization,
) []graphVisit {
	l.ensureScopes()
	visit := graphVisit{root: root, dir: manifest.NormalizeClaimBase(target), role: kustomizeinput.Resource}
	resources := l.scopeWalk(&visit)
	if ks != nil && len(ks.Components) != 0 {
		resources, _ = l.scopeComponents(&visit, resources, ks)
	}
	return resources
}

func packageReached(input *store.SourceArtifact, resources []graphVisit, entry string) bool {
	for i := range resources {
		resource := &resources[i]
		if resource.reaches(input, entry) {
			return true
		}
	}
	return false
}

func (v *graphVisit) reaches(input *store.SourceArtifact, entry string) bool {
	return v.role == kustomizeinput.Resource && v.edge == kustomizeinput.Resource && v.readable &&
		safepath.Contains(entry, input.OriginPath(v.file))
}

// EnclosingPackages retains reached ancestors with a relevant declaration or an opaque recipe.
// A nil predicate excludes ordinary declarations.
func (l *Loader) EnclosingPackages(
	ctx context.Context, input *store.SourceArtifact, relative string, matches func(manifest.NamedResource) bool,
) ([]string, error) {
	var dirs []string
	entry := input.OriginPath(filepath.Join(input.LocalPath, relative))
	l.refreshSources(input)
	reader := l.documents
	reader.intent = manifest.IncidentalDocuments
	reader.declarationsOnly, reader.skipDeclarations = true, false
	for dir := relative; dir != "."; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir = filepath.Dir(dir)
		builder := reader.read(filepath.Join(input.LocalPath, dir))
		if builder.file == "" {
			continue
		}
		if builder.body == nil {
			dirs = append(dirs, filepath.ToSlash(dir))
			continue
		}
		resources := l.packageResources(input.LocalPath, dir, nil)
		if !packageReached(input, resources, entry) {
			continue
		}
		if reader.packageMayDeclare(ctx, resources, matches) {
			dirs = append(dirs, filepath.ToSlash(dir))
		}
	}
	return dirs, ctx.Err()
}

func (r *documentReader) packageMayDeclare(
	ctx context.Context, resources []graphVisit, matches func(manifest.NamedResource) bool,
) bool {
	for i := range resources {
		resource := &resources[i]
		opaque := resource.document != nil &&
			r.cache[filepath.Join(resource.root, resource.dir)].recipe&recipeResourceOnly == 0
		if opaque || resource.requiresBuild || resource.incomplete != "" || !resource.readable {
			return true
		}
		if matches == nil || resource.role != kustomizeinput.Resource || resource.document != nil {
			continue
		}
		declarations, _ := r.completeFile(ctx, resource.file)
		for id := range declarations.Objects {
			if matches(id) {
				return true
			}
		}
	}
	return false
}

// ApplicationPackage holds the authored routing evidence for an enclosing build.
type ApplicationPackage struct {
	Path          string
	Owners        []store.Child
	RequiresBuild bool
}

// ApplicationPackageScope keeps standalone declaration reads opt-in for consumers that need them.
type ApplicationPackageScope struct {
	Root, Exclude     string
	IncludeStandalone bool
}

// ApplicationPackages follows listed resource edges and retains their enclosing build context.
func (l *Loader) ApplicationPackages(
	ctx context.Context, input *store.SourceArtifact, scope ApplicationPackageScope,
) ([]store.Child, []ApplicationPackage, error) {
	reader := documentReader{intent: manifest.IncidentalDocuments}
	l.mountQualification(&reader, input, true)
	// A noncompact reader can cache just the requested document of a multi-document file.
	if !l.documents.compact {
		reader.borrowed = nil
	}
	var excluded string
	if scope.Exclude != "" {
		excluded = filepath.Join(input.LocalPath, scope.Exclude)
	}
	walk := traversal{
		documents: reader, policy: traversalScope, qualificationEntry: excluded,
		qualify: true, standalone: scope.IncludeStandalone,
	}
	var standalone []store.Child
	var packages []ApplicationPackage
	indices := map[string]int{}
	walk.walk(
		ctx,
		graphVisit{root: input.LocalPath, dir: scope.Root, role: kustomizeinput.Resource},
		func(visit graphVisit) bool {
			if visit.enclosing != "" {
				index, known := indices[visit.enclosing]
				if !known {
					index = len(packages)
					indices[visit.enclosing] = index
					packages = append(packages, ApplicationPackage{Path: visit.enclosing})
				}
				pkg := &packages[index]
				pkg.RequiresBuild = pkg.RequiresBuild || visit.requiresBuild || visit.incomplete != ""
				if pkg.RequiresBuild || visit.document != nil {
					return true
				}
				pkg.Owners = reader.applicationDeclarations(ctx, visit.file, pkg.Owners, reader.borrowed)
			} else if scope.IncludeStandalone && visit.readable {
				// Standalone declarations need the original document as well as the object.
				standalone = reader.applicationDeclarations(ctx, visit.file, standalone, nil)
			}
			return true
		},
	)
	packages = slices.DeleteFunc(packages, func(pkg ApplicationPackage) bool {
		return !pkg.RequiresBuild && len(pkg.Owners) == 0
	})
	return standalone, packages, ctx.Err()
}

func (r *documentReader) applicationDeclarations(
	ctx context.Context, path string, into []store.Child, cached map[string]document,
) []store.Child {
	doc := cached[path]
	children := doc.objects
	if children == nil || doc.unprepared || doc.decodeErr != nil || doc.deferred != nil ||
		!covers(doc.coverage, r.intent) || doc.sourceRoot != r.mountedRoot(path) {
		children, _ = r.fileObjects(ctx, path, manifest.ParseDocOptions{})
	}
	for i := range children {
		// A full file read omits unresolved identities and keeps Lists unexpanded.
		if o := children[i].fact; o != nil && (o.facts.collection || o.facts.uncertain) {
			continue
		}
		if kind := manifest.KindOf(children[i].Obj); kind.Runnable && kind.Structural {
			into = append(into, children[i].Child)
		}
	}
	return into
}

// EntryContributorSides projects contributing file occurrences onto the requested path.
func EntryContributorSides(input *store.SourceArtifact, entry string, files []string) []bool {
	sides := make([]bool, len(files))
	for i, file := range files {
		sides[i] = safepath.Contains(entry, input.OriginPath(filepath.Join(input.LocalPath, file)))
	}
	return sides
}
