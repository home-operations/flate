package loader

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *Loader) buildProductions(
	ctx context.Context,
	repoRoot string,
	emittedFiles map[string][]manifest.NamedResource,
) error {
	if repoRoot == "" {
		return nil
	}
	b := &selfProduceBuilder{
		idx: l.Index, store: l.Store, reader: l.documents,
		emittedFiles: emittedFiles, locations: l.locations,
	}
	var generators []generatorRecord
	incomplete := map[manifest.NamedResource][]string{}
	var declarations productionDeclarations
	prepared := map[string][]store.Child{}
	preparedOwners := map[manifest.NamedResource]manifest.NamedResource{}
	pinned := l.pinnedProductionOwners()
	remaining := map[string]struct{}{}
	l.scanRemainingGenerators(b, remaining)
	record := func(ctx context.Context, v graphVisit) error {
		if b.scanExclusions && new(l.documents).scanExcluded(v.file) {
			return nil
		}
		if !l.recordProductionInput(&v, repoRoot, pinned, incomplete) {
			return nil
		}
		if v.document != nil {
			delete(remaining, filepath.Dir(v.file))
		}
		if v.role != kustomizeinput.Resource {
			return nil
		}
		if l.documents.cache[v.file].selected {
			l.recordPreparedProductions(b, &v, prepared[v.coordinate], preparedOwners)
			return nil
		}
		if v.document != nil {
			l.recordGraphGenerators(&v, &generators)
			return nil
		}
		return declarations.recordVisit(ctx, l, b, new(v))
	}
	l.prepareBuiltProductions(b, repoRoot, prepared, preparedOwners)
	if err := declarations.recordContributions(ctx, l, b, record); err != nil {
		return err
	}
	if l.documents.compact {
		l.recordContributionRoots()
	}

	l.warnIncompleteProductions(incomplete)

	for _, dir := range l.unreachedGeneratorRoots(repoRoot, remaining) {
		root := graphVisit{root: repoRoot, dir: dir}
		l.visitScope(new(root), false)
		contribution := &l.scopes.contributions[len(l.scopes.contributions)-1]
		if err := declarations.recordStandalone(ctx, b, record, contribution); err != nil {
			return err
		}
	}
	l.recordUnownedProductions(b)
	if b.err != nil {
		return b.err
	}
	return b.finalizeTargets(ctx, l, generators)
}

func (l *Loader) addGenerated(ctx context.Context, generators []generatorRecord) error {
	for i := range generators {
		if err := l.addGenerator(ctx, &generators[i]); err != nil {
			return err
		}
	}
	return nil
}

func (l *Loader) addGenerator(ctx context.Context, r *generatorRecord) error {
	// Generator names are indexed before suffix hashing, including failed inputs.
	id := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: r.namespace, Name: r.args.Name}
	if r.isConfigMap {
		id.Kind = manifest.KindConfigMap
	}
	record := l.Index.Records[id]
	if record.File == "" {
		record.File = l.fileCoordinate(r.file)
	}
	p := manifest.Production{Owner: r.owner, Source: r.source, File: l.fileCoordinate(r.file)}
	if owner := l.Store.GetObject(r.owner); owner != nil {
		if source, _, applies := owner.SourcePath(); applies {
			p.Source = source
		}
	}
	if !slices.Contains(record.Productions, p) {
		record.Productions = append(record.Productions, p)
	}
	l.Index.Records[id] = record
	if l.documents.compact && !l.Options.Session.Snapshot().Output(manifest.NamedResource{}) {
		return nil
	}
	generated, err := r.materialize(ctx, &l.Options)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, errRemoteInputs) {
			return err
		}
		slog.Debug("loader: skipping generator input", "file", r.file, "generator", r.args.Name, "error", err)
		return nil
	}
	//nolint:errcheck // Generator materialization must panic if it produces a non-Data object.
	data := generated.child.Obj.(manifest.Data)
	record.ReferenceData = append(
		record.ReferenceData,
		manifest.ReferenceData{
			Production: p, OfflineData: data, Warnings: generated.child.Warnings,
			Keys: generated.keys,
		},
	)
	l.Index.Records[id] = record
	return nil
}

type graphContext struct {
	root, dir, namespace, fallback string
	enclosing                      string
	namePrefix, nameSuffix         string
	pluginRoot                     string
	role, edge                     kustomizeinput.Role
	deferMaterialization           bool
	checkMetadata                  bool
	deferDecode                    bool
	entryResources                 bool
	throughComponent               bool
	requiresBuild                  bool
}

type graphVisit struct {
	graphContext

	file, origin       string
	localFile          string
	prefix, coordinate string
	owner              manifest.NamedResource
	source             manifest.NamedResource
	input              int
	localBase          string
	incomplete         string
	document           *types.Kustomization
	readable           bool
	membershipOnly     bool
}

func (v *graphVisit) resourceAt(file string) bool {
	return v.role == kustomizeinput.Resource && (v.file == file || v.origin != "" && v.origin == file)
}

func (v *graphVisit) localCoordinate() string {
	if v.localBase == "" || v.coordinate == v.prefix {
		return v.localBase
	}
	local := strings.TrimPrefix(v.coordinate, v.prefix+"/")
	if v.localBase == "." {
		return local
	}
	return path.Join(v.localBase, local)
}

type producerDeclaration struct {
	obj                manifest.BaseManifest
	fact               *authoredOccurrence
	targets            []manifest.ProducerTarget
	identity           manifest.NamedResource
	authored           manifest.NamedResource
	visit              graphVisit
	substituteDisabled bool
	needsCandidates    bool
}

func (d *producerDeclaration) project(projectReferences bool) {
	namespace := d.identity.Namespace
	obj := d.obj
	needsCandidates := obj != nil && manifest.ProducerNeedsCandidates(obj)
	deriveTargets := obj != nil
	if d.fact != nil && !needsCandidates {
		facts := d.fact.facts
		d.substituteDisabled = facts.substituteDisabled
		needsCandidates = facts.needsCandidates
		deriveTargets = needsCandidates || len(facts.authoredTargets) != 0 && d.authored.Namespace != namespace
		if !deriveTargets {
			d.targets = facts.authoredTargets
		}
		if deriveTargets || projectReferences && obj == nil {
			obj = facts.catalog
		}
	}
	if obj == nil {
		return
	}

	namespaceChanged := obj.Named().Namespace != namespace
	if deriveTargets && d.fact == nil && !needsCandidates && !projectReferences {
		d.targets = manifest.ProducerTargets(obj)
		// A known non-producer MUST stay allocation-free on repeated visits.
		deriveTargets = namespaceChanged && len(d.targets) != 0
	}
	if namespaceChanged && (projectReferences || deriveTargets) {
		obj = obj.WithNamespace(namespace)
	}
	d.obj, d.needsCandidates = obj, needsCandidates
	if deriveTargets && !needsCandidates {
		d.targets = manifest.ProducerTargets(obj)
	}
}

func (d *producerDeclaration) producerTargets(candidates []manifest.NamedResource) []manifest.ProducerTarget {
	if d.needsCandidates {
		return manifest.ProducerTargets(d.obj, candidates...)
	}
	return d.targets
}

type pendingProduction struct {
	target     manifest.ProducerTarget
	production manifest.Production
}

type selfProduceBuilder struct {
	reader         documentReader
	idx            *manifest.DiscoveryIndex
	emittedFiles   map[string][]manifest.NamedResource
	store          *store.Store
	locations      map[manifest.NamedResource]authoredOccurrence
	scanExclusions bool
	err            error
	// Indirection keeps queue growth from escaping unrelated builder fields.
	pending *[]pendingProduction
}

func (b *selfProduceBuilder) recordProduced(
	ctx context.Context,
	vArg *graphVisit,
	declarations []producerDeclaration,
	l *Loader,
) ([]producerDeclaration, error) {
	pr := productionRecorder{visit: *vArg}
	pr.coordinate = cmp.Or(pr.visit.localCoordinate(), pr.visit.coordinate)
	pr.declarations = declarations
	record := func(child parsedObject, version string) {
		pr.record(b, l, new(child), version)
	}
	reader := b.reader
	if cached := reader.cache[pr.visit.file]; cached.objects != nil {
		reader.intent = cached.coverage
	}
	var objects []parsedObject
	var err error
	if reader.compact {
		objects, err = reader.censusFile(ctx, pr.visit.file, manifest.ParseDocOptions{})
	} else {
		objects, err = reader.fileObjects(ctx, pr.visit.file, manifest.ParseDocOptions{})
	}
	if err != nil {
		return pr.declarations, err
	}

	{
		objValues := objects
		for objIndex := range objValues {
			obj := objValues[objIndex]
			if obj.outcome.Err == nil {
				record(obj, obj.version)
			}
		}
	}
	return pr.declarations, pr.projectionErr
}

func (b *selfProduceBuilder) joinProductions(
	ctx context.Context,
	declarations []producerDeclaration,
	scope []graphVisit,
) {
	if len(declarations) == 0 {
		return
	}
	var candidates []manifest.NamedResource
	{
		vValues4 := scope
		for vIndex4 := range vValues4 {
			v := vValues4[vIndex4]
			if v.role != kustomizeinput.Resource || v.document != nil || !v.readable ||
				b.scanExclusions && new(b.reader).scanExcluded(v.file) {
				continue
			}
			record := func(child store.Child) {
				b.collectProducerReferences(&child, &v, &candidates)
			}
			reader := b.reader
			if cached := reader.cache[v.file]; cached.objects != nil {
				reader.intent = cached.coverage
			}
			objects, err := reader.fileObjects(ctx, v.file, manifest.ParseDocOptions{})
			if err != nil {
				if b.err == nil {
					b.err = err
				}
				continue
			}
			{
				objValues2 := objects
				for objIndex2 := range objValues2 {
					obj := objValues2[objIndex2]
					if obj.outcome.Err == nil {
						record(obj.Child)
					}
				}
			}
		}
	}
	slices.SortFunc(candidates, manifest.NamedResource.Compare)
	candidates = slices.Compact(candidates)
	{
		declarationValues := declarations
		for declarationIndex := range declarationValues {
			declaration := declarationValues[declarationIndex]
			b.recordProducer(new(declaration), candidates)
		}
	}
}

func (b *selfProduceBuilder) recordProducer(declarationArg *producerDeclaration, candidates []manifest.NamedResource) {
	declaration := *declarationArg
	obj, authored, v := declaration.obj, declaration.authored, declaration.visit
	projected := declaration.identity
	if v.owner == (manifest.NamedResource{}) &&
		(manifest.KindOf(obj).Runnable || declaration.fact != nil && projected.KindInfo().Runnable) {
		// Application contributions record their readers before standalone scopes are joined.
		if hasOtherFileOwner(b.idx, projected, cmp.Or(v.localCoordinate(), v.coordinate)) {
			return
		}
		v.owner = projected
	}
	targets, disabled := declaration.producerTargets(candidates), declaration.substituteDisabled
	production := manifest.Production{
		Owner: v.owner, Declaration: projected, Authored: authored,
		Source: v.source, File: cmp.Or(v.localCoordinate(), v.coordinate),
	}
	uncertain := manifest.HasEnvsubstReference(projected.Name) || manifest.HasEnvsubstReference(projected.Namespace)
	for _, target := range targets {
		p := production
		if manifest.HasEnvsubstReference(target.Name) || manifest.HasEnvsubstReference(target.Namespace) ||
			uncertain && !disabled {
			if disabled {
				continue
			}
			if b.pending == nil {
				b.pending = new([]pendingProduction)
			}
			*b.pending = append(*b.pending, pendingProduction{target: target, production: p})
			continue
		}
		if uncertain {
			p.Declaration, p.Authored = manifest.NamedResource{}, manifest.NamedResource{}
		}
		b.recordTarget(&target, &p)
	}
}

func (b *selfProduceBuilder) recordTarget(target *manifest.ProducerTarget, p *manifest.Production) {
	kind := target.KindInfo()
	if target.Name == "" || target.Namespace == "" && kind.Namespaced() {
		return
	}
	r := b.idx.Records[target.NamedResource]
	if !slices.Contains(r.Productions, *p) {
		r.Productions = append(r.Productions, *p)
	}
	if kind.Data && !slices.ContainsFunc(
		r.ReferenceData,
		func(candidate manifest.ReferenceData) bool { return candidate.Production == *p },
	) {
		r.ReferenceData = append(
			r.ReferenceData,
			manifest.ReferenceData{Production: *p, Keys: target.Keys},
		)
	}
	b.idx.Records[target.NamedResource] = r
	if p.Owner != (manifest.NamedResource{}) && p.Declaration != (manifest.NamedResource{}) {
		b.recordDeclarationProduction(p.Authored, p.Declaration, p)
	}
}

func (b *selfProduceBuilder) finalizeTargets(ctx context.Context, l *Loader, generators []generatorRecord) error {
	if err := l.addGenerated(ctx, generators); err != nil {
		return err
	}
	if b.pending == nil {
		return nil
	}
	resolution := substitutionResolution{loader: l}
	for i := range *b.pending {
		pending := &(*b.pending)[i]
		target := pending.target
		production := pending.production
		known := resolution.resolveIdentity(ctx, production.Owner, &target.NamedResource)
		if !resolution.resolveIdentity(ctx, production.Owner, &production.Declaration) {
			production.Declaration, production.Authored = manifest.NamedResource{}, manifest.NamedResource{}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if known {
			b.recordTarget(&target, &production)
		}
	}
	return nil
}

func appendUniqueProducer[T comparable](dst []T, v T) []T {
	if slices.Contains(dst, v) {
		return dst
	}
	return append(dst, v)
}

func (b *selfProduceBuilder) collectProducerReferences(
	child *store.Child,
	v *graphVisit,
	candidates *[]manifest.NamedResource,
) {
	obj := child.Obj
	if obj == nil {
		return
	}
	ns := manifest.Resolve(obj.Named(), v.namespace, v.fallback).Namespace
	if ns != obj.Named().Namespace {
		obj = obj.WithNamespace(ns)
	}
	if v.deferMaterialization && !b.reader.cache[v.file].loaded && b.store.GetObject(obj.Named()) == nil {
		return
	}
	for ref := range manifest.References(obj, manifest.ReferenceRelations) {
		*candidates = append(*candidates, ref.NamedResource)
	}
}

func (b *selfProduceBuilder) recordDeclarationProduction(
	authored manifest.NamedResource,
	projected manifest.NamedResource,
	production *manifest.Production,
) {
	for _, producer := range []manifest.NamedResource{authored, projected} {
		if producer.Name == "" || manifest.HasEnvsubstReference(producer.Name) ||
			manifest.HasEnvsubstReference(producer.Namespace) {
			continue
		}
		r := b.idx.Records[producer]
		if slices.Contains(r.Productions, *production) {
			continue
		}
		r.Productions = append(r.Productions, *production)
		b.idx.Records[producer] = r
	}
}

func (d *producerDeclaration) hasApplicationOwner() bool {
	return d.visit.owner != (manifest.NamedResource{}) && d.visit.owner != d.identity
}

func (b *selfProduceBuilder) recordApplication(l *Loader, declaration *producerDeclaration) {
	if !declaration.hasApplicationOwner() {
		return
	}
	var application manifest.EntryApplication
	var valid bool
	if declaration.fact == nil {
		application, valid = manifest.ApplicationFor(declaration.obj)
	} else {
		facts := declaration.fact.occurrencePath
		application, valid = manifest.EntryApplication{Source: facts.source, Path: facts.path}, facts.application
	}
	if !valid {
		return
	}
	view := l.physicalView()
	if !view.applicationFacts(l.Store, application.Source, application.Path).SameEntryOrigin {
		return
	}
	relative, _ := filepath.Rel(l.SourceRoot, l.entryPath)
	entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, filepath.ToSlash(relative), manifest.NamedResource{}).
		Named()
	production := manifest.Production{
		Owner:       declaration.visit.owner,
		Declaration: declaration.identity,
		Authored:    declaration.authored,
		Source:      declaration.visit.source,
		File:        cmp.Or(declaration.visit.localCoordinate(), declaration.visit.coordinate),
	}
	record := b.idx.Records[entry]
	if !slices.Contains(record.Productions, production) {
		record.Productions = append(record.Productions, production)
		b.idx.Records[entry] = record
	}
}

// A generated installer can be indexed only after its producer's templates have been projected.
// An authored entry MUST NOT wait on its own descendants.
func (l *Loader) excludeEntryDescendants() {
	if l.nativeEntry == nil {
		return
	}
	entry := l.nativeEntry.Named()
	record := l.Index.Records[entry]
	if len(record.Productions) == 0 {
		return
	}
	record.Productions = slices.DeleteFunc(record.Productions, func(p manifest.Production) bool {
		var lineage []manifest.NamedResource
		for id := p.Owner; id != (manifest.NamedResource{}) && !slices.Contains(lineage, id); {
			owner := l.Index.Records[id]
			if owner.Parent == entry || owner.Path != "" && safepath.Contains(l.entryPath, owner.Path) {
				return true
			}
			lineage, id = append(lineage, id), owner.Parent
		}
		return false
	})
	l.Index.Records[entry] = record
}
