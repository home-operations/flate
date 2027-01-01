package loader

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/safepath"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// PromoteOptions binds acquisition to an exact source and captured generation.
type PromoteOptions struct {
	Record    manifest.Production
	Reads     *store.ReadSet
	Documents []store.Child
}

// Promote acquires exact children; callers must admit the generation before publication.
func Promote(
	ctx context.Context,
	st *store.Store,
	id manifest.NamedResource,
	opts PromoteOptions, //nolint:gocritic // The public acquisition owns a value snapshot of its captured generation.
) ([]store.Child, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if st == nil || opts.Record.Path == "" && opts.Documents == nil {
		return nil, nil
	}
	if object, policy := st.Lookup(id); object != nil && policy.Root {
		return nil, nil
	}
	record := opts.Record
	authored := record.Authored
	if authored == (manifest.NamedResource{}) {
		authored = id
	}
	children, err := promotionDocuments(ctx, st, &opts)
	if err != nil {
		return nil, err
	}
	var acquired []store.Child
	for i := range children {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		child := children[i]
		original := child.Obj.Named()
		if !projectPromotionChild(&child, id, authored, opts.Documents == nil) {
			continue
		}
		if existing, policy := st.Lookup(child.Obj.Named()); existing != nil && policy.Root {
			continue
		}
		child.SourceSupport = record.Source
		if len(child.Productions) == 0 {
			production := record
			production.Authored = original
			child.Productions = []manifest.Production{production}
		}
		acquired = append(acquired, child)
	}
	return acquired, nil
}

func projectPromotionChild(child *store.Child, id, authored manifest.NamedResource, parsed bool) bool {
	if !parsed {
		return true
	}
	original := child.Obj.Named()
	if original == id && authored != id {
		return false
	}
	if original == authored && authored.Namespace != id.Namespace {
		child.Obj = child.Obj.WithNamespace(id.Namespace)
	}
	return true
}

func promotionDocuments(ctx context.Context, st *store.Store, opts *PromoteOptions) ([]store.Child, error) {
	if opts.Documents != nil {
		return opts.Documents, nil
	}
	reader := documentReader{}
	var sources sourceReader = st
	if opts.Reads != nil {
		sources = opts.Reads
	}
	source := opts.Record.Source
	mounted := map[string]*store.SourceArtifact{}
	mountSource(mounted, sources.GetArtifact(source, store.ArtifactContent))
	reader.setSources(mounted)
	children, err := reader.parseFile(ctx, opts.Record.Path, manifest.ParseDocOptions{DefaultNamespace: ""})
	if err == nil {
		return children, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	slog.Debug("loader: promote re-parse failed", "path", opts.Record.Path, "err", err)
	return nil, nil
}

// BuiltInput binds prepared documents and observed source-relative reads to their ordinary producer.
type BuiltInput struct {
	Root          string
	Owner, Source manifest.NamedResource
	Reads         map[string]bool
	// BuiltInventory leaves Support with the caller. RegisterBuilt takes it for other outcomes.
	Support *store.ReadSet
	// PrepareDocuments stamps a private authored document for comparison with build output.
	PrepareDocuments func(manifest.BaseManifest, []manifest.DocOccurrence)
}

// BuiltPublication distinguishes reusable inventory from an installed declaration batch.
type BuiltPublication uint8

// Publication progresses from rejection through reusable inventory to installed declarations.
const (
	BuiltRejected BuiltPublication = iota
	BuiltInventory
	BuiltRegistered
)

// RegisterBuilt MUST receive immutable build output and retire support in publication order.
// Callers MUST treat the returned inventory as immutable because it can share loader storage.
// The returned inventory includes children outside the publication scope.
func (l *Loader) RegisterBuilt(
	ctx context.Context,
	input BuiltInput, //nolint:gocritic // The SDK requires an independent input value for each registration.
	docs []store.Child,
) (BuiltPublication, []store.Child, error) {
	retained := false
	defer func() {
		if !retained {
			l.Store.Retire(input.Support)
		}
	}()
	switch err := ctx.Err(); {
	case err != nil:
		return BuiltRejected, nil, err
	case l.frozen || input.Support == nil || !input.Support.Valid():
		return BuiltRejected, nil, nil
	}
	scope, allowed := l.EntryScope(input.Owner), len(docs)
	var scoped []store.Child
	if scope != nil {
		// Capture scope before admission can change its support. Keep the inventory's child indexes.
		scoped = slices.Clone(docs)
	}
	for i := range scoped {
		if !scope.IncludesDeclaration(scoped[i].Obj.Named()) {
			scoped[i] = store.Child{}
			allowed--
		}
	}
	previous := l.builtBatches[input.Owner]
	root := input.Root
	var inputs builtInputs
	scopeRoot, builder := l.SourceRoot, filepath.ToSlash(root)
	if filepath.IsAbs(root) {
		sourceRoot := cmp.Or(new(l.documents).mountedRoot(root), l.SourceRoot, root)
		var admitted bool
		var err error
		scopeRoot, admitted, err = l.admitBuiltRoot(ctx, &input, sourceRoot)
		switch {
		case err != nil || !input.Support.Valid():
			return BuiltRejected, nil, err
		case !admitted && previous != nil && previous.input.Support == input.Support:
			retained = true
			return BuiltRegistered, docs, nil
		case !admitted:
			retained = true
			return BuiltInventory, docs, nil
		}
		rel, _ := filepath.Rel(sourceRoot, root)
		inputs = l.selectBuiltInputs(sourceRoot, rel, &input, map[string]bool{})
		builder = l.fileCoordinate(cmp.Or(l.documents.read(root).file, root))
	}
	docs = l.replaceBuiltRecords(
		&builtBatch{input: &input, documents: scoped, builder: builder},
		docs,
		&inputs,
		allowed,
	)
	if filepath.IsAbs(root) {
		rebuild := previous != nil && previous.input.Root != root || !input.Support.Valid()
		l.refreshNativeBuildFacts(root, rebuild)
	}
	l.scopes.complete = false
	err := l.admit(ctx, scopeRoot, nil)
	retained = input.Support.Valid()
	if previous != nil && previous.input.Support != input.Support {
		l.Store.Retire(previous.input.Support)
	}
	if !retained {
		return BuiltRejected, nil, err
	}
	return BuiltRegistered, docs, err
}

type retainedBuiltChild struct {
	authored store.Child
	reuse    bool
}

func (l *Loader) replaceBuiltRecords(
	batch *builtBatch, docs []store.Child, inputs *builtInputs, allowed int,
) []store.Child {
	input, scoped := batch.input, batch.documents
	published := scoped[:0]
	records := make([]manifest.DiscoveryRecord, 0, allowed)
	locations := make([]authoredOccurrence, 0, allowed)
	retainedChildren := map[manifest.NamedResource]retainedBuiltChild{}
	private := false
	for i := range docs {
		if len(scoped) != 0 && scoped[i].Obj == nil {
			continue
		}
		child := &docs[i]
		id := child.Obj.Named()
		record, authored := l.builtRecord(input, child, inputs, batch.builder)
		declaration := l.reusableBuiltDeclaration(input.Owner, id, &record, child)
		retained := retainedBuiltChild{authored: authored, reuse: declaration != nil}
		record.Declaration = cmp.Or(declaration, record.Declaration)
		if child.Obj != record.Declaration {
			if !private {
				docs = slices.Clone(docs)
				private = true
			}
			child = &docs[i]
			child.Obj = record.Declaration
		}
		if scoped != nil {
			published = append(published, *child)
		}
		records = append(records, record)
		locations = append(locations, l.locations[id])
		if authored.Obj != nil || retained.reuse {
			retainedChildren[id] = retained
		}
	}
	if scoped == nil {
		published = docs
	} else {
		clear(scoped[len(published):])
	}
	l.removeReplacedRecords(input, retainedChildren, inputs.selected)
	for i := range published {
		if locations[i].Declaration != (occurrenceID{}) {
			l.locations[published[i].Obj.Named()] = locations[i]
		}
	}
	input.Reads = maps.Clone(input.Reads)
	// Directory membership and node-kind probes MUST NOT claim descendant content.
	maps.DeleteFunc(input.Reads, func(_ string, exact bool) bool { return !exact })
	batch.documents = published
	l.publishBuiltRecords(batch, records, retainedChildren)
	return docs
}

func (l *Loader) reusableBuiltDeclaration(
	owner, id manifest.NamedResource, record *manifest.DiscoveryRecord, child *store.Child,
) manifest.BaseManifest {
	built := l.builtRoots[id]
	if built.batch == nil {
		return nil
	}
	previous, _ := l.Index.Lookup(id)
	old := &built.batch.documents[built.index]
	if previous.BuilderOwner != owner || previous.Declaration != old.Obj || !previous.Equal(*record) ||
		!store.SameDeclarationContent(old, child) {
		return nil
	}
	if !slices.EqualFunc(old.Warnings, child.Warnings, func(a, b manifest.Warning) bool {
		return a.Subject == b.Subject && a.Count == b.Count
	}) {
		return nil
	}
	return old.Obj
}

func (l *Loader) builtRecord(
	input *BuiltInput,
	child *store.Child,
	inputs *builtInputs,
	builder string,
) (manifest.DiscoveryRecord, store.Child) {
	obj := child.Obj
	id := obj.Named()
	record := manifest.DiscoveryRecord{
		Declaration: obj, File: builder, Builder: builder, BuilderOwner: input.Owner, Inputs: inputs.inputs,
	}
	var authored store.Child
	raw, _ := l.Index.Lookup(id)
	if occurrence, found := l.locations[id]; found && occurrence.facts.collection {
		raw = manifest.DiscoveryRecord{}
	}
	_, read := slices.BinarySearch(inputs.inputs, raw.File)
	sameOwner := raw.BuilderOwner == (manifest.NamedResource{}) || raw.BuilderOwner == input.Owner
	sameDeclaration := raw.Authored == id && sameOwner
	if !filepath.IsAbs(input.Root) || !read && !sameDeclaration {
		raw = manifest.DiscoveryRecord{}
	}
	same := false
	if raw.File != "" {
		original := l.IndexedObject(id, raw)
		if raw.Authored != (manifest.NamedResource{}) && original.Obj != nil {
			authored = original
			l.retainBuiltDeclaration(&record, &raw, id)
		}
		same = manifest.Equal(obj, original.Obj)
		if !same {
			same = l.builtInputsUnchanged(&raw, input, inputs)
		}
		if !same && original.Obj != nil && input.PrepareDocuments != nil {
			same = l.stampedBuiltEqual(child, &original, input)
		}
	}
	if same {
		record.File = raw.File
	}
	if same && raw.File != raw.Builder {
		record.Inputs = inputs.shared
	}
	if raw.Authored == id {
		record.Authored = id
	}
	l.setBuiltProduction(&record, obj, id, input)
	return record, authored
}

// BuiltChildren requires current construction membership and the original preparation capture.
func (l *Loader) BuiltChildren(root string, owner manifest.NamedResource, reads *store.ReadSet) ([]store.Child, bool) {
	batch := l.builtBatches[owner]
	if batch == nil || batch.input.Root != root {
		return nil, false
	}
	return l.currentBuilt(batch, reads, batch.documents)
}

func (l *Loader) currentBuilt(
	batch *builtBatch,
	reads *store.ReadSet,
	built []store.Child,
) ([]store.Child, bool) {
	input := batch.input
	owner := input.Owner
	if l.frozen || l.builtBatches[owner] != batch {
		return nil, false
	}
	support := input.Support
	if reads == nil || !support.Valid() || !reads.Matches(support) || !support.Valid() {
		return nil, false
	}
	builder := batch.builder
	children := make([]store.Child, 0, len(built))
	for i := range built {
		child := built[i]
		id := child.Obj.Named()
		if id == owner {
			continue
		}
		record, ok := l.Index.Lookup(id)
		if !ok || record.Declaration != child.Obj || record.Builder != builder || record.BuilderOwner != owner ||
			!l.roots.get(id).independent() &&
				!slices.ContainsFunc(record.Productions, func(production manifest.Production) bool {
					return production.Owner == owner && production.Source == input.Source &&
						production.File == record.File && production.Path == "" &&
						production.Declaration == (manifest.NamedResource{})
				}) {
			return nil, false
		}
		if current, policy := reads.Lookup(id); current != nil && policy.Supplied() &&
			reads.GetDeclaration(id) == current && current != record.Declaration {
			continue
		}
		if !reads.SourceAdmission(id, input.Source) {
			return nil, false
		}
		child.Obj, child.Productions, child.SourceSupport = record.Declaration, record.Productions, input.Source
		children = append(children, child)
	}
	if !support.Valid() || !reads.Valid() {
		return nil, false
	}
	return children, true
}

// PromotionDocuments returns the immutable indexed batch used to promote id.
func (l *Loader) PromotionDocuments(id manifest.NamedResource) []store.Child {
	r, ok := l.Index.Lookup(id)
	if !ok {
		return nil
	}
	if r.Builder == "" {
		if r.Declaration != nil {
			if child := l.IndexedObject(id, r); child.Obj != nil {
				return []store.Child{child}
			}
		}
		return nil
	}
	if l.registeredRoot(id, &r) == "" {
		return nil
	}
	return l.builtRoots[id].batch.documents
}

func (l *Loader) registeredRoot(id manifest.NamedResource, record *manifest.DiscoveryRecord) string {
	built := l.builtRoots[id]
	batch := built.batch
	if batch == nil {
		return ""
	}
	input := batch.input
	if input == nil || input.Support == nil || !input.Support.Valid() ||
		input.Owner != record.BuilderOwner {
		return ""
	}
	if l.builtBatches[input.Owner] != batch || batch.documents[built.index].Obj != record.Declaration ||
		batch.builder != record.Builder {
		return ""
	}
	return input.Root
}

// PreparedObject captures only the requested indexed document and its build support.
func (l *Loader) PreparedObject(id manifest.NamedResource, reads *store.ReadSet) (store.Child, bool) {
	record, _ := l.Index.Lookup(id)
	if record.Builder == "" {
		return store.Child{}, false
	}
	child := l.candidates[id]
	root := l.registeredRoot(id, &record)
	if child.Obj != record.Declaration {
		if root == "" {
			return store.Child{}, false
		}
		child = l.builtRoots[id].batch.documents[l.builtRoots[id].index]
	}
	if root != "" && reads != nil && child.Obj != nil {
		children, current := l.currentBuilt(l.builtRoots[id].batch, reads, []store.Child{child})
		if len(children) != 0 {
			return children[0], current
		}
	}
	return child, false
}

// Producer captures MUST survive another producer's build of the same directory.
type builtBatch struct {
	input     *BuiltInput
	documents []store.Child
	builder   string
}

type builtRoot struct {
	batch *builtBatch
	index int
}

type builtInputs struct {
	inputs, shared []string
	selected       map[string]bool
}

func (l *Loader) selectBuiltInputs(
	sourceRoot, rel string,
	inputValue *BuiltInput,
	selected map[string]bool,
) builtInputs {
	input := *inputValue
	var inputs, shared []string
	{
		walkVisits := l.scopeWalk(
			new(graphVisit{root: sourceRoot, dir: filepath.ToSlash(rel), source: input.Source, owner: input.Owner}),
		)
		for walkIndex := range walkVisits {
			visit := walkVisits[walkIndex]

			for _, file := range []string{visit.coordinate, visit.localCoordinate()} {
				if file == "" {
					continue
				}
				inputs = append(inputs, file)
				if visit.role != kustomizeinput.Resource || visit.document != nil {
					shared = append(shared, file)
				}
			}
			if visit.role != kustomizeinput.Resource {
				continue
			}

			selected[visit.file] = true
			cached := l.documents.cache[visit.file]
			cached.selected = true
			l.documents.cache[visit.file] = cached
			if visit.document != nil {
				dir := filepath.Dir(visit.file)
				cached := l.documents.cache[dir]
				cached.selected = true
				l.documents.cache[dir] = cached
			}
		}
	}
	slices.Sort(inputs)
	slices.Sort(shared)
	return builtInputs{inputs: slices.Compact(inputs), shared: slices.Compact(shared), selected: selected}
}

func (l *Loader) removeReplacedRecords(
	inputValue *BuiltInput,
	retainedChildren map[manifest.NamedResource]retainedBuiltChild,
	selected map[string]bool,
) {
	input := *inputValue
	l.removeBuiltBatch(&input, retainedChildren)
	// Readiness support does not own the authored declarations used by the requested entry.
	if l.EntryScope(input.Owner).RetainsPrerequisites() {
		return
	}
	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for id, record := range l.Index.Files() {
		if id == input.Owner {
			continue
		}
		if record.Builder != "" && record.BuilderOwner != input.Owner {
			continue
		}
		if _, retained := retainedChildren[id]; retained {
			continue
		}
		if record.Builder == "" && slices.ContainsFunc(record.Productions, func(production manifest.Production) bool {
			return production.Owner != (manifest.NamedResource{}) && production.Owner != input.Owner
		}) {
			record.Productions = slices.DeleteFunc(
				slices.Clone(record.Productions),
				func(production manifest.Production) bool {
					return production.Owner == input.Owner
				},
			)
			l.Index.Records[id] = record
			continue
		}
		if record.Path == "" || !selected[record.Path] {
			continue
		}
		if existing := l.Store.GetObject(
			id,
		); existing != nil && l.Store.GetArtifact(id, store.ArtifactContent) == nil &&
			(existing == l.admitted[id] || existing == l.IndexedObject(id, record).Obj) {
			l.Store.DeleteObject(id)
		}
		delete(l.Index.Records, id)
		delete(l.locations, id)
		delete(l.candidates, id)
		delete(l.admitted, id)
	}
}

func (l *Loader) removeBuiltBatch(input *BuiltInput, retainedChildren map[manifest.NamedResource]retainedBuiltChild) {
	previous := l.builtBatches[input.Owner]
	if previous == nil {
		return
	}
	batch := previous.documents
	for i := range batch {
		child := &batch[i]
		id := child.Obj.Named()
		record, ok := l.Index.Lookup(id)
		if !ok || id == input.Owner || record.Declaration != child.Obj || record.BuilderOwner != input.Owner {
			continue
		}
		if _, retained := retainedChildren[id]; retained {
			continue
		}
		if existing := l.Store.GetObject(id); existing != nil &&
			l.Store.GetArtifact(id, store.ArtifactContent) == nil &&
			(existing == l.candidates[id].Obj || existing == l.admitted[id]) {
			l.Store.DeleteObject(id)
		}
		delete(l.Index.Records, id)
		delete(l.locations, id)
		delete(l.candidates, id)
		delete(l.admitted, id)
	}
	for i := range batch {
		id := batch[i].Obj.Named()
		if l.builtRoots[id].batch == previous && id != input.Owner {
			delete(l.builtRoots, id)
		}
	}
}

func (l *Loader) retainBuiltDeclaration(
	record *manifest.DiscoveryRecord,
	rawValue *manifest.DiscoveryRecord,
	id manifest.NamedResource,
) {
	raw := *rawValue
	if l.documents.compact && !l.documents.eager {
		record.Authored, record.Path = raw.Authored, raw.Path
		if raw.Authored != id {
			record.File = raw.File
		}
		record.Productions = slices.Clone(raw.Productions)
	}
}

func (l *Loader) stampedBuiltEqual(child, original *store.Child, input *BuiltInput) bool {
	obj := child.Obj
	parent := l.CatalogObject(input.Owner)
	if !manifest.KindOf(parent).Parent {
		return false
	}
	doc := original.Doc
	if doc == nil {
		// Output comparison ignores ownership labels. Common metadata still needs the parent's stamp.
		if policy := parent.EmissionPolicy(); len(policy.Labels) == 0 && len(policy.Annotations) == 0 {
			if same, _ := manifest.OutputEqual(obj, original.Obj, [2]map[string]any{}); same {
				return true
			}
		}
		var err error
		doc, err = manifest.ObjectDocument(original.Obj.Named(), original.Obj)
		if err != nil {
			return false
		}
	}
	doc = manifest.DeepCopyMap(doc)
	input.PrepareDocuments(parent, []manifest.DocOccurrence{{Document: doc}})
	if child.Doc != nil && manifest.DocIdentity(child.Doc) == obj.Named() && manifest.ValueEqual(child.Doc, doc) {
		return true
	}
	parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
	if err != nil {
		return false
	}
	if manifest.Equal(obj, parsed.Object) {
		return true
	}
	same, _ := manifest.OutputEqual(obj, parsed.Object, [2]map[string]any{})
	return same
}

func (l *Loader) setBuiltProduction(
	record *manifest.DiscoveryRecord,
	obj manifest.BaseManifest,
	id manifest.NamedResource,
	inputValue *BuiltInput,
) {
	builder := record.Builder
	input := *inputValue
	record.Refs = discoveryReferences(nil, obj)
	if l.roots.get(id).independent() && record.Authored != (manifest.NamedResource{}) {
		record.Parent = manifest.NamedResource{}
		record.Productions = slices.DeleteFunc(record.Productions, func(production manifest.Production) bool {
			return production.Owner != (manifest.NamedResource{}) && production.Owner != id
		})
		return
	}
	if id != input.Owner {
		record.Parent = input.Owner
		production := manifest.Production{Owner: input.Owner, Source: input.Source, File: record.File}
		if record.File != builder {
			production.Authored = record.Authored
			if production.Authored == (manifest.NamedResource{}) {
				production.Authored = id
			}
		}
		if !slices.Contains(record.Productions, production) {
			record.Productions = append(record.Productions, production)
		}
	}
}

func (l *Loader) publishBuiltRecords(
	batch *builtBatch,
	records []manifest.DiscoveryRecord,
	retainedChildren map[manifest.NamedResource]retainedBuiltChild,
) {
	if l.builtBatches == nil {
		l.builtBatches = map[manifest.NamedResource]*builtBatch{}
	}
	l.builtBatches[batch.input.Owner] = batch
	if l.candidates == nil {
		l.candidates = map[manifest.NamedResource]store.Child{}
	}
	if l.builtRoots == nil {
		l.builtRoots = make(map[manifest.NamedResource]builtRoot)
	}
	for i := range batch.documents {
		child := batch.documents[i]
		obj := child.Obj
		id := obj.Named()
		if id == batch.input.Owner {
			continue
		}
		l.builtRoots[id] = builtRoot{batch: batch, index: i}
		retained := retainedChildren[id]
		independent := l.roots.get(id).independent()
		if !independent && !retained.reuse {
			if existing := l.Store.GetObject(id); existing != nil &&
				l.Store.GetArtifact(id, store.ArtifactContent) == nil &&
				(existing == l.candidates[id].Obj || existing == l.admitted[id]) {
				l.Store.DeleteObject(id)
			}
			delete(l.admitted, id)
		}
		l.Index.Records[id] = records[i]
		switch {
		case retained.authored.Obj != nil:
			l.candidates[id] = retained.authored
		case !retained.reuse || l.candidates[id].Obj == obj:
			l.candidates[id] = child
		}
	}
}

//nolint:gocritic // Results distinguish the scope root, rejection, and cancellation error.
func (l *Loader) admitBuiltRoot(
	ctx context.Context,
	input *BuiltInput,
	sourceRoot string,
) (string, bool, error) {
	scopeRoot := sourceRoot
	mount := l.documents.artifacts[sourceRoot]
	enclosing := false
	if sourceRoot != l.SourceRoot && mount.OriginPath(sourceRoot) == l.SourceRoot {
		owner, _ := l.Index.Lookup(input.Owner)
		// The native entry is the working-tree package it builds, so an alias build of it MUST keep that scope.
		native := l.nativeEntry != nil && l.nativeEntry.Named() == input.Owner
		if native || owner.Path != "" && safepath.Contains(mount.OriginPath(input.Root), owner.Path) {
			scopeRoot = l.SourceRoot
		} else if object := l.Store.GetDeclaration(input.Owner); object != nil && l.entryPath != "" {
			application, applies := manifest.ApplicationFor(object)
			ks, _ := object.(*manifest.Kustomization)
			if applies && l.EntryPackageReached(mount, application.Path, ks, l.entryPath) {
				scopeRoot, enclosing = l.SourceRoot, true
			}
		}
	}
	if l.documents.compact {
		l.construction++
	}
	l.ensureScopes()
	if err := l.Admit(ctx, scopeRoot); err != nil {
		return "", false, err
	}
	packageFile := l.documents.read(input.Root).file
	return scopeRoot, enclosing || packageFile == "" ||
		l.documents.cache[packageFile].eligible != selection.RootInactive, nil
}

func (l *Loader) builtInputsUnchanged(raw *manifest.DiscoveryRecord, input *BuiltInput, inputs *builtInputs) bool {
	if !l.documents.compact || l.Options.Changes == nil || raw.Path == "" {
		return false
	}
	evidence := l.SourceFacts(input.Source, nil)
	unchanged := func(file string) bool {
		if evidence.Paired && evidence.Input != nil {
			var known bool
			file, known = evidence.Input.SourcePath(l.SourceRoot, file)
			if !known {
				return false
			}
		}
		return evidence.Delta != nil && !evidence.Delta.Contains(file)
	}
	return unchanged(raw.File) && !slices.ContainsFunc(inputs.shared, func(file string) bool {
		return !unchanged(file)
	})
}
