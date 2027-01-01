package loader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"oras.land/oras-go/v2/errdef"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/internal/core/referencerole"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type inputCache struct {
	lookup  cache.BlobKey
	input   *store.SourceArtifact
	digests map[string]string
	types   map[string]fs.FileMode
	files   map[inputCoordinate]inputEvidence
	loads   map[loadContext]manifest.DocumentRole
	walks   map[graphContext]struct{}
}

type inputCoordinate struct {
	name    string
	builder bool
}

type cachedInput struct {
	declarations      *inputPayload
	DeclarationOffset int64                 `json:"DeclarationOffset,omitempty"`
	DeclarationSize   int                   `json:"DeclarationSize,omitempty"`
	Projection        *cachedProjection     `json:"Projection,omitempty"`
	Parsed            bool                  `json:"Parsed,omitempty"`
	Name              string                `json:"Name,omitempty"`
	Digest            string                `json:"Digest,omitempty"`
	Builder           string                `json:"Builder,omitempty"`
	Body              *types.Kustomization  `json:"Body,omitzero"`
	Recipe            recipeClass           `json:"Recipe,omitempty"`
	Coverage          manifest.DocumentRole `json:"Coverage,omitempty"`
	Possible          bool                  `json:"Possible,omitempty"`
	Objects           []cachedOccurrence    `json:"Objects,omitempty"`
}

type cachedFileDeclarations struct {
	Limited  bool                `json:"Limited,omitempty"`
	Present  bool                `json:"Present"`
	Complete bool                `json:"Complete"`
	Objects  []cachedDeclaration `json:"Objects"`
}

type cachedDeclaration struct {
	Identity    manifest.NamedResource `json:"Identity"`
	Fingerprint string                 `json:"Fingerprint"`
}

type cachedProjection struct {
	Known   bool  `json:"Known,omitempty"`
	Offset  int64 `json:"Offset,omitempty"`
	Size    int   `json:"Size,omitempty"`
	payload *inputPayload
}

type cachedOccurrence struct {
	Offset  int64 `json:"Offset,omitempty"`
	Size    int   `json:"Size,omitempty"`
	payload *inputPayload

	Ordinal       int                    `json:"Ordinal,omitempty"`
	Item          int                    `json:"Item,omitempty"`
	RequiresBuild bool                   `json:"RequiresBuild,omitempty"`
	Version       string                 `json:"Version,omitempty"`
	Identity      manifest.NamedResource `json:"Identity"`
	Authored      manifest.NamedResource `json:"Authored"`
	Catalog       json.RawMessage        `json:"Catalog,omitempty"`
	Facts         cachedOccurrenceFacts  `json:"Facts"`
}

type cachedOccurrenceFacts struct {
	Source             manifest.NamedResource    `json:"Source"`
	Path               string                    `json:"Path,omitempty"`
	HasPath            bool                      `json:"HasPath,omitempty"`
	Namespaced         bool                      `json:"Namespaced,omitempty"`
	Uncertain          bool                      `json:"Uncertain,omitempty"`
	Retained           bool                      `json:"Retained,omitempty"`
	Collection         bool                      `json:"Collection,omitempty"`
	Reverse            []manifest.NamedResource  `json:"Reverse,omitempty"`
	ImplicitGate       *manifest.Reference       `json:"ImplicitGate,omitempty"`
	ImplicitGateRole   referencerole.Roles       `json:"ImplicitGateRole,omitempty"`
	Refs               []manifest.Reference      `json:"Refs,omitempty"`
	SourceRoles        []referencerole.Roles     `json:"SourceRoles,omitempty"` // Wire bytes follow Refs order.
	TemplateInputs     []manifest.TemplateInput  `json:"TemplateInputs,omitempty"`
	Roots              []string                  `json:"Roots,omitempty"`
	Targets            []manifest.ProducerTarget `json:"Targets,omitempty"`
	AuthoredTargets    []manifest.ProducerTarget `json:"AuthoredTargets,omitempty"`
	NeedsCandidates    bool                      `json:"NeedsCandidates,omitempty"`
	SubstituteDisabled bool                      `json:"SubstituteDisabled,omitempty"`
	Policy             *manifest.EmissionPolicy  `json:"Policy,omitempty"`
	Labels             map[string]string         `json:"Labels,omitempty"`
	Labeled            bool                      `json:"Labeled,omitempty"`
}

func (l *Loader) restoreCachedInputs(ctx context.Context) error {
	if !l.documents.compact || l.documents.eager || l.Options.Cache == nil || !l.Options.Cache.CanPersistRenders() {
		return nil
	}
	maps.DeleteFunc(l.inputCaches, func(root string, _ *inputCache) bool {
		return l.documents.artifacts[root] == nil
	})
	pass := newInputPass(len(l.documents.artifacts))
	for _, root := range slices.Sorted(maps.Keys(l.documents.artifacts)) {
		input := inputprojection.Authored(l.documents.artifacts[root])
		if input == nil {
			delete(l.inputCaches, root)
			continue
		}
		view, ok := input.FS.(*gittree.FS)
		if !ok {
			delete(l.inputCaches, root)
			continue
		}
		lookup := cache.InputFrameLookup(input.OriginPath(input.LocalPath), input.URL)
		binding := parsedBindingFor(input)
		if l.inputCaches[root].matches(&binding, &lookup) {
			continue
		}
		delete(l.inputCaches, root)
		if prepared := l.documents.parsed; prepared != nil {
			if state := prepared.sources[root].cache; state.matches(&binding, &lookup) {
				if l.inputCaches == nil {
					l.inputCaches = map[string]*inputCache{}
				}
				l.inputCaches[root] = new(*state)
				continue
			}
		}
		state := &inputCache{lookup: lookup, input: input}
		if err := l.restoreSourceInputs(ctx, state, view, pass); err != nil {
			return err
		}
	}
	return nil
}

func (s *inputCache) matches(binding *parsedBinding, lookup *cache.BlobKey) bool {
	return s != nil && s.lookup.Content == lookup.Content && binding.matches(new(parsedBindingFor(s.input)), true)
}

//nolint:gocritic // Readers share the map while deferred records remain immutable.
func (r documentReader) restoreCachedFile(absolute string) {
	doc := r.cache[absolute]
	file := doc.deferred
	if file == nil {
		return
	}
	doc.deferred, doc.parsed, doc.declarations = nil, nil, nil
	doc.declarationsData = nil
	if file.declarations != nil {
		doc.declarationsData = file.declarations.data
		doc.declarations = file.declarations.observation
	}
	defer func() { r.cache[absolute] = doc }()
	origin := new(r).localPath(absolute)
	source := new(r).mountedRoot(origin)
	coordinate, _ := filepath.Rel(source, origin)
	var objects []parsedObject
	if file.Parsed {
		objects = make([]parsedObject, 0, len(file.Objects))
	}
	for i := range file.Objects {
		saved := &file.Objects[i]
		catalog, err := manifest.DecodeCatalog(saved.Catalog)
		if err != nil {
			doc.decodeErr = err
			return
		}
		f := &saved.Facts
		facts := &occurrenceFacts{
			namespaced: f.Namespaced, uncertain: f.Uncertain, retained: f.Retained,
			catalog: catalog, reverse: f.Reverse, refs: f.Refs,
			templateInputs: f.TemplateInputs,
			roots:          f.Roots, targets: f.Targets, authoredTargets: f.AuthoredTargets,
			needsCandidates: f.NeedsCandidates, policy: f.Policy, labels: f.Labels, labeled: f.Labeled,
			substituteDisabled: f.SubstituteDisabled, collection: f.Collection,
		}
		if f.ImplicitGate != nil {
			facts.implicitGate, facts.hasImplicitGate = *f.ImplicitGate, true
		}
		facts.census = facts
		facts.structural, _ = catalog.(*manifest.Kustomization)
		occurrence := &authoredOccurrence{
			Declaration: occurrenceID{
				Source:   source,
				File:     filepath.ToSlash(coordinate),
				Document: saved.Ordinal,
				item:     saved.Item,
			},
			Identity:      saved.Identity,
			requiresBuild: saved.RequiresBuild,
			Authored:      saved.Authored,
			facts:         facts,
			source:        f.Source, path: f.Path, hasPath: f.HasPath,
		}
		occurrence.setApplication(catalog, facts.structural != nil)
		facts.substituted = occurrence.indexed() && occurrence.hasSubstitutions(saved.Authored)
		var structural manifest.BaseManifest
		if facts.structural != nil {
			structural = facts.structural
		}
		objects = append(objects, parsedObject{
			Obj:     structural,
			outcome: manifest.DocOccurrence{Ordinal: saved.Ordinal},
			item:    saved.Item, fact: occurrence, version: saved.Version, payload: saved.payload,
		})
	}
	doc.objects, doc.coverage, doc.possible = objects, file.Coverage, file.Possible
	doc.parsed = nil
}

// Snapshot publication MUST materialize inventory maps before independent readers share them.
func (d *document) restoreDeclarations() error {
	if d.declarationsData == nil {
		return nil
	}
	var saved *cachedFileDeclarations
	if err := json.Unmarshal(d.declarationsData, &saved); err != nil {
		return manifest.NewError(manifest.ErrFlux, fmt.Errorf("decode declaration inventory: %w", err), "")
	}
	data := d.declarationsData
	d.declarationsData = nil
	if saved == nil {
		return nil
	}
	d.declarations = &fileObservation{Present: saved.Present, Complete: saved.Complete, limited: saved.Limited}
	d.declarations.payload.data = data
	if len(saved.Objects) != 0 {
		d.declarations.Objects = make(map[manifest.NamedResource]string, len(saved.Objects))
		for _, object := range saved.Objects {
			d.declarations.Objects[object.Identity] = object.Fingerprint
		}
	}
	return nil
}

// PersistInputs publishes only content-certified authored facts through the cache owner.
func (l *Loader) PersistInputs(ctx context.Context) error {
	states := slices.SortedFunc(maps.Values(l.inputCaches), func(a, b *inputCache) int {
		return strings.Compare(a.input.LocalPath, b.input.LocalPath)
	})
	pass := newInputPass(len(states))
	for _, state := range states {
		if err := l.persistSourceInputs(ctx, state, pass); err != nil {
			return err
		}
	}
	return nil
}

func (l *Loader) persistSourceInputs(ctx context.Context, state *inputCache, pass inputPass) error {
	input := inputprojection.Authored(l.documents.artifacts[state.input.LocalPath])
	// A child mount can hide files that belong in a different view of this checkout.
	if input == nil || !l.documents.unshadowed(input.LocalPath) {
		return nil
	}
	origin := input.OriginPath(input.LocalPath)
	lookup := cache.InputFrameLookup(origin, input.URL)
	if !state.matches(new(parsedBindingFor(input)), &lookup) {
		return nil
	}
	frame, err := l.cacheSourceInputs(state)
	if err != nil {
		return err
	}

	if frame == nil {
		return nil
	}
	if certifyErr := state.certify(ctx, frame, pass); certifyErr != nil {
		return certifyErr
	}

	content, err := frame.prepare(ctx)
	if err != nil {
		return err
	}
	if content == nil {
		return nil
	}
	publication, err := content.PreparePublication(ctx, cache.FramePublicationInput{
		Owner: manifest.BootstrapSourceID,
		Content: inputFrameContent{
			Origin: origin, URL: input.URL, Content: content.ContentIdentity(),
		},
		Complete: true,
		Records:  maps.All(map[manifest.NamedResource]manifest.DiscoveryRecord{}),
	})
	if err != nil {
		return err
	}
	if publication == nil {
		return nil
	}
	//nolint:errcheck // InputFrameLookup returns a string lookup identity.
	lookupKey := lookup.Content.(string)
	err = cache.RecordInventory(ctx, l.Options.Cache, cache.AcceptedInventory[*cache.FramePublication]{
		Key: lookupKey, Acceptance: publication.Identity(), Content: publication,
	})
	// Only ongoing construction needs the published evidence for the next parsed input snapshot.
	if err != nil || l.frozen || !l.documents.recordInputs {
		return err
	}
	state.walks = make(map[graphContext]struct{}, len(frame.Walks))
	for walkIndex := range frame.Walks {
		walk := &frame.Walks[walkIndex]
		state.walks[walk.Context.restore(input.LocalPath)] = struct{}{}
	}
	state.loads = make(map[loadContext]manifest.DocumentRole, len(frame.Loads))
	for loadIndex := range frame.Loads {
		load := &frame.Loads[loadIndex]
		state.loads[load.context(input.LocalPath)] = load.Coverage
	}
	state.files = make(map[inputCoordinate]inputEvidence, len(frame.Files))
	for i := range frame.Files {
		file := &frame.Files[i]
		state.files[inputCoordinate{name: file.Name, builder: file.Builder != ""}] = inputEvidence{
			digest: file.Digest, coverage: file.Coverage, projection: file.projectionPayload(),
		}
	}
	return nil
}

func cacheInput(name, digest string, doc *document) (cachedInput, bool, error) {
	var projection *cachedProjection
	if doc.projection != nil && doc.projection.payload != nil {
		projection = &cachedProjection{Known: doc.projection.Known, payload: doc.projection.payload}
	} else if doc.deferred != nil && doc.deferred.Projection != nil {
		projection = new(*doc.deferred.Projection)
	}
	if doc.deferred != nil {
		saved := *doc.deferred
		saved.Objects = slices.Clone(saved.Objects)
		saved.Projection = projection
		return saved, true, nil
	}
	saved := cachedInput{
		Name:       name,
		Digest:     digest,
		Body:       doc.body,
		Recipe:     doc.recipe,
		Coverage:   doc.coverage,
		Possible:   doc.possible,
		Parsed:     doc.objects != nil,
		Projection: projection,
	}
	if doc.declarations != nil {
		saved.declarations = &doc.declarations.payload
	} else if doc.declarationsData != nil {
		saved.declarations = &inputPayload{data: doc.declarationsData}
	}
	switch {
	case doc.body != nil:
		saved.Builder = filepath.Base(name)
		return saved, true, nil
	case doc.decodeErr != nil, doc.objects == nil && saved.Projection == nil &&
		doc.declarations == nil && doc.declarationsData == nil:
		return cachedInput{}, false, nil //nolint:nilerr // Incomplete or failed facts remain ordinary construction work.
	case doc.unprepared:
		saved.Parsed = false
		return saved, true, nil
	}
	for i := range doc.objects {
		object := &doc.objects[i]
		if object.fact == nil || object.outcome.Err != nil || len(object.Warnings) != 0 ||
			len(object.fact.facts.templateObjects) != 0 {
			return cachedInput{}, false, nil //nolint:nilerr // Incomplete or failed facts remain ordinary construction work.
		}
		occurrence, facts := object.fact, object.fact.facts
		catalog, err := manifest.EncodeCatalog(facts.catalog)
		if err != nil {
			return cachedInput{}, false, err
		}
		if i == 0 {
			saved.Objects = make([]cachedOccurrence, len(doc.objects))
		}
		saved.Objects[i] = cachedOccurrence{
			Ordinal: object.outcome.Ordinal, Item: object.item, Version: object.version,
			Identity: occurrence.Identity, Authored: occurrence.Authored, RequiresBuild: occurrence.requiresBuild,
			Catalog: catalog, payload: object.payload,
			Facts: cachedOccurrenceFacts{
				Source:             occurrence.source,
				Path:               occurrence.path,
				HasPath:            occurrence.hasPath,
				Namespaced:         facts.namespaced,
				Uncertain:          facts.uncertain,
				Retained:           facts.retained,
				Reverse:            facts.reverse,
				Refs:               facts.refs,
				TemplateInputs:     facts.templateInputs,
				Roots:              facts.roots,
				Targets:            facts.targets,
				AuthoredTargets:    facts.authoredTargets,
				NeedsCandidates:    facts.needsCandidates,
				SubstituteDisabled: facts.substituteDisabled, Collection: facts.collection,
				Policy:  facts.policy,
				Labels:  facts.labels,
				Labeled: facts.labeled,
			},
		}
		if facts.hasImplicitGate {
			saved.Objects[i].Facts.ImplicitGate = &facts.implicitGate
		}
	}
	return saved, true, nil
}

func (l *Loader) restoreSourceInputs(
	ctx context.Context, state *inputCache, view *gittree.FS, pass inputPass,
) error {
	observation, err := pass.observe(ctx, view, nil)
	if err != nil {
		return err
	}
	state.digests, state.types = observation.Files, observation.Types
	input := state.input
	if l.inputCaches == nil {
		l.inputCaches = map[string]*inputCache{}
	}
	l.inputCaches[input.LocalPath] = state
	read := pass[view]
	if read.lookup != state.lookup.Content {
		read.frame, err = state.readFrame(ctx, l.Options.Cache)
		if err != nil {
			return err
		}
		if pass != nil {
			read.lookup = state.lookup.Content
			pass[view] = read
		}
	}
	frame := read.frame
	if frame == nil {
		return nil
	}
	if err := l.restoreFrameFiles(state, frame); err != nil {
		return err
	}
	return l.restoreFrameTraversal(state, frame)
}

//nolint:nilnil // An absent or incomplete frame leaves discovery to the current source.
func (s *inputCache) readFrame(ctx context.Context, owner *cache.Cache) (*inputFrame, error) {
	generation, _, _, err := owner.Blob(
		ctx,
		s.lookup,
		&cache.Policy{MaxAge: cache.Forever},
		nil,
	)
	if errors.Is(err, errdef.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	frame, err := readInputFrame(ctx, generation)
	if err != nil {
		return nil, err
	}
	input := s.input
	if _, complete := frame.frame.History(manifest.BootstrapSourceID, inputFrameContent{
		Origin: input.OriginPath(input.LocalPath), URL: input.URL, Content: frame.frame.ContentIdentity(),
	}); !complete {
		return nil, nil
	}
	return frame, nil
}

// An absolute path or a path that exits and reenters the source can bind to a different file under an alias.
func portableReference(dir, ref string) bool {
	return filepath.IsLocal(ref) || !filepath.IsAbs(ref) && filepath.IsLocal(filepath.Join(dir, ref))
}

func (r *documentReader) unshadowed(root string) bool {
	if r.views[root] == nil {
		return false
	}
	for mount := range r.views {
		if mount != root && kustpath.RelateHost(root, mount).Contains() {
			return false
		}
	}
	return true
}

func (l *Loader) restoreFrameFiles(state *inputCache, frame *inputFrame) error {
	unshadowed := l.documents.unshadowed(state.input.LocalPath)
	state.files = make(map[inputCoordinate]inputEvidence, len(frame.Files))
	for i := range frame.Files {
		file := &frame.Files[i]
		if !fs.ValidPath(file.Name) || file.Name == "." || file.Digest == "" {
			return manifest.NewError(manifest.ErrFlux, nil, "decode discovery inputs: invalid file coordinate")
		}
		if !frame.matchesFile(file, state.digests, state.types) {
			continue
		}
		absolute := filepath.Join(state.input.LocalPath, filepath.FromSlash(file.Name))
		if !unshadowed && l.documents.mountedRoot(absolute) != state.input.LocalPath {
			continue
		}
		builder := file.Builder != ""
		if !unshadowed && file.Body != nil && !l.documents.localRecipe(filepath.Dir(absolute), file.Body) {
			continue
		}
		if builder {
			if err := l.restoreCachedBuilder(state.input.LocalPath, file, absolute); err != nil {
				return err
			}
		} else if !l.restoreCachedDocument(state.input.LocalPath, file, absolute) {
			continue
		}
		state.files[inputCoordinate{name: file.Name, builder: builder}] = inputEvidence{
			digest:     file.Digest,
			coverage:   file.Coverage,
			projection: file.projectionPayload(),
		}
	}
	return nil
}

func (l *Loader) restoreFrameTraversal(state *inputCache, frame *inputFrame) error {
	state.loads = make(map[loadContext]manifest.DocumentRole, len(frame.Loads))
	state.walks = make(map[graphContext]struct{}, len(frame.Walks))
	facts := l.sourceFacts(state.input.LocalPath)
	changed := frame.changes(state.digests, state.types)
	for root := range l.documents.views {
		name, nested := inputRelative(state.input.LocalPath, root)
		if nested && name != "." {
			changed.paths[name] = true
			changed.directories[path.Dir(name)] = true
		}
	}
	if !l.documents.unshadowed(state.input.LocalPath) {
		for name := range state.types {
			absolute := filepath.Join(state.input.LocalPath, filepath.FromSlash(name))
			if l.documents.mountedRoot(absolute) != state.input.LocalPath {
				changed.paths[name] = true
				changed.directories[path.Dir(name)] = true
			}
		}
	}
	for i := range frame.Loads {
		load := &frame.Loads[i]
		if !load.valid() {
			return manifest.NewError(manifest.ErrFlux, nil, "decode discovery inputs: invalid traversal coordinate")
		}
		if load.matches(changed) {
			key := load.context(state.input.LocalPath)
			restored := loadFacts{
				cached: load, cachedRoot: state.input.LocalPath,
				complete: true, imported: true, coverage: load.Coverage,
			}
			l.restoreLoadDirectories(state, load)
			facts.loads.values[key] = restored
			state.loads[key] = load.Coverage
		}
	}
	for i := range frame.Walks {
		walk := &frame.Walks[i]
		if !walk.valid() {
			return manifest.NewError(manifest.ErrFlux, nil, "decode discovery inputs: invalid walk coordinate")
		}
		if walk.matches(changed) {
			key := walk.Context.restore(state.input.LocalPath)
			facts.walks.values[key] = physicalWalk{cached: walk, imported: true}
			state.walks[key] = struct{}{}
		}
	}
	return nil
}

//nolint:nilnil // A nil frame means that no authored facts require publication.
func (l *Loader) cacheSourceInputs(state *inputCache) (*inputFrame, error) {
	updated, err := l.changedInputFiles(state)
	if err != nil {
		return nil, err
	}

	loads, changed := l.cacheLoads(state, len(updated) != 0)
	walks, walksChanged := l.cacheWalks(state, len(updated) != 0 || changed)
	if len(updated) == 0 && !changed && !walksChanged {
		return nil, nil
	}
	if walksChanged && len(loads) == 0 {
		loads, _ = l.cacheLoads(state, true)
	}
	if err := l.retainInputFiles(state, updated); err != nil {
		return nil, err
	}

	files := slices.AppendSeq(make([]cachedInput, 0, len(updated)), maps.Values(updated))
	slices.SortFunc(files, func(a, b cachedInput) int {
		if a.Name != b.Name {
			return strings.Compare(a.Name, b.Name)
		}
		return strings.Compare(a.Builder, b.Builder)
	})
	frame := &inputFrame{
		Files:   files,
		Loads:   loads,
		Walks:   walks,
		Digests: map[string]string{},
		Types:   map[string]fs.FileMode{},
	}
	if !frame.captureBuilders(state) {
		return nil, nil
	}
	frame.captureEvidence(state)
	return frame, nil
}

func (f *inputFrame) captureBuilders(state *inputCache) bool {
	for i := range f.Files {
		file := &f.Files[i]
		if file.Builder == "" {
			continue
		}
		dir := path.Dir(file.Name)
		for ref := range kustomizeinput.Kustomization(file.Body) {
			if !ref.Inline && !portableReference(dir, ref.Path) {
				return false
			}
		}
		for _, name := range manifest.KustomizeBuilderFilenames {
			candidate := path.Join(dir, name)
			if mode, present := state.types[candidate]; present {
				f.Types[candidate] = mode
			}
		}
	}
	return true
}

func (l *Loader) restoreCachedBuilder(root string, file *cachedInput, absolute string) error {
	if file.Builder != filepath.Base(file.Name) || file.Body == nil {
		return manifest.NewError(manifest.ErrFlux, nil, "decode discovery inputs: invalid builder")
	}
	key := filepath.Dir(absolute)
	doc := l.documents.cache[key]
	doc.body, doc.file, doc.searched, doc.pathState = file.Body, absolute, true, pathDirectory
	doc.sourceRoot, doc.recipe = root, file.Recipe
	l.documents.cache[key] = doc
	return nil
}

func (l *Loader) restoreCachedDocument(root string, file *cachedInput, absolute string) bool {
	doc := l.documents.cache[absolute]
	doc.pathState = pathFile
	if projection := file.Projection; projection != nil {
		doc.projection = &projectionInputs{Known: projection.Known, payload: projection.payload}
	}
	// A scoped comparison can cache only declarations for a sibling that
	// the current bootstrap scan has already parsed. Keep the richer census.
	if doc.objects != nil && !doc.unprepared && (!file.Parsed || !covers(file.Coverage, doc.coverage)) {
		if file.declarations != nil && doc.declarations == nil && doc.declarationsData == nil {
			doc.declarationsData, doc.declarations = file.declarations.data, file.declarations.observation
		}
		l.documents.cache[absolute] = doc
		return false
	}
	// A deferred file MUST NOT retain consumed records through the frame's backing array.
	doc.deferred, doc.sourceRoot = new(*file), root
	doc.coverage, doc.possible = file.Coverage, file.Possible
	l.documents.cache[absolute] = doc
	return true
}

func (l *Loader) restoreLoadDirectories(state *inputCache, load *cachedLoad) {
	root := state.input.LocalPath
	unshadowed := l.documents.unshadowed(root)
	for _, directory := range load.Directories {
		if !state.types[directory.Path].IsDir() {
			continue
		}
		absolute := filepath.Join(root, filepath.FromSlash(directory.Path))
		if !unshadowed && l.documents.mountedRoot(absolute) != root {
			continue
		}
		doc := l.documents.cache[absolute]
		doc.pathState, doc.sourceRoot = pathDirectory, root
		if !doc.searched {
			doc.searched = true
			for range kustomizeinput.Builders(directory.Path, func(file string) (bool, bool) {
				if !unshadowed && l.documents.mountedRoot(filepath.Join(root, file)) != root {
					return true, false
				}
				// Only a known directory can rule out a present candidate from cached type bits.
				mode, present := state.types[filepath.ToSlash(file)]
				return present, mode == fs.ModeDir
			}) {
				doc.searched = false
				break
			}
		}
		l.documents.cache[absolute] = doc
	}
}

func (l *Loader) changedInputFiles(state *inputCache) (map[inputCoordinate]cachedInput, error) {
	input := state.input
	updated := map[inputCoordinate]cachedInput{}
	for _, absolute := range l.documents.sortedFiles() {
		if l.documents.mountedRoot(absolute) != input.LocalPath {
			continue
		}
		doc := l.documents.cache[absolute]
		file := absolute
		if doc.body != nil {
			file = doc.file
		}
		relative, err := filepath.Rel(input.LocalPath, file)
		if err != nil {
			continue
		}
		relative = filepath.ToSlash(relative)
		coordinate := inputCoordinate{name: relative, builder: doc.body != nil}
		digest := state.digests[relative]
		evidence := state.files[coordinate]
		if digest == "" || evidence.matches(&doc, digest) {
			continue
		}
		mode, observed := state.types[relative]
		if !observed || !mode.IsRegular() {
			continue
		}
		saved, known, err := cacheInput(relative, digest, &doc)
		if err != nil {
			return nil, err
		}
		if known {
			updated[coordinate] = saved
		}
	}
	return updated, nil
}

func (l *Loader) retainInputFiles(state *inputCache, updated map[inputCoordinate]cachedInput) error {
	input := state.input
	for coordinate, evidence := range state.files {
		if _, changed := updated[coordinate]; changed {
			continue
		}
		absolute := filepath.Join(input.LocalPath, filepath.FromSlash(coordinate.name))
		if coordinate.builder {
			absolute = filepath.Dir(absolute)
		}
		doc := l.documents.cache[absolute]
		saved, known, err := cacheInput(coordinate.name, evidence.digest, &doc)
		if err != nil {
			return err
		}
		if known {
			updated[coordinate] = saved
		}
	}
	return nil
}

func (f *inputFrame) captureEvidence(state *inputCache) {
	for loadIndex := range f.Loads {
		load := &f.Loads[loadIndex]
		for _, name := range load.Inputs {
			f.Digests[name] = state.digests[name]
		}
		for _, name := range load.Types {
			f.Types[name] = state.types[name]
		}
	}
	listed := map[string]bool{}
	for walkIndex := range f.Walks {
		walk := &f.Walks[walkIndex]
		for _, name := range walk.Inputs {
			f.Digests[name] = state.digests[name]
			if mode, present := state.types[name]; present {
				f.Types[name] = mode
			}
		}
		for _, name := range walk.Listed {
			listed[name] = true
		}
	}
	if len(listed) == 0 {
		return
	}
	for name, mode := range state.types {
		if listed[path.Dir(name)] {
			f.Types[name] = mode
			f.Digests[name] = state.digests[name]
		}
	}
}
