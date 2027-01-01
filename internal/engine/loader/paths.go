package loader

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	yaml "go.yaml.in/yaml/v4"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

// ReferenceFacts resolves data against the current discovery index before publication.
func (l *Loader) ReferenceFacts(id manifest.NamedResource,
	index *manifest.DiscoveryIndex,

	consumer manifest.NamedResource,
) store.ReferenceFacts {
	if index == nil {
		index = l.Index
	}
	return l.Store.ReferenceFacts(id, index, consumer)
}

func (l *Loader) resolvePaths(ctx context.Context) error {
	p := substitutionResolution{loader: l}

	for id := range l.Index.Records {
		if err := p.resolveRecord(ctx, id); err != nil {
			return err
		}
	}
	l.InputContent = p.projections
	return nil
}

func projectionDocuments(raw []byte) ([]manifest.DocOccurrence, bool) {
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	var documents []manifest.DocOccurrence
	for {
		var input any
		err := decoder.Decode(&input)
		if errors.Is(err, io.EOF) {
			return documents, true
		}
		if err != nil {
			return nil, false
		}
		switch value := input.(type) {
		case map[string]any:
			var known bool
			input, known = projectionPatches(value)
			if !known {
				return nil, false
			}
		case []any:
		case nil:
			continue
		default:
			return nil, false
		}
		documents = append(documents, manifest.DocOccurrence{Document: map[string]any{"input": input}})
	}
}

func projectionPatches(doc map[string]any) (map[string]any, bool) {
	doc = maps.Clone(doc)
	if spec, ok := doc["spec"].(map[string]any); ok {
		var known bool
		doc["spec"], known = projectionPatches(spec)
		if !known {
			return nil, false
		}
	}
	for _, field := range []string{"patches", "patchesJson6902", "patchesStrategicMerge"} {
		patches, _ := doc[field].([]any)
		if len(patches) == 0 {
			continue
		}
		patches = slices.Clone(patches)
		for i, patch := range patches {
			if !projectionPatch(patches, i, patch, field) {
				return nil, false
			}
		}
		doc[field] = patches
	}
	return doc, true
}

func (l *Loader) hydratePathInput(ctx context.Context, inputID manifest.NamedResource) bool {
	inputRecord, indexed := l.Index.Lookup(inputID)
	occurrence, located := l.occurrence(inputID)
	if !indexed || !located || inputRecord.Path == "" {
		return true
	}
	file := filepath.Join(occurrence.Declaration.Source, filepath.FromSlash(occurrence.Declaration.File))
	cached := l.documents.cache[file]
	data := cached.pathInputs[inputID]
	if data == nil {
		child, err := l.OccurrenceObject(ctx, new(occurrenceView(&occurrence)), nil)
		if ctx.Err() != nil {
			return false
		}
		if err != nil {
			return true
		}
		var known bool
		data, known = child.Obj.(manifest.Data)
		if !known {
			return true
		}
		if cached.pathInputs == nil {
			cached.pathInputs = map[manifest.NamedResource]manifest.Data{}
		}
		cached.pathInputs[inputID] = data
		l.documents.cache[file] = cached
	}
	if len(inputRecord.Productions) == 0 {
		return true
	}
	keys := manifest.KeySet{Names: slices.Sorted(data.Keys()), Complete: data.KeysKnown()}
	inputRecord.ReferenceData = slices.Grow(inputRecord.ReferenceData, len(inputRecord.Productions))
	for i := range inputRecord.Productions {
		inputRecord.ReferenceData = append(inputRecord.ReferenceData, manifest.ReferenceData{
			Production: inputRecord.Productions[i], OfflineData: data, Keys: keys,
		})
	}
	l.Index.Records[inputID] = inputRecord
	return true
}

func projectionPatch(patches []any, i int, patch any, field string) bool {
	entry, _ := patch.(map[string]any)
	raw, _ := entry["patch"].(string)
	if field == "patchesStrategicMerge" {
		raw, _ = patch.(string)
	}
	if raw == "" {
		return true
	}
	documents, known := projectionDocuments([]byte(raw))
	if !known {
		return false
	}
	inputs := make([]any, len(documents))
	for j, document := range documents {
		inputs[j] = document.Document["input"]
	}
	if entry != nil {
		entry = maps.Clone(entry)
		entry["patch"] = inputs
		patches[i] = entry
	} else {
		patches[i] = inputs
	}
	return true
}

func (l *Loader) pathDeclaration(
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
) *manifest.Kustomization {
	child, _ := record.Declaration.(*manifest.Kustomization)
	if child == nil {
		if occurrence, known := l.occurrence(id); known {
			child, _ = occurrence.facts.catalog.(*manifest.Kustomization)
		} else {
			child, _ = l.IndexedObject(id, *record).Obj.(*manifest.Kustomization)
		}
	}
	return child
}

func (l *Loader) packageProjectionKnown(location string) bool {
	packageDoc := l.documents.cache[filepath.Dir(location)]
	body := packageDoc.body
	if packageDoc.file != location || body == nil {
		return true
	}
	if len(body.Replacements) != 0 || len(body.Vars) != 0 || body.NamePrefix != "" || body.NameSuffix != "" ||
		len(body.Generators) != 0 || len(body.Transformers) != 0 || len(body.Images) != 0 {
		return false
	}
	for i := range body.ConfigMapGenerator {
		generator := &body.ConfigMapGenerator[i]
		if len(generator.FileSources)+len(generator.EnvSources) != 0 {
			return false
		}
	}
	for i := range body.SecretGenerator {
		generator := &body.SecretGenerator[i]
		if len(generator.FileSources)+len(generator.EnvSources) != 0 {
			return false
		}
	}
	return true
}

type projectionInputs struct {
	payload    *inputPayload
	Names      map[string]struct{}
	Known      bool
	NamesKnown bool
}

//nolint:nilnil // A nil result means this file cannot prove the substitution inputs.
func (l *Loader) projectionFile(
	ctx context.Context,
	input *store.SourceArtifact,
	file string,
	active bool,
) (*projectionInputs, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	location := filepath.Join(input.LocalPath, filepath.FromSlash(file))
	if !l.documents.unshadowed(input.LocalPath) {
		if root := l.documents.mountedRoot(location); root != "" && root != input.LocalPath {
			return nil, nil
		}
	}
	if !l.packageProjectionKnown(location) {
		return nil, nil
	}
	// Document snapshots contain only authored material, even when an overlay is mounted.
	mounted := inputprojection.Authored(l.documents.artifacts[input.LocalPath])
	shared := input == mounted
	if !shared && mounted != nil && inputprojection.Authored(input) == input {
		shared = new(parsedBindingFor(mounted)).matches(new(parsedBindingFor(input)), true)
	}
	var retained *projectionInputs
	if shared {
		retained = l.documents.cache[location].projection
		if retained == nil && l.documents.parsed != nil {
			l.documents.restore(location)
			retained = l.documents.cache[location].projection
		}
		if retained != nil && (!active || retained.NamesKnown) {
			return retained, nil
		}
	}
	inputs, err := retained.readProjection(ctx, input, file, active, shared && l.documents.recordInputs)
	if shared && inputs != nil && (!l.frozen || l.documents.recordInputs) {
		doc := l.documents.cache[location]
		doc.projection = inputs
		l.documents.cache[location] = doc
	}
	return inputs, err
}

// SubstitutionContent must reject a plan withdrawn by a later discovery pass.
//
//nolint:nilnil // A nil result leaves the variable comparison unknown.
func (l *Loader) SubstitutionContent(ctx context.Context, plan *inputprojection.Substitutions) (any, error) {
	projection := l.InputContent[plan.Owner]
	if projection.Substitutions != plan {
		return nil, nil
	}
	inputs := make([]values.Result, len(projection.Inputs))
	for i := range projection.Inputs {
		input := &projection.Inputs[i]
		inputs[i] = values.Resolve(&values.ResolveRequest{
			Reference: input.Reference, Facts: input.Facts, Permission: l.Options.Missing,
		})
	}
	if values.UncertainSubstitutionInputs(inputs) {
		return nil, nil
	}
	prepared := *plan.Declared
	prepared.PostBuild = new(*plan.Declared.PostBuild)
	if err := values.ExpandPostBuildSubstituteReference(&prepared, inputs); err != nil {
		return nil, nil //nolint:nilerr // Reconciliation reports substitution errors.
	}
	active := values.SubstitutionActive(&prepared, false)
	declared, err := plan.Declared.RenderDocument()
	if err != nil {
		return nil, nil //nolint:nilerr // Reconciliation reports render errors. The comparison must stay conservative.
	}
	declared, decoded := projectionPatches(declared)
	if !decoded {
		return nil, nil
	}
	names := projectionSubstitutionNames(
		[]manifest.DocOccurrence{{Document: map[string]any{"input": declared}}},
		active,
	)
	if names == nil {
		return nil, nil
	}
	for i := range plan.Roots {
		root := &plan.Roots[i]
		input := l.substitutionSource(root.Source, &root.Material)
		if input == nil {
			return nil, nil
		}
		for _, file := range root.Files {
			projection, err := l.projectionFile(ctx, input, file, active)
			if err != nil || projection == nil || !projection.Known || active && projection.Names == nil {
				return nil, err
			}
			if active {
				maps.Copy(names, projection.Names)
			}
		}
	}
	return prepared.Content(nil, names, active), nil
}

//nolint:gocritic // Lazy map initialization MUST remain visible to the caller across path resolutions.
func (l *Loader) hydratePathReferences(
	ctx context.Context,
	owner *manifest.Kustomization,
	hydrated *map[manifest.NamedResource]bool,
) bool {
	if owner.PostBuild != nil {
		for _, ref := range owner.PostBuild.SubstituteFrom {
			inputID := manifest.NamedResource{Kind: ref.Kind, Namespace: owner.Namespace, Name: ref.Name}
			if (*hydrated)[inputID] {
				continue
			}
			if *hydrated == nil {
				*hydrated = map[manifest.NamedResource]bool{}
			}
			(*hydrated)[inputID] = true
			if !l.hydratePathInput(ctx, inputID) {
				return false
			}
		}
	}
	return ctx.Err() == nil
}

//nolint:gocritic // Lazy map initialization MUST remain visible to the caller across catalog lookups.
func (l *Loader) pathCatalog(
	ctx context.Context,
	owner manifest.NamedResource,
	catalogs *map[manifest.NamedResource]*manifest.Kustomization,
) (*manifest.Kustomization, bool) {
	parent := (*catalogs)[owner]
	if parent != nil {
		return parent, true
	}
	object := l.CatalogObject(owner)
	if occurrence, found := l.occurrence(owner); found {
		file := filepath.Join(occurrence.Declaration.Source, filepath.FromSlash(occurrence.Declaration.File))
		if l.documents.cache[file].coverage == manifest.ApplicationDocuments {
			child, err := l.OccurrenceObject(ctx, new(occurrenceView(&occurrence)), nil)
			if err != nil {
				return nil, false
			}
			object = child.Obj
		}
	}
	declaration, ok := object.(*manifest.Kustomization)
	if !ok {
		return nil, false
	}
	//nolint:errcheck // Catalog projection retains the checked Kustomization type.
	parent = manifest.CatalogObject(declaration, owner).(*manifest.Kustomization)
	if *catalogs == nil {
		*catalogs = map[manifest.NamedResource]*manifest.Kustomization{}
	}
	(*catalogs)[owner] = parent
	return parent, true
}

type scalarContext struct {
	owner manifest.NamedResource
	value string
}

type substitutionResolution struct {
	applicationInputs map[manifest.NamedResource]bool
	full, needsInputs bool
	visited           map[visitContext]bool
	resolved          map[scalarContext]string
	contextual        map[occurrenceContext]authoredOccurrence
	contextualChanged bool
	loader            *Loader
	projections       map[manifest.NamedResource]inputprojection.Projection
	provider          *values.StoreProvider
	hydrated          map[manifest.NamedResource]bool
	catalogs          map[manifest.NamedResource]*manifest.Kustomization
	resolving         map[manifest.NamedResource]bool
}

func (p *substitutionResolution) resolveIdentity(
	ctx context.Context,
	owner manifest.NamedResource,
	id *manifest.NamedResource,
) bool {
	resolvedID := *id
	for _, field := range []*string{&resolvedID.Name, &resolvedID.Namespace} {
		if !manifest.HasEnvsubstReference(*field) {
			continue
		}
		resolved, known := p.resolveValue(ctx, owner, *field)
		if !known || manifest.HasEnvsubstReference(resolved) {
			return false
		}
		*field = resolved
	}
	if resolvedID.Name == "" {
		return false
	}
	*id = resolvedID
	return true
}

func (p *substitutionResolution) resolveValue(
	ctx context.Context,
	owner manifest.NamedResource,
	value string,
) (string, bool) {
	if p.resolving[owner] {
		return value, false
	}
	if ctx.Err() != nil {
		return value, false
	}
	key := scalarContext{owner, value}
	if resolved, found := p.resolved[key]; found {
		return resolved, true
	}
	l := p.loader
	parent, known := l.pathCatalog(ctx, owner, &p.catalogs)
	if !known {
		return value, false
	}
	if p.resolving == nil {
		p.resolving = map[manifest.NamedResource]bool{}
	}
	p.resolving[owner] = true
	defer delete(p.resolving, owner)
	parent, unresolvedReferences, known := p.inheritValues(ctx, owner, parent, value)
	if !known || !l.hydratePathReferences(ctx, parent, &p.hydrated) {
		return value, false
	}
	if p.provider == nil {
		p.provider = values.NewStoreProvider(l, manifest.NamedResource{})
	}
	resolved, known, needsInput := values.ResolveStaticValue(
		value, parent, p.provider, l.Options.Missing, unresolvedReferences,
	)
	p.needsInputs = p.needsInputs || needsInput
	if known {
		if p.resolved == nil {
			p.resolved = map[scalarContext]string{}
		}
		p.resolved[key] = resolved
	}
	return resolved, known
}

//nolint:nonamedreturns // The names distinguish the two boolean results.
func (p *substitutionResolution) inheritValues(
	ctx context.Context,
	owner manifest.NamedResource,
	parent *manifest.Kustomization,
	value string,
) (inherited *manifest.Kustomization, unresolvedReferences, known bool) {
	record, _ := p.loader.Index.Lookup(owner)
	if parent.PostBuild == nil || record.Parent == (manifest.NamedResource{}) || record.Parent == owner ||
		parent.Labels[manifest.SubstituteAnnotationKey] == kustomizev1.DisabledValue ||
		parent.Annotations[manifest.SubstituteAnnotationKey] == kustomizev1.DisabledValue {
		return parent, false, true
	}
	var projected *manifest.Kustomization
	resolve := func(value string) (string, bool) {
		if projected == nil {
			projected = new(*parent)
			projected.PostBuild = parent.PostBuild.DeepCopy()
		}
		return p.resolveValue(ctx, record.Parent, value)
	}
	skipped := 0
	for i, ref := range parent.PostBuild.SubstituteFrom {
		complete := true
		if manifest.HasEnvsubstReference(ref.Name) {
			ref.Name, complete = resolve(ref.Name)
		}
		switch {
		case !complete:
			skipped++
		case projected != nil:
			projected.PostBuild.SubstituteFrom[i-skipped] = ref
		}
	}
	var names map[string]struct{}
	for key, inline := range parent.PostBuild.Substitute {
		if !manifest.HasEnvsubstReference(inline) {
			continue
		}
		if names == nil {
			names = values.SubstitutionNames([]byte(value))
		}
		if _, used := names[key]; !used {
			continue
		}
		resolved, complete := resolve(inline)
		if !complete {
			return parent, false, false
		}
		projected.PostBuild.Substitute[key] = resolved
	}
	if projected == nil {
		return parent, false, true
	}
	// The next scalar must see the unresolved names in the authored references.
	if skipped == 0 {
		p.catalogs[owner] = projected
	}
	refs := projected.PostBuild.SubstituteFrom
	projected.PostBuild.SubstituteFrom = refs[:len(refs)-skipped]
	return projected, skipped != 0, true
}

func (p *substitutionResolution) projectSubstitutions(
	ctx context.Context,
	id manifest.NamedResource,
	child *manifest.Kustomization,
	roots map[manifest.NamedResource][]string,
) error {
	l := p.loader
	if !l.hydratePathReferences(ctx, child, &p.hydrated) {
		return ctx.Err()
	}
	// Path resolution needs the bindings, but only a comparison needs the files that consume them.
	if !l.Options.Session.ComparesDeclarations() || classifyFluxSpec(child)&fluxNamesUnknown != 0 {
		return nil
	}
	if p.provider == nil {
		p.provider = values.NewStoreProvider(l, manifest.NamedResource{})
	}
	bindings := make([]inputprojection.Binding, 0, len(child.PostBuild.SubstituteFrom))
	for ref := range values.SubstitutionReferences(child) {
		input := p.provider.Lookup(ref.NamedResource)
		if input.Data == nil || !input.Data.KeysKnown() || len(input.Materializers) != 0 ||
			!l.Store.Policy(ref.NamedResource).Root {
			return nil
		}
		bindings = append(bindings, inputprojection.Binding{Reference: ref, Facts: input})
	}
	files := l.substitutionRoots(id, roots)
	if len(files) == 0 {
		return nil
	}
	previous := l.InputContent[id]
	plan := previous.Substitutions
	if plan == nil || plan.Declared != child || !sameSubstitutionRoots(plan.Roots, files) ||
		!slices.EqualFunc(previous.Inputs, bindings, func(a, b inputprojection.Binding) bool {
			return a.Reference.NamedResource == b.Reference.NamedResource &&
				manifest.ValueEqual(a.Facts.Data, b.Facts.Data)
		}) {
		plan = &inputprojection.Substitutions{Owner: id, Declared: child, Roots: files}
	}
	p.retainProjection(id, inputprojection.Projection{Substitutions: plan, Inputs: bindings})
	return nil
}

func sameSubstitutionRoots(a, b []inputprojection.Root) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Source != b[i].Source || a[i].Material != b[i].Material || !slices.Equal(a[i].Files, b[i].Files) {
			return false
		}
	}
	return true
}

func (l *Loader) substitutionSource(source manifest.NamedResource, expected *store.MaterialKey) *store.SourceArtifact {
	input, _ := l.Store.GetArtifact(source, sourceMaterialFacets).(*store.SourceArtifact)
	if !input.Available() || expected != nil && input.MaterialKey(sourceMaterialFacets) != *expected {
		return nil
	}
	return input
}

func (l *Loader) substitutionRoots(
	id manifest.NamedResource,
	roots map[manifest.NamedResource][]string,
) []inputprojection.Root {
	if roots == nil {
		if occurrence, ok := l.catalogOccurrence(id); ok {
			source, _, _ := occurrence.SourcePath()
			roots = map[manifest.NamedResource][]string{source: occurrence.facts.roots}
		}
	}
	if len(roots) == 0 {
		return nil
	}
	bound := make([]inputprojection.Root, 0, len(roots))
	for source, files := range roots {
		input := l.substitutionSource(source, nil)
		if len(files) == 0 || input == nil {
			return nil
		}
		// A later source mount can evict a builder before the comparison.
		for _, file := range files {
			if slices.Contains(manifest.KustomizeBuilderFilenames, filepath.Base(file)) &&
				!l.packageProjectionKnown(filepath.Join(input.LocalPath, filepath.FromSlash(file))) {
				return nil
			}
		}
		bound = append(bound, inputprojection.Root{
			Source: source, Material: input.MaterialKey(sourceMaterialFacets), Files: files,
		})
	}
	slices.SortFunc(bound, func(a, b inputprojection.Root) int { return a.Source.Compare(b.Source) })
	return bound
}

func (p *substitutionResolution) resolveInheritedPath(
	ctx context.Context,
	id manifest.NamedResource,
	child *manifest.Kustomization,
	record *manifest.DiscoveryRecord,
) error {
	l := p.loader
	if !manifest.HasEnvsubstReference(child.Path) {
		return nil
	}
	if child.Labels[manifest.SubstituteAnnotationKey] == kustomizev1.DisabledValue ||
		child.Annotations[manifest.SubstituteAnnotationKey] == kustomizev1.DisabledValue {
		return nil
	}
	owner := record.Parent
	if owner == (manifest.NamedResource{}) || owner == id {
		return nil
	}
	var path string
	var known bool
	source := child.EffectiveSourceID()
	var roots []string
	if occurrence, located := l.catalogOccurrence(id); located && occurrence.path != child.Path {
		source, path, _ = occurrence.SourcePath()
		known, roots = true, slices.Collect(manifest.RenderRoots(occurrence.facts.structural))
	} else {
		path, known = p.resolveValue(ctx, owner, child.Path)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	parent, found := l.pathCatalog(ctx, owner, &p.catalogs)
	if !found {
		return nil
	}
	if known {
		if path == child.Path {
			return nil
		}
		if roots == nil {
			projected := *child
			projected.Path = path
			roots = slices.Collect(manifest.RenderRoots(&projected))
		}
		record.ContentRoots = map[manifest.NamedResource][]string{source: roots}
	} else {
		source = parent.EffectiveSourceID()
		record.ContentRoots = map[manifest.NamedResource][]string{source: {""}}
		producer := l.Index.Records[owner]
		producer.StaticOutput = false
		producer.ContentRoots = map[manifest.NamedResource][]string{source: {""}}
		l.Index.Records[owner] = producer
	}
	l.Index.Records[id] = *record
	return nil
}

func (p *substitutionResolution) retainProjection(id manifest.NamedResource, projection inputprojection.Projection) {
	if p.projections == nil {
		p.projections = map[manifest.NamedResource]inputprojection.Projection{}
	}
	p.projections[id] = projection
}

func (p *substitutionResolution) resolveRecord(ctx context.Context, id manifest.NamedResource) error {
	l := p.loader
	kind := id.KindInfo()
	// Non-runnable inputs can participate in a selector before their owner publishes them.
	if kind.TypedLabels && !kind.Runnable && l.Options.Session.ComparesDeclarations() {
		if occurrence, ok := l.catalogOccurrence(id); ok && occurrence.facts.labeled {
			p.retainProjection(id, inputprojection.Projection{Selector: occurrence.facts.catalog})
		}
		return nil
	}
	if !kind.Structural {
		return nil
	}
	record := l.Index.Records[id]
	child := l.pathDeclaration(id, &record)
	if child == nil {
		return nil
	}
	if child.PostBuild != nil && len(child.PostBuild.SubstituteFrom) != 0 {
		if err := p.projectSubstitutions(ctx, id, child, record.ContentRoots); err != nil {
			return err
		}
	}
	return p.resolveInheritedPath(ctx, id, child, &record)
}

//nolint:revive // Context and independent projection policies remain explicit without a one-caller options type.
func (p *projectionInputs) readProjection(
	ctx context.Context,
	input *store.SourceArtifact,
	file string,
	active, record bool,
) (*projectionInputs, error) {
	if p != nil && p.payload != nil {
		data, err := p.payload.read(ctx)
		if err != nil {
			return nil, err
		}
		var names map[string]struct{}
		if err := json.Unmarshal(data, &names); err != nil {
			return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("decode substitution names: %w", err), "")
		}
		return &projectionInputs{
			payload:    p.payload,
			Names:      names,
			Known:      p.Known,
			NamesKnown: true,
		}, nil
	}
	raw, err := fs.ReadFile(input.FS, file)
	if err != nil {
		return nil, nil //nolint:nilerr,nilnil // A missing file invalidates the projection, not the render.
	}
	docs, decoded := projectionDocuments(raw)
	inputs := &projectionInputs{Known: decoded, NamesKnown: active}
	if !active {
		return inputs, nil
	}
	inputs.Names = projectionSubstitutionNames(docs, active)
	if record {
		// A null set means unknown syntax. An empty object proves that no variable is used.
		data, err := json.Marshal(inputs.Names)
		if err != nil {
			return nil, manifest.NewError(manifest.ErrFlux, fmt.Errorf("encode substitution names: %w", err), "")
		}
		inputs.payload = &inputPayload{data: data}
	}
	return inputs, nil
}

func projectionSubstitutionNames(docs []manifest.DocOccurrence, active bool) map[string]struct{} {
	var names map[string]struct{}
	for i := range docs {
		data, err := values.SubstitutionDocument(docs[i], active)
		if err != nil {
			return nil
		}
		if data == nil {
			continue
		}
		current := values.SubstitutionNames(data)
		if current == nil {
			return nil
		}
		if names == nil {
			names = current
		} else {
			maps.Copy(names, current)
		}
	}
	if names == nil {
		names = map[string]struct{}{}
	}
	return names
}
