package change

import (
	"cmp"
	"context"
	"fmt"
	"io/fs"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// WithDeclarations freezes observed authoritative declaration and reference comparisons before dispatch.
// Only completed producer output is prepared comparison authority; raw producer-owned input is excluded.
// Missing preparation is unknown. Inventory removals require the same source generation at consumption.
func (s *Set) WithDeclarations(
	ctx context.Context,
	input *DeclarationInputs,
) (*Set, error) {
	if s == nil {
		return nil, nil //nolint:nilnil // A nil result denotes successful absence.
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context: %w", err)
	}
	out := *s
	d := declarationScope{changes: s, out: &out, input: input}
	if input.ReuseAuthored {
		d.compareInventories()
		if maps.EqualFunc(s.removals, out.removals, func(before, after declarationRemovals) bool {
			return before.inputs == after.inputs && maps.Equal(before.records, after.records)
		}) {
			return s, nil
		}
		return &out, nil
	}
	out.declarations = maps.Clone(s.declarations)
	if out.declarations == nil {
		out.declarations = map[comparisonKey]declarationComparison{}
	}
	for key, comparison := range out.declarations { //nolint:gocritic // Map iteration preserves a value snapshot without an extra lookup.
		comparison.objects, comparison.reference, comparison.changed = [2]manifest.BaseManifest{}, nil, false
		out.declarations[key] = comparison
	}
	if input.Stores[0] == nil || input.Stores[1] == nil {
		return out.freezeSources(), nil
	}
	for side := range input.Stores {
		if err := d.capture(ctx, side, input.Prepared[side]); err != nil {
			return nil, err
		}
	}
	d.markOneSided()
	d.applyCopied()
	for id, left := range d.objects[0] {
		if err := d.compare(ctx, id, &left); err != nil {
			return nil, err
		}
	}
	return out.freezeSources(), nil
}

type declarationScope struct {
	input   *DeclarationInputs
	changes *Set
	objects [2]map[manifest.NamedResource]declaration
	copied  map[*Set]*Set
	out     *Set
}

type declaration struct {
	object      manifest.BaseManifest
	document    map[string]any
	productions []manifest.Production
	source      manifest.NamedResource
}

func (d *declarationScope) capture(
	ctx context.Context,
	side int,
	prepared map[manifest.NamedResource]store.Child,
) error {
	st := d.input.Stores[side]
	stored := st.Objects()
	objects := make(map[manifest.NamedResource]declaration, max(len(stored), len(prepared)))
	for _, obj := range stored {
		id := obj.Named()
		if current, doc := st.DeclarationDocument(id); current == obj {
			objects[id] = declaration{object: obj, document: doc}
		}
	}
	for id := range prepared {
		if _, known := objects[id]; !known {
			child := prepared[id]
			objects[id] = declaration{object: child.Obj, document: child.Doc, productions: child.Productions}
		}
	}
	for id, child := range objects {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("context: %w", err)
		}
		source, known := d.declarationSource(side, &child)
		if !known {
			delete(objects, id)
			continue
		}
		child.source = source
		objects[id] = child
	}
	d.objects[side] = objects
	return nil
}

func (d *declarationScope) declarationSource(side int, child *declaration) (manifest.NamedResource, bool) {
	st := d.input.Stores[side]
	productions := child.productions
	if len(productions) == 0 {
		productions = st.Productions(child.object.Named(), nil)
	}
	source := manifest.BootstrapSourceID
	for i := range productions {
		ref := productions[i].Source
		if ref == (manifest.NamedResource{}) {
			ref = manifest.BootstrapSourceID
		}
		if i != 0 && ref != source {
			return source, false
		}
		source = ref
	}
	_, snapshots, _ := d.changes.ForSource(source)
	return source, snapshots[side] != nil && snapshots[side] == st.GetArtifact(source, store.ArtifactContent)
}

func (d *declarationScope) markOneSided() {
	d.compareInventories()
	for side, declarations := range d.objects {
		for id, child := range declarations {
			if _, present := d.objects[1-side][id]; present {
				continue
			}
			source := child.source
			delta, _, _ := d.changes.ForSource(source)
			if delta == nil {
				continue
			}
			key := comparisonKey{source: source, owner: id, input: id}
			comparison := d.out.declarations[key]
			comparison.objects[side], comparison.changed = child.object, true
			d.out.declarations[key] = comparison
			productions := d.input.Stores[side].Productions(id, nil)
			for i := range productions {
				production := &productions[i]
				if production.Source == source && production.File != "" && delta.Contains(production.File) {
					d.copyInput(delta, id, production.File)
				}
			}
		}
	}
}

func (d *declarationScope) copyInput(delta *Set, id manifest.NamedResource, file string) {
	if d.copied == nil {
		d.copied = map[*Set]*Set{}
	}
	local := d.copied[delta]
	if local == nil {
		clone := *delta
		clone.inputs = maps.Clone(delta.inputs)
		if clone.inputs == nil {
			clone.inputs = map[manifest.NamedResource]InputChange{}
		}
		local = &clone
		d.copied[delta] = local
	}
	local.inputs[id] = InputChange{File: file}
}

func (d *declarationScope) applyCopied() {
	if len(d.copied) == 0 {
		return
	}
	d.out.sources = maps.Clone(d.changes.sources)
	for source := range d.out.sources {
		evidence := d.out.sources[source]
		if local := d.copied[evidence.changes]; local != nil {
			evidence.changes = local
			d.out.sources[source] = evidence
		}
	}
	if local := d.copied[d.changes]; local != nil {
		d.out.inputs = local.inputs
	}
}

func (d *declarationScope) compare(ctx context.Context, id manifest.NamedResource, left *declaration) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("context: %w", err)
	}
	if kind := manifest.KindOf(left.object); kind.Runnable && !kind.Render {
		return nil
	}
	right, ok := d.objects[1][id]
	if !ok || left.source != right.source {
		return nil
	}
	children := [2]declaration{*left, right}
	if !d.validSourcePaths(ctx, &children) {
		return nil
	}
	equal, err := manifest.OutputEqual(left.object, right.object, [2]map[string]any{left.document, right.document})
	if err != nil {
		return err
	}
	key := comparisonKey{source: left.source, owner: id, input: id}
	comparison := d.out.declarations[key]
	comparison.objects, comparison.changed = [2]manifest.BaseManifest{left.object, right.object}, !equal
	d.out.declarations[key] = comparison
	return d.compareReferences(ctx, id, &children, &comparison)
}

func (d *declarationScope) validSourcePaths(_ context.Context, children *[2]declaration) bool {
	for side := range children {
		child := &children[side]
		ref, path, applies := child.object.SourcePath()
		if !applies {
			continue
		}
		input, _ := d.input.Stores[side].GetArtifact(ref, store.ArtifactContent).(*store.SourceArtifact)
		if input == nil || input.FS == nil {
			continue
		}
		info, err := fs.Stat(input.FS, cmp.Or(manifest.NormalizeClaimBase(path), "."))
		if err != nil || !info.IsDir() {
			return false
		}
	}
	return true
}

func (d *declarationScope) sameInputs(ctx context.Context, comparison *declarationComparison) (bool, error) {
	if d.input.Resolve == nil || !comparison.inputKnown[0] || !comparison.inputKnown[1] {
		return false, nil
	}
	projections := comparison.inputContent
	for side, projection := range projections {
		plan := projection.Substitutions
		if plan == nil || !manifest.Equal(plan.Declared, comparison.objects[side]) {
			return false, nil
		}
		for i := range projection.Inputs {
			input := &projection.Inputs[i]
			data, ok := d.objects[side][input.Reference.NamedResource].object.(manifest.Data)
			if !ok || !manifest.ValueEqual(data, input.Facts.Data) {
				return false, nil
			}
		}
	}
	var content [2]any
	for side, projection := range projections {
		value, err := d.input.Resolve(ctx, side, projection.Substitutions)
		if err != nil || value == nil {
			return false, err
		}
		content[side] = value
	}
	return manifest.ValueEqual(content[0], content[1]), nil
}

func dataReferences(obj manifest.BaseManifest, work *manifest.WorkRecord) []manifest.Reference {
	var refs []manifest.Reference
	for ref := range manifest.References(obj, manifest.ReferenceRelations) {
		work.Add(&manifest.WorkCounts{ReaderEdges: 1})
		if ref.ContentInput() && ref.Selector == nil && ref.KindInfo().Data {
			refs = append(refs, ref.Clone())
		}
	}
	return refs
}

func (d *declarationScope) compareReferences(
	ctx context.Context,
	id manifest.NamedResource,
	children *[2]declaration,
	owner *declarationComparison,
) error {
	work := d.input.Work.Source(children[0].source).Record(manifest.WorkPreparation, "declarations")
	before := dataReferences(children[0].object, work)
	after := dataReferences(children[1].object, work)
	var checked, sameInputs bool
	for i := range before {
		ref := &before[i]
		if !slices.ContainsFunc(after, func(other manifest.Reference) bool {
			return referencesEqual(ref, &other)
		}) {
			continue
		}
		inputs := [2]declaration{d.objects[0][ref.NamedResource], d.objects[1][ref.NamedResource]}
		comparison, err := referenceChanged(ref, &inputs)
		if err != nil {
			return err
		}
		if !comparison.Known {
			continue
		}
		if comparison.Changed && !checked {
			sameInputs, err = d.sameInputs(ctx, owner)
			if err != nil {
				return err
			}
			checked = true
		}
		key := comparisonKey{
			source: children[0].source, owner: id, input: ref.NamedResource, use: ref.Use, position: ref.Position,
		}
		d.out.declarations[key] = declarationComparison{
			objects:   [2]manifest.BaseManifest{children[0].object, children[1].object},
			reference: ref,
			changed:   comparison.Changed && !sameInputs,
		}
	}
	return nil
}

// Comparison grants a change verdict only when Known is true.
type Comparison struct{ Changed, Known bool }

func referenceChanged(ref *manifest.Reference, inputs *[2]declaration) (Comparison, error) {
	var values [2]string
	for side := range inputs {
		data, ok := inputs[side].object.(manifest.Data)
		if !ok {
			return Comparison{}, nil
		}
		if ref.Key != "" {
			value, err := data.Value(ref.Key)
			if err != nil || value.Encrypted || !value.Found {
				return Comparison{}, nil //nolint:nilerr // Unreadable values leave comparison unknown.
			}
			values[side] = value.Value
		}
	}
	if ref.Key != "" {
		return Comparison{Changed: values[0] != values[1], Known: true}, nil
	}
	docs := [2]map[string]any{inputs[0].document, inputs[1].document}
	equal, err := manifest.OutputEqual(inputs[0].object, inputs[1].object, docs)
	if err != nil {
		return Comparison{}, err
	}
	return Comparison{Changed: !equal, Known: true}, nil
}

func (s *Set) freezeSources() *Set {
	snapshots := map[*store.SourceArtifact]*store.SourceArtifact{}
	s.origins = freezeArtifacts(s.origins, snapshots)
	s.sources = maps.Clone(s.sources)
	locals := map[*Set]*Set{}
	for source := range s.sources {
		evidence := s.sources[source]
		evidence.artifacts = freezeArtifacts(evidence.artifacts, snapshots)
		if evidence.changes != nil {
			original := evidence.changes
			local := locals[original]
			if local == nil {
				copied := *original
				copied.origins = freezeArtifacts(copied.origins, snapshots)
				copied.sources, copied.groups, copied.declarations, copied.removals = nil, nil, nil, nil
				local = &copied
				locals[original] = local
			}
			evidence.changes = local
		}
		s.sources[source] = evidence
	}
	s.groupSources()
	return s
}

func freezeArtifacts(
	inputs [2]*store.SourceArtifact,
	snapshots map[*store.SourceArtifact]*store.SourceArtifact,
) [2]*store.SourceArtifact {
	for side, input := range inputs {
		if input == nil {
			continue
		}
		if snapshot := snapshots[input]; snapshot != nil {
			inputs[side] = snapshot
			continue
		}
		snapshot := *input
		snapshot.Reads, snapshot.ContentFingerprint = nil, nil
		snapshot.Metadata = maps.Clone(input.Metadata)
		snapshot.Warnings = slices.Clone(input.Warnings)
		for i := range snapshot.Warnings {
			snapshot.Warnings[i].Detail = slices.Clone(snapshot.Warnings[i].Detail)
		}
		inputs[side] = &snapshot
		snapshots[input] = &snapshot
	}
	return inputs
}

func (s *Set) declaredChanged(source, id manifest.NamedResource) Comparison {
	if s == nil {
		return Comparison{}
	}
	fact := s.declarations[comparisonKey{source: source, owner: id, input: id}]
	return Comparison{Changed: fact.declared[0] != fact.declared[1], Known: fact.declaredKnown}
}

// DeclarationChanged MUST retain comparison-only behavior for a nil content value.
func (s *Set) DeclarationChanged(
	side manifest.TreeSide,
	source, id manifest.NamedResource,
	content *store.DeclarationContent,
) Comparison {
	comparison := s.declaredChanged(source, id)
	if content != nil && content.Exact == "" {
		return Comparison{}
	}
	if !comparison.Known || comparison.Changed || content == nil || side > manifest.TreeHead {
		return comparison
	}
	fact := s.declarations[comparisonKey{source: source, owner: id, input: id}]
	current := content.Exact
	if fact.implicitNamespace[side] && content.Namespace != "" && content.Namespace == id.Namespace {
		current = content.WithoutNamespace
	}
	if current == "" {
		return Comparison{}
	}
	return Comparison{Changed: current != fact.declared[side], Known: true}
}

// OutputChanged reads a frozen verdict only while the same local declaration and reference apply.
// Source artifact applicability MUST be checked by the caller against ForSource first.
//
//nolint:gocritic // OutputChanged preserves the SDK reference value snapshot.
func (s *Set) OutputChanged(
	side manifest.TreeSide,
	source manifest.NamedResource,
	ref manifest.Reference,
	current manifest.BaseManifest,
) Comparison {
	if s == nil || current == nil || side > manifest.TreeHead {
		return Comparison{}
	}
	fact, ok := s.declarations[comparisonKey{source: source, owner: current.Named(), input: ref.NamedResource, use: ref.Use, position: ref.Position}]
	if !ok || current != fact.objects[side] || fact.objects[manifest.TreeHead-side] == nil {
		return Comparison{}
	}
	if ref.Use != "" && (fact.reference == nil || !referencesEqual(&ref, fact.reference)) {
		return Comparison{}
	}
	return Comparison{Changed: fact.changed, Known: true}
}

// OppositeDeclaration must never substitute compact selector evidence for a published declaration.
// Source artifact applicability MUST be checked by the caller against ForSource first.
func (s *Set) OppositeDeclaration(
	side manifest.TreeSide,
	source, id manifest.NamedResource,
	current manifest.BaseManifest,
) manifest.BaseManifest {
	if s == nil || side > manifest.TreeHead {
		return nil
	}
	fact := s.declarations[comparisonKey{source: source, owner: id, input: id}]
	if current != fact.objects[side] {
		return nil
	}
	opposite := manifest.TreeHead - side
	if current == nil && fact.objects[opposite] == nil {
		return fact.inputContent[opposite].Selector
	}
	return fact.objects[opposite]
}

func referencesEqual(a, b *manifest.Reference) bool {
	left, right := a.DependencyRef, b.DependencyRef
	left.ReadyExpr, right.ReadyExpr = nil, nil
	if left != right || (a.ReadyExpr == nil) != (b.ReadyExpr == nil) ||
		a.ReadyExpr != nil && *a.ReadyExpr != *b.ReadyExpr {
		return false
	}
	return a.Use == b.Use && a.Position == b.Position && a.Optional == b.Optional && a.Content == b.Content &&
		a.Gate == b.Gate &&
		a.ArtifactStages == b.ArtifactStages &&
		a.Ordering == b.Ordering &&
		a.ChartPath == b.ChartPath &&
		a.Key == b.Key &&
		a.NamespaceDefault == b.NamespaceDefault &&
		a.Selector == b.Selector &&
		slices.Equal(a.Files, b.Files)
}
