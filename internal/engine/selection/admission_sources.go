package selection

import (
	"iter"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type comparisonSlot struct {
	bindings store.ProducerBindings
	id       manifest.NamedResource
}

func (c *admissionClosure) comparisonSlot(id manifest.NamedResource) comparisonSlot {
	bindings := store.Bindings(c.facts.SelectionIndex())
	slot, _ := bindings.Slot(id)
	return comparisonSlot{bindings: bindings, id: slot}
}

func comparisonInputs(delta *change.Set, slot comparisonSlot) iter.Seq2[manifest.NamedResource, change.InputChange] {
	return func(yield func(manifest.NamedResource, change.InputChange) bool) {
		if delta == nil {
			return
		}
		if slot.bindings.Empty() {
			delta.Inputs(slot.id)(yield)
			return
		}
		delta.Inputs(slot.id)(func(id manifest.NamedResource, changed change.InputChange) bool {
			id, _ = slot.bindings.Producer(id)
			return yield(id, changed)
		})
	}
}

func (c *admissionClosure) sources(id manifest.NamedResource) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		var record manifest.DiscoveryRecord
		if c.incoming(id).Obj != nil {
			record = c.record(id)
		} else {
			record = c.contentRecord(id)
		}
		if len(record.ContentRoots) != 0 && c.incoming(id).Obj == nil {
			for source := range record.ContentRoots {
				if !yield(source) {
					return
				}
			}
			return
		}
		yield(c.objectSource(c.object(id), &record))
	}
}

func (c *admissionClosure) sourceFiles(source manifest.NamedResource) iter.Seq[string] {
	return func(yield func(string) bool) {
		evidence := c.boundSource(source)
		if evidence.Delta == nil {
			return
		}
		for _, file := range evidence.Files {
			c.objects.WorkScope().Admission().Add(&manifest.WorkCounts{FileEntries: 1})
			if file.Indexed == "" {
				continue
			}
			if !yield(file.Indexed) {
				return
			}
		}
	}
}

func (c *admissionClosure) seedChangedReaders(file string) {
	index := c.facts.SelectionIndex()
	direct := index.Readers[file]
	for i := range direct {
		c.seedChangedReader(&direct[i], file, true)
	}
	for reader := range index.ReadersOfFile(path.Dir(file)) {
		if !reader.Exact {
			c.seedChangedReader(&reader, file, false)
		}
	}
}

// A head-only render still needs the older material for an already emitted source.
func (c *admissionClosure) demandComparisonSources() {
	changes := c.proposal.Request.Changes
	for source := range changes.Sources() {
		owner := changes.PendingSourceOwner(source, c.context.Side)
		if change.GeneratedMaterializer(owner, source) {
			c.prepareMaterializer(owner, change.Comparison{}, true)
		}
	}
}

func (c *admissionClosure) prepareMaterializer(id manifest.NamedResource, comparison change.Comparison, required bool) {
	if comparison.Known && !comparison.Changed {
		return
	}
	state := c.states[id]
	if state.materializationChecked {
		return
	}
	if !comparison.Known && !required {
		if c.materializerInputsUnchanged(id) {
			return
		}
		state = c.states[id]
	}
	state.materializationChecked = true
	c.states[id] = state
	c.demandMaterialization(id)
}

func (c *admissionClosure) materializerInputsUnchanged(id manifest.NamedResource) bool {
	record := c.record(id)
	if !record.StaticOutput || record.File == "" || c.replace[id] || c.states[id].changed {
		return false
	}
	object := c.object(id)
	if object == nil || !c.materializerDeclarationUnchanged(id, object, &record) ||
		c.affected(id, object) || !c.states[id].affectedKnown {
		return false
	}
	for ref := range c.references(id, object) {
		switch {
		case ref.Ordering:
		case ref.ReadsSourceTree():
			// A copy-path miss alone cannot exclude readers behind the generated output.
			evidence := c.boundSource(ref.NamedResource)
			declared := ref.NamedResource == manifest.BootstrapSourceID || evidence.Declaration != nil
			sameDeclaration := declared &&
				manifest.Equal(evidence.Declarations[manifest.TreeBase], evidence.Declarations[manifest.TreeHead])
			before, after := evidence.Snapshots[manifest.TreeBase], evidence.Snapshots[manifest.TreeHead]
			sameTree := evidence.comparisonAvailable(true) && evidence.Delta.Len() == 0 &&
				before.SameMaterial(after, store.ArtifactRevision|store.ArtifactOrigin)
			if !sameDeclaration || !sameTree {
				return false
			}
		default:
			if comparison := c.outputChanged(id, &ref, object); !comparison.Known || comparison.Changed {
				return false
			}
		}
	}
	return true
}

func (c *admissionClosure) materializerDeclarationUnchanged(
	id manifest.NamedResource, object manifest.BaseManifest, record *manifest.DiscoveryRecord,
) bool {
	if !c.compareDeclarationFile(id, manifest.NamedResource{}, record, true).stable {
		return false
	}
	if c.declarationChanged(id, object, false).Changed {
		return false
	}
	if object == c.catalogWitness(id) {
		return true
	}
	comparison := c.outputChanged(id, new(manifest.Reference{NamedResource: id}), object)
	return comparison.Known && !comparison.Changed
}

func (c *admissionClosure) demandMaterialization(id manifest.NamedResource) {
	status, _ := c.objects.GetStatus(id)
	output, _ := c.objects.GetArtifact(id, store.ArtifactContent).(*store.Emission)
	if output.HasCurrentInventory() {
		return
	}
	if status.Outcome() == store.OutcomePending || output != nil && !output.Reads.Valid() {
		c.add(id, admissionRole{needed: true, ordinary: true})
		c.acquire(Demand{Identity: id, Materialize: true})
	}
}

func (c *admissionClosure) seedChangedReader(reader *manifest.FileReader, file string, exactFile bool) {
	c.objects.WorkScope().Admission().Add(&manifest.WorkCounts{ReaderEdges: 1})
	if !c.changedClaim(reader, file, exactFile) {
		return
	}
	id := reader.Reader
	if !reader.Materialize {
		state := c.states[id]
		state.seed = true
		c.states[id] = state
		return
	}
	if c.replace[id] {
		return
	}
	c.add(id, admissionRole{needed: true, ordinary: true})
	if c.proposal.Request.construction && !id.KindInfo().Render &&
		!c.facts.SelectionIndex().Records[id].StaticOutput {
		c.prepareMaterializer(id, change.Comparison{}, true)
	}
}

func (c *admissionClosure) boundReaderSource(reader *manifest.FileReader, indexed bool) *SourceFacts {
	evidence := c.boundSource(reader.Source)
	if evidence.Delta != nil || !indexed || reader.Materialize || !manifest.HasEnvsubstReference(reader.Source.Kind) {
		return evidence
	}
	// A parent can substitute the source kind after discovery observes the checkout read.
	record := c.record(reader.Reader)
	if record.Pinned {
		return evidence
	}
	for i := range record.Productions {
		production := &record.Productions[i]
		source := production.Source
		if production.Owner == (manifest.NamedResource{}) || source.Name != reader.Source.Name ||
			source.Namespace != reader.Source.Namespace {
			continue
		}
		candidate := c.boundSource(source)
		if candidate.Delta != nil && candidate.Input.CheckoutView() && candidate.Input.Available() &&
			candidate.Origin == c.context.Root {
			return candidate
		}
	}
	return evidence
}

func (c *admissionClosure) changedClaim(readerValue *manifest.FileReader, file string, indexed bool) bool {
	reader := *readerValue

	evidence := c.boundReaderSource(&reader, indexed)
	delta, input, paired := evidence.Delta, evidence.Input, evidence.Paired
	if delta == nil {
		return false
	}
	if !paired && c.record(reader.Reader).Pinned {
		return false
	}
	if !c.fileChanged(evidence, file).changed {
		return false
	}
	contentChanged := func(reader manifest.FileReader) bool {
		if reader.Declaration == (manifest.NamedResource{}) {
			return true
		}
		if comparison := c.declarationChanged(
			reader.Declaration,
			c.object(reader.Declaration),
			false,
		); comparison.Known &&
			!comparison.Changed {
			return false
		}
		object := c.object(reader.Reader)
		matched := false
		for ref := range c.references(reader.Reader, object) {
			if ref.Ordering || ref.NamedResource != reader.Declaration ||
				!c.reverse(reader.Reader, object, &ref) {
				continue
			}
			matched = true
			if comparison := c.outputChanged(reader.Reader, new(ref), object); !comparison.Known || comparison.Changed {
				return true
			}
		}
		return !matched
	}
	return c.completeChangedClaim(
		&completeChangedClaimState{
			reader:         &reader,
			file:           &file,
			delta:          &delta,
			input:          &input,
			contentChanged: &contentChanged,
			indexed:        indexed,
		},
	)
}

func (c *admissionClosure) changedInput(consumer, dependency manifest.NamedResource) bool {
	changes := c.proposal.Request.Changes
	slot := c.comparisonSlot(dependency)
	for source := range changes.InputSources(slot.id) {
		if c.comparisonInputChanged(consumer, dependency, c.boundSource(source), slot) {
			return true
		}
	}
	return false
}

type productionCoordinates struct{ relative, indexed string }

func (c *admissionClosure) coordinates(pValue *manifest.Production) productionCoordinates {
	p := *pValue

	if filepath.IsAbs(p.Path) {
		evidence := c.boundSource(p.Source)
		root := c.context.Root
		if evidence.Input != nil {
			root = evidence.Input.LocalPath
		}
		relative, err := filepath.Rel(root, p.Path)
		if err != nil {
			return productionCoordinates{}
		}
		relative = filepath.ToSlash(relative)
		indexed, _ := evidence.Input.IndexPath(c.context.Root, relative)
		return productionCoordinates{relative: relative, indexed: indexed}
	}
	return productionCoordinates{relative: p.File, indexed: p.File}
}

//nolint:gocritic // slices.ContainsFunc requires the value-parameter method type.
func (c *admissionClosure) changedProduction(p manifest.Production) bool {
	return c.productionChanged(&p, nil)
}

func (c *admissionClosure) productionChanged(p *manifest.Production, coordinates *productionCoordinates) bool {
	if p.File == "" {
		return false
	}
	if p.Owner == (manifest.NamedResource{}) && p.Source == manifest.BootstrapSourceID {
		if record, _ := c.facts.SelectionIndex().Lookup(p.Authored); record.Path != "" && record.Path != p.Path {
			return false
		}
	}
	delta, _, paired := c.delta(p.Source)
	if delta == nil {
		return false
	}
	if coordinates == nil {
		coordinates = new(c.coordinates(p))
	}
	if coordinates.indexed == "" {
		return false
	}
	if paired {
		return delta.Contains(coordinates.relative)
	}
	return delta.Contains(coordinates.indexed)
}

// refValue MUST come from references for this object.
func (c *admissionClosure) reverse(
	id manifest.NamedResource,
	object manifest.BaseManifest,
	refValue *manifest.Reference,
) bool {
	target := refValue.NamedResource
	if object != nil {
		if refValue.AffectedInput() || refValue.Ordering && !refValue.Optional {
			return true
		}
		matched := false
		c.references(id, object)(func(input manifest.Reference) bool {
			matched = (input.AffectedInput() || input.Ordering && !input.Optional) && input.NamedResource == target
			return !matched
		})
		return matched
	}
	occurrence, ok := c.catalogOccurrence(id)
	if !ok {
		return refValue.ContentInput() || refValue.Ordering && !refValue.Optional
	}
	for i := range occurrence.Refs {
		original := &occurrence.Refs[i]
		if (!original.Ordering || original.Optional) && !slices.Contains(occurrence.Reverse, original.NamedResource) {
			continue
		}
		input, _ := ResolveReferenceNamespace(*original, id.Namespace, replaceDefaultNamespace)
		if input.NamedResource == target {
			return true
		}
	}
	return false
}

type completeChangedClaimState struct {
	reader         *manifest.FileReader
	file           *string
	delta          **change.Set
	input          **store.SourceArtifact
	contentChanged *func(reader manifest.FileReader) bool
	indexed        bool
}

func (c *admissionClosure) completeChangedClaim(scope *completeChangedClaimState) bool {
	if !(*scope.contentChanged)((*scope.reader)) {
		return false
	}
	if scope.indexed {
		return true
	}
	readers := c.facts.SelectionIndex().Readers[*scope.file]
	for i := range readers {
		actual := &readers[i]
		c.objects.WorkScope().Admission().Add(&manifest.WorkCounts{ReaderEdges: 1})
		if actual.Reader == scope.reader.Reader {
			if !(*scope.contentChanged)(*actual) {
				continue
			}
			if c.boundReaderSource(actual, true).Delta == (*scope.delta) {
				return true
			}
		}
	}
	record := c.contentRecord(scope.reader.Reader)
	if roots, known := record.ContentRoots[scope.reader.Source]; known {
		if (*scope.input) != nil {
			relative, known := (*scope.input).SourcePath(c.context.Root, *scope.file)
			if !known {
				return false
			}
			(*scope.file) = relative
		}
		return slices.ContainsFunc(roots, func(root string) bool {
			return root == "." || root == "" || manifest.HasEnvsubstReference(root) || (*scope.file) == root ||
				strings.HasPrefix((*scope.file), strings.TrimSuffix(root, "/")+"/")
		})
	}
	return true
}

func (*admissionClosure) objectSource(
	object manifest.BaseManifest, record *manifest.DiscoveryRecord,
) manifest.NamedResource {
	for ref := range manifest.References(object, manifest.ReferenceRelations) {
		if ref.BindsSource() && ref.NamedResource != manifest.BootstrapSourceID {
			return ref.NamedResource
		}
	}
	for _, ref := range record.Refs {
		if ref.KindInfo().SourceArtifact {
			return ref
		}
	}
	return manifest.BootstrapSourceID
}

func (c *admissionClosure) comparisonInputChanged(
	consumer, dependency manifest.NamedResource,
	evidence *SourceFacts,
	slot comparisonSlot,
) bool {
	source := evidence.Source
	delta, input, paired := evidence.Delta, evidence.Input, evidence.Paired
	if delta == nil {
		return false
	}
	proofs := c.productions(dependency)
	if len(proofs) != 0 && !slices.ContainsFunc(proofs, func(proof manifest.Production) bool {
		qualified, _, _ := c.delta(proof.Source)
		return qualified == delta
	}) {
		return false
	}
	for id, changed := range comparisonInputs(delta, slot) {
		if c.comparisonRecordChanged(
			id,
			changed,
			&comparisonInput{
				consumer:   consumer,
				dependency: dependency,
				evidence:   evidence,
				source:     source,
				delta:      delta,
				input:      input,
				paired:     paired,
			},
		) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) fileOwnersUnchanged(indexed string, source manifest.NamedResource) bool {
	owners := c.facts.SelectionIndex().OwnersOfFile(indexed).Owners
	return len(owners) != 0 && !slices.ContainsFunc(owners, func(owner manifest.NamedResource) bool {
		return c.changedClaim(new(manifest.FileReader{Reader: owner, Source: source}), indexed, false)
	})
}

func (c *admissionClosure) comparisonIndexedFile(file string, input *store.SourceArtifact, paired bool) string {
	if paired && input != nil {
		indexed, _ := input.IndexPath(c.context.Root, file)
		return indexed
	}
	return file
}

func (c *admissionClosure) comparisonInputLocal(evidence *SourceFacts, delta *change.Set, file string) bool {
	base, known := evidence.Input.IndexPath(c.context.Root, ".")
	if !known {
		return false
	}
	if base != "." && file != base && !strings.HasPrefix(file, base+"/") {
		return false
	}
	_, origins, _ := delta.ForSource(manifest.BootstrapSourceID)
	local := false
	for _, origin := range origins {
		local = local ||
			origin.WorkingTree() && origin.OriginPath(origin.LocalPath) == c.context.Root
	}
	if (origins[0] != nil || origins[1] != nil) && !local {
		return false
	}
	return true
}

func (c *admissionClosure) inputSourceMatches(id, consumer, source manifest.NamedResource) bool {
	if id.Namespace != "" {
		return true
	}
	readerSource := c.source(consumer)
	if readerSource == source {
		return true
	}
	if source == manifest.BootstrapSourceID {
		_, artifact, paired := c.delta(readerSource)
		if !paired && artifact.WorkingTree() && artifact.OriginPath(artifact.LocalPath) == c.context.Root {
			return true
		}
	}
	return false
}

type comparisonInput struct {
	consumer, dependency, source manifest.NamedResource
	evidence                     *SourceFacts
	delta                        *change.Set
	input                        *store.SourceArtifact
	paired                       bool
}

func (c *admissionClosure) comparisonRecordChanged(
	id manifest.NamedResource,
	changed change.InputChange,
	scope *comparisonInput,
) bool {
	if scope.consumer == scope.dependency && !scope.delta.Contains(changed.File) {
		return false
	}
	if id.Group != scope.dependency.Group || id.Kind != scope.dependency.Kind || id.Name != scope.dependency.Name ||
		id.Namespace != "" && id.Namespace != scope.dependency.Namespace {
		return false
	}
	file := changed.File
	if occurrence, located := c.catalogOccurrence(
		scope.dependency,
	); changed.Unbound &&
		(located || len(c.facts.SelectionIndex().Claims) != 0 || len(c.facts.SelectionIndex().Readers) != 0) {
		indexed := c.comparisonIndexedFile(file, scope.input, scope.paired)
		if indexed == "" {
			return false
		}
		if located && indexed != c.fileCoordinate(occurrence.Declaration) {
			return false
		}
		if !located && c.fileOwnersUnchanged(indexed, scope.source) {
			return false
		}
	}
	if !scope.paired && (scope.input == nil || !c.comparisonInputLocal(scope.evidence, scope.delta, file)) {
		return false
	}
	return c.inputSourceMatches(id, scope.consumer, scope.source)
}
