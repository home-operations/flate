package selection

import (
	"cmp"
	"iter"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// SetOrderingComparison MUST precede the next construction or execution round.
func (s *Session) SetOrderingComparison(owners []manifest.NamedResource) {
	s.orderingComparison, s.comparisonOnly = owners, len(owners) != 0
}

func (c *admissionClosure) delta(source manifest.NamedResource) (*change.Set, *store.SourceArtifact, bool) {
	evidence := c.boundSource(source)
	return evidence.Delta, evidence.Input, evidence.Paired
}

func (c *admissionClosure) boundSource(source manifest.NamedResource) *SourceFacts {
	if source == (manifest.NamedResource{}) {
		source = manifest.BootstrapSourceID
	}
	if c.sourceReads != c.proposal.reads {
		clear(c.sourceFacts)
		c.sourceReads = c.proposal.reads
	}
	if facts, known := c.sourceFacts[source]; known {
		return facts
	}
	facts := c.facts.SourceFacts(source, c.proposal.reads)
	if c.proposal.reads != nil {
		if c.sourceFacts == nil {
			c.sourceFacts = make(map[manifest.NamedResource]*SourceFacts)
		}
		c.sourceFacts[source] = &facts
	}
	if facts.Derived {
		c.derive()
	}
	return &facts
}

func (c *admissionClosure) sameSourceFacts(reads *store.ReadSet) bool {
	for _, id := range slices.SortedFunc(maps.Keys(c.sourceFacts), manifest.NamedResource.Compare) {
		before := c.sourceFacts[id]
		current := c.facts.SourceFacts(id, reads)
		if !current.sameAdmissionEvidence(before) {
			return false
		}
	}
	return true
}

type fileComparison struct {
	path    string
	changed bool
}

func (f fileComparison) supportsDeclaration(indexed, authored string) bool {
	if f.changed {
		return false
	}
	if indexed == "" {
		return true
	}
	return f.path == authored
}

func (c *admissionClosure) fileChanged(evidence *SourceFacts, file string) fileComparison {
	if evidence.Paired && evidence.Input != nil {
		var mapped bool
		file, mapped = evidence.Input.SourcePath(c.context.Root, file)
		if !mapped {
			return fileComparison{}
		}
	}
	return fileComparison{path: file, changed: evidence.Delta.Contains(file)}
}

func (c *admissionClosure) inputsChanged(source manifest.NamedResource, groups ...[]string) bool {
	count := 0
	for _, inputs := range groups {
		count += len(inputs)
	}
	if count == 0 {
		return false
	}
	evidence := c.boundSource(source)
	if len(evidence.Files) == 0 {
		return false
	}
	work := c.objects.WorkScope().Admission()
	// An offset mount can map distinct indexed paths to the same source file.
	if count < len(evidence.Files) && (!evidence.Paired || evidence.Origin == c.context.Root) {
		for _, inputs := range groups {
			for _, file := range inputs {
				work.Add(&manifest.WorkCounts{FileEntries: 1})
				if evidence.Delta.Contains(file) {
					return true
				}
			}
		}
		return false
	}
	for file := range evidence.indexedFiles(work) {
		if slices.ContainsFunc(groups, func(inputs []string) bool {
			_, found := slices.BinarySearch(inputs, file)
			return found
		}) {
			return true
		}
	}
	return false
}

func (c *admissionClosure) outputChanged(
	id manifest.NamedResource,
	refValue *manifest.Reference,
	obj manifest.BaseManifest,
) change.Comparison {
	ref := *refValue
	if !c.context.SideKnown {
		return change.Comparison{}
	}

	if ref.BindsSource() && ref.ReadsSourceTree() && c.stableWorkingTreeBinding(ref.NamedResource) {
		return change.Comparison{Known: true}
	}

	source := c.source(id)
	_, _, paired := c.delta(source)
	if !paired {
		return change.Comparison{}
	}
	record, _ := c.facts.SelectionIndex().Lookup(id)
	if prepared := record.Declaration; prepared != nil && obj != prepared && record.Builder != "" &&
		!c.proposal.Request.Changes.OutputChanged(c.context.Side, source, ref, obj).Known &&
		manifest.Equal(obj, prepared) {
		child := c.preparedObject(id)
		var doc map[string]any
		if c.incoming(id).Obj != nil && c.incoming(id).Doc != nil {
			doc = c.incoming(id).Doc
		} else if c.objects.GetDeclaration(id) == obj {
			_, doc = c.objects.DeclarationDocument(id)
		}
		if child.Obj == prepared && manifest.ValueEqual(doc, child.Doc) {
			obj = prepared
		}
	}
	if ref.Use != "" && ref.Name != "" {
		input := c.object(ref.NamedResource)
		if input == nil {
			return change.Comparison{}
		}
		if comparison := c.outputChanged(
			ref.NamedResource,
			new(manifest.Reference{NamedResource: ref.NamedResource}),
			input,
		); !comparison.Known {
			return change.Comparison{}
		}
	}
	return c.proposal.Request.Changes.OutputChanged(c.context.Side, source, ref, obj)
}

// A stable working-tree binding supplies file deltas at each reader.
func (c *admissionClosure) stableWorkingTreeBinding(source manifest.NamedResource) bool {
	binding := c.boundSource(source)
	base, head := binding.Snapshots[manifest.TreeBase], binding.Snapshots[manifest.TreeHead]
	if !base.CheckoutView() || !head.CheckoutView() || binding.Input == nil {
		return false
	}
	const material = store.ArtifactContent | store.ArtifactRevision
	if !binding.Input.Reads.Valid() ||
		binding.Input.Input(material) != binding.Snapshots[c.context.Side].Input(material) {
		return false
	}
	declaration := binding.Declarations[manifest.TreeBase]
	if declaration == nil || !manifest.Equal(declaration, binding.Declarations[manifest.TreeHead]) {
		return false
	}
	bootstrap := c.boundSource(manifest.BootstrapSourceID).Snapshots
	return (base == bootstrap[manifest.TreeBase] || base.Provider == store.ProviderAlias) &&
		(head == bootstrap[manifest.TreeHead] || head.Provider == store.ProviderAlias)
}

func (c *admissionClosure) declarationChanged(
	id manifest.NamedResource,
	object manifest.BaseManifest,
	ordering bool,
) change.Comparison {
	if c.proposal.Request.Changes == nil {
		return change.Comparison{}
	}
	var document map[string]any
	if c.context.SideKnown && object != nil {
		if child := c.incoming(id); child.Obj == object {
			document = child.Doc
		} else if c.objects.GetDeclaration(id) == object {
			_, document = c.objects.DeclarationDocument(id)
		} else if record, _ := c.facts.SelectionIndex().Lookup(id); record.Declaration == object && record.Builder != "" {
			child := c.preparedObject(id)
			document = child.Doc
		}
	}
	changes := c.proposal.Request.Changes
	if ordering && c.context.SideKnown && changes.DeclarationRemoved(
		c.context.Side, id, func(source manifest.NamedResource) *store.SourceArtifact {
			return c.boundSource(source).Input
		},
	) {
		return change.Comparison{Known: true, Changed: true}
	}
	source := c.source(id)
	comparison := changes.DeclarationChanged(c.context.Side, source, id, nil)
	if !comparison.Known {
		return comparison
	}
	var evidence *store.DeclarationContent
	if document != nil {
		if c.declarationContents == nil {
			c.declarationContents = c.facts.DeclarationContents()
		}
		content := c.declarationContents(document)
		evidence = &content
	}
	return changes.DeclarationChanged(c.context.Side, source, id, evidence)
}

func (c *admissionClosure) affected(id manifest.NamedResource, obj manifest.BaseManifest) bool {
	if c.proposal.Request.Changes == nil {
		return false
	}
	state := c.states[id]
	if state.affectedKnown {
		return state.affected
	}
	result := c.deriveAffected(id, obj)
	state = c.states[id]
	state.affected, state.affectedKnown = result.changed, result.settled
	c.states[id] = state
	return result.changed
}

type affectedResult struct{ changed, settled bool }

func (c *admissionClosure) deriveAffected(id manifest.NamedResource, obj manifest.BaseManifest) affectedResult {
	if c.proposal.Request.Changes == nil {
		return affectedResult{settled: true}
	}
	if c.compareEntry(id, obj).child {
		return affectedResult{changed: true, settled: true}
	}
	return c.deriveFileAffected(id, obj)
}

func (c *admissionClosure) deriveFileAffected(id manifest.NamedResource, obj manifest.BaseManifest) affectedResult {
	record := c.contentRecord(id)
	impact := c.affectedProductions(id, &record)
	if !impact.fileOwned {
		delta, _, _ := c.delta(manifest.BootstrapSourceID)
		impact.direct = impact.direct || delta.Contains(record.File)
	}
	if impact.direct {
		comparison := c.outputChanged(id, new(manifest.Reference{NamedResource: id}), obj)
		if !comparison.Known {
			comparison = c.declarationChanged(id, obj, false)
		}
		if !comparison.Known || comparison.Changed {
			return affectedResult{changed: true, settled: true}
		}
	}
	if c.inputsChanged(manifest.BootstrapSourceID, record.Inputs) {
		if comparison := c.outputChanged(
			id,
			new(manifest.Reference{NamedResource: id}),
			obj,
		); !comparison.Known ||
			comparison.Changed {
			return affectedResult{changed: true, settled: true}
		}
	}
	return c.affectedContentReads(id, obj, &record)
}

func (c *admissionClosure) affectedContentReads(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	record *manifest.DiscoveryRecord,
) affectedResult {
	roots := c.contentRoots(id, obj, record)
	settled := true
	var generatedSources []manifest.NamedResource
	for ref := range c.references(id, obj) {
		paths, comparison, generated := c.referenceRead(id, obj, &ref, func() []string {
			return roots[ref.NamedResource]
		})
		var result affectedResult
		switch {
		case generated:
			if !paths.Handled && len(paths.Roots) == 0 && !c.reverse(id, obj, &ref) {
				continue
			}
			generatedSources = append(generatedSources, ref.NamedResource)
			result = affectedResult{changed: comparison.Changed, settled: comparison.Known}
		case paths.Handled && len(paths.Roots)+len(paths.Files) != 0:
			result = c.affectedOrdinarySourceRoots(id, ref.NamedResource, &paths, record)
		default:
			continue
		}
		if result.changed {
			return affectedResult{changed: true, settled: true}
		}
		settled = settled && result.settled
	}
	for source, paths := range roots {
		if slices.Contains(generatedSources, source) {
			continue
		}
		result := c.affectedSourceRoots(id, source, &SourceReadPaths{Roots: paths}, record)
		if result.changed {
			return affectedResult{changed: true, settled: true}
		}
		settled = settled && result.settled
	}
	return affectedResult{settled: settled}
}

type productionImpact struct{ direct, fileOwned bool }

func (c *admissionClosure) affectedProductions(
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
) productionImpact {
	direct := false
	fileOwned := false
	{
		productionValues := c.productions(id)
		for productionIndex := range productionValues {
			production := productionValues[productionIndex]
			coordinates := c.coordinates(&production)
			indexed := coordinates.indexed
			fileOwned = fileOwned || indexed != "" && indexed == record.File
			if production.Declaration == (manifest.NamedResource{}) &&
				(production.Materializer(id) != (manifest.NamedResource{}) || production.Owner == (manifest.NamedResource{}) || manifest.Resolve(production.Authored, id.Namespace, "") == id) &&
				c.productionChanged(&production, &coordinates) {
				direct = true
			}
		}
	}
	return productionImpact{direct: direct, fileOwned: fileOwned}
}

type affectedLocation struct {
	base, prefix string
	known        bool
}

func (c *admissionClosure) affectedCoordinates(
	root string,
	input *store.SourceArtifact,
	paired bool,
) affectedLocation {
	base := cmp.Or(root, ".")
	prefix, known := input.IndexPath(c.context.Root, base)
	if !known {
		return affectedLocation{}
	}
	if !paired {
		base = prefix
	}
	if prefix == "." {
		prefix = ""
	}
	return affectedLocation{base: base, prefix: prefix, known: true}
}

func (c *admissionClosure) deriveContentRoots(
	id manifest.NamedResource, obj manifest.BaseManifest,
) map[manifest.NamedResource][]string {
	var roots map[manifest.NamedResource][]string
	var paths []string
	for root := range manifest.RenderRoots(obj) {
		if roots == nil {
			incoming := c.incoming(id).Obj != nil
			roots = make(map[manifest.NamedResource][]string)
			for source := range c.sources(id) {
				if _, input, _ := c.delta(source); incoming || input != nil && input.FS != nil {
					roots[source] = nil
				}
			}
			if len(roots) == 0 {
				return nil
			}
		}
		paths = append(paths, root)
	}
	for source := range roots {
		roots[source] = paths
	}
	return roots
}

func (c *admissionClosure) affectedSourceRoots(
	id, source manifest.NamedResource,
	paths *SourceReadPaths,
	record *manifest.DiscoveryRecord,
) affectedResult {
	if comparison, generated := c.generatedRead(source, paths); generated {
		return affectedResult{changed: comparison.Changed, settled: comparison.Known}
	}
	return c.affectedOrdinarySourceRoots(id, source, paths, record)
}

func (c *admissionClosure) affectedOrdinarySourceRoots(
	id, source manifest.NamedResource,
	paths *SourceReadPaths,
	record *manifest.DiscoveryRecord,
) affectedResult {
	evidence := c.boundSource(source)
	if evidence.Delta == nil || record.Pinned && !evidence.Paired {
		return affectedResult{settled: true}
	}
	settled := true
	for name, exact := range paths.all() {
		resolved, known := c.affectedRoot(source, name)
		if !known {
			settled = false
			continue
		}
		location := c.affectedCoordinates(resolved, evidence.Input, evidence.Paired)
		if !location.known {
			continue
		}
		var changed bool
		if exact {
			changed = evidence.Delta.Contains(location.base) && c.affectedClaim(id, location.prefix, location.prefix)
		} else {
			changed = c.affectedSubtree(id, &location, evidence)
		}
		if changed {
			return affectedResult{changed: true, settled: settled}
		}
	}
	return affectedResult{settled: settled}
}

func (c *admissionClosure) affectedSubtree(
	id manifest.NamedResource,
	location *affectedLocation,
	evidence *SourceFacts,
) bool {
	base := strings.TrimSuffix(location.base, "/")
	files := evidence.Files
	work := c.objects.WorkScope().Admission()
	if base != "." && len(files) > 2 {
		first := sort.Search(len(files), func(i int) bool {
			work.Add(&manifest.WorkCounts{FileEntries: 1})
			return files[i].Path >= base
		})
		files = files[first:]
	}
	for _, file := range files {
		work.Add(&manifest.WorkCounts{FileEntries: 1})
		if base != "." {
			if file.Path < base {
				continue
			}
			rest, matched := strings.CutPrefix(file.Path, base)
			if !matched {
				break
			}
			if rest != "" && !strings.HasPrefix(rest, "/") {
				continue
			}
		}
		missingCoordinates := evidence.Paired && evidence.Input != nil && file.Indexed == ""
		if !missingCoordinates && c.affectedClaim(id, location.prefix, file.Indexed) {
			return true
		}
	}
	return false
}

// Generated captures are comparable only at their accepted generation.
func (c *admissionClosure) generatedRead(
	source manifest.NamedResource, paths *SourceReadPaths,
) (change.Comparison, bool) {
	var compare func(*change.Set) change.Comparison
	if paths != nil && (paths.Handled || len(paths.Roots)+len(paths.Files) != 0) {
		compare = func(delta *change.Set) change.Comparison {
			return c.compareReadPaths(source, delta, func() SourceReadPaths { return *paths })
		}
	}
	return c.compareGeneratedRead(source, compare, false)
}

func (c *admissionClosure) compareReadPaths(
	source manifest.NamedResource, delta *change.Set, read func() SourceReadPaths,
) change.Comparison {
	if delta.Len() == 0 {
		return change.Comparison{Known: true}
	}
	paths := read()
	if !paths.Handled && len(paths.Roots)+len(paths.Files) == 0 {
		return delta.ComparePaths(nil)
	}
	resolved, known := c.resolveReadPaths(source, &paths)
	comparison := delta.ComparePaths(resolved.matches)
	comparison.Known = comparison.Changed || known && (!paths.Handled || paths.Complete)
	return comparison
}

func (c *admissionClosure) compareGeneratedRead(
	source manifest.NamedResource, compare func(*change.Set) change.Comparison, prepare bool,
) (change.Comparison, bool) {
	changes, side := c.proposal.Request.Changes, c.context.Side
	if !c.context.SideKnown || !changes.Paired() || source == manifest.BootstrapSourceID ||
		!source.KindInfo().SourceArtifact {
		return change.Comparison{}, false
	}
	evidence := c.boundSource(source)
	input := evidence.Input
	if change.CheckoutAlias(input) {
		return change.Comparison{}, false
	}
	if evidence.Paired {
		input = evidence.Snapshots[c.context.Side]
	}
	comparison, generated := changes.CompareSource(source, side, input, compare)
	if evidence.Declaration != evidence.Declarations[c.context.Side] {
		comparison = change.Comparison{}
	}
	if generated && !prepare {
		return comparison, true
	}
	for owner, owed := range c.generatedSourceOwners(source) {
		generated = true
		if !prepare {
			break
		}
		c.prepareMaterializer(owner, comparison, owed)
	}
	if !generated {
		return change.Comparison{}, false
	}
	return comparison, true
}

func (c *admissionClosure) resolveReadPaths(
	source manifest.NamedResource, paths *SourceReadPaths,
) (SourceReadPaths, bool) {
	resolved := *paths
	known, copied := true, false
	for i, root := range paths.Roots {
		name, rootKnown := c.affectedRoot(source, root)
		if !copied {
			if rootKnown && name == root {
				continue
			}
			resolved.Roots = slices.Clone(paths.Roots[:i])
			copied = true
		}
		if rootKnown {
			resolved.Roots = append(resolved.Roots, name)
		} else {
			known = false
		}
	}
	return resolved, known
}

func (c *admissionClosure) reverseChanged(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	ref *manifest.Reference,
) bool {
	if ref.NamedResource.KindInfo().SourceArtifact && c.proposal.Request.Changes.Paired() {
		_, comparison, generated := c.referenceRead(id, obj, ref, func() []string {
			record := c.contentRecord(id)
			return c.contentRoots(id, obj, &record)[ref.NamedResource]
		})
		if generated {
			// Pending generated reads cannot inherit dirtiness through their producer.
			return comparison.Changed
		}
	}
	comparison := c.outputChanged(id, ref, obj)
	return !comparison.Known || comparison.Changed
}

func (c *admissionClosure) initialSourceChanged(source manifest.NamedResource) bool {
	comparison, generated := c.compareGeneratedRead(source, nil, c.proposal.Request.construction)
	return !generated || comparison.Changed
}

func (c *admissionClosure) generatedSourceOwners(
	source manifest.NamedResource,
) iter.Seq2[manifest.NamedResource, bool] {
	return func(yield func(manifest.NamedResource, bool) bool) {
		changes, side := c.proposal.Request.Changes, c.context.Side
		peer := changes.PendingSourceOwner(source, side)
		if change.GeneratedMaterializer(peer, source) && !yield(peer, true) {
			return
		}
		indexed := changes.SourceMaterializers(source, side)
		for _, owner := range indexed {
			if owner != peer && !yield(owner, false) {
				return
			}
		}
		productions := c.productions(source)
		for i := range productions {
			owner := productions[i].Materializer(source)
			if owner != peer && change.GeneratedMaterializer(owner, source) &&
				!slices.Contains(indexed, owner) && !yield(owner, false) {
				return
			}
		}
	}
}

func (c *admissionClosure) localMaterializers(target manifest.NamedResource) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		productions := c.productions(target)
		for i := range productions {
			owner := productions[i].Materializer(target)
			if owner != (manifest.NamedResource{}) && owner != target && !yield(owner) {
				return
			}
		}
	}
}

func (c *admissionClosure) affectedRoot(source manifest.NamedResource, root string) (string, bool) {
	if strings.Contains(root, "/../") || strings.HasSuffix(root, "/..") {
		resolved, available, known := c.resolveRoot(source, root)
		if !known {
			return "", false
		}
		if available {
			root = resolved
		} else {
			root = "."
		}
	}
	return root, true
}

func (c *admissionClosure) affectedClaim(id manifest.NamedResource, prefix, indexed string) bool {
	claim := prefix
	if claim != "" {
		claim += "/"
	}
	if slices.Contains(c.facts.SelectionIndex().Claims[claim], id) {
		owners := c.facts.SelectionIndex().OwnersOfFile(indexed).Owners
		if !slices.Contains(owners, id) {
			return false
		}
	}
	return true
}

func (c *admissionClosure) contentRoots(
	id manifest.NamedResource,
	obj manifest.BaseManifest,
	record *manifest.DiscoveryRecord,
) map[manifest.NamedResource][]string {
	roots := record.ContentRoots
	if c.incoming(id).Obj != nil && !id.ReportHidden() {
		roots = nil
	}
	if roots == nil && obj != nil {
		roots = c.deriveContentRoots(id, obj)
	}

	return roots
}

func (c *admissionClosure) referenceRead(
	id manifest.NamedResource, object manifest.BaseManifest, ref *manifest.Reference, roots func() []string,
) (SourceReadPaths, change.Comparison, bool) {
	source := ref.NamedResource
	var paths SourceReadPaths
	comparison, generated := c.compareGeneratedRead(source, func(delta *change.Set) change.Comparison {
		return c.compareReadPaths(source, delta, func() SourceReadPaths {
			paths = c.referenceReadPaths(id, object, ref, true)
			if !paths.Handled {
				paths.Roots = roots()
			}
			return paths
		})
	}, false)
	if !generated {
		paths = c.referenceReadPaths(id, object, ref, false)
	}
	return paths, comparison, generated
}

func (c *admissionClosure) referenceReadPaths(
	id manifest.NamedResource, object manifest.BaseManifest, ref *manifest.Reference, generated bool,
) SourceReadPaths {
	explicit := ref.ChartPath != "" || len(ref.Files) != 0
	if c.evaluationContext == nil || !ref.BindsSource() || !generated && !explicit {
		return SourceReadPaths{}
	}
	evidence := c.boundSource(ref.NamedResource)
	if evidence.Delta == nil || evidence.Delta.Len() == 0 {
		return SourceReadPaths{}
	}
	if generated && object == nil && ref.ChartPath == "" && ref.ReadsSourceTree() {
		record := c.record(id)
		owner := c.declarationProductionOwner(id, record.Parent)
		object = c.completeHydrate(c.evaluationContext, id, owner, &record)
	}
	request := SourceReadRequest{
		Reader: id, Declaration: object, Reference: new(*ref), Input: evidence.Input,
	}
	paths := c.facts.ReadReference(c.evaluationContext, &request)
	if evidence.Paired && c.context.SideKnown {
		request.Input, request.Peer = evidence.Snapshots[1-c.context.Side], true
		peer := c.facts.ReadReference(c.evaluationContext, &request)
		paths.Files = append(slices.Clip(paths.Files), peer.Files...)
		paths.Roots = append(slices.Clip(paths.Roots), peer.Roots...)
		paths.Complete = paths.Complete && peer.Complete
		paths.Handled = paths.Handled || peer.Handled
	}
	paths.AddExplicit(ref)
	return paths
}
