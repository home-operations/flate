package change

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"iter"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// WithReaders derives affected inputs from raw facts and current discovery observations.
// The receiver and both discovery indexes remain immutable.
func (s *Set) WithReaders(
	ctx context.Context,
	indexes [2]*manifest.DiscoveryIndex,
	inputs [2]map[manifest.NamedResource]inputprojection.Projection,
	scope manifest.WorkScope,
) (*Set, error) {
	if s == nil {
		return nil, nil //nolint:nilnil // A nil result denotes successful absence.
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context: %w", err)
	}
	bindings := *s
	bindings.declarations = maps.Clone(s.declarations)
	origins := s.origins
	if bootstrap, ok := s.sources[manifest.BootstrapSourceID]; ok {
		origins = bootstrap.artifacts
	}
	if len(s.sources) == 0 {
		out := s.withReaders(
			indexes,
			&bindings,
			&readerComparison{artifacts: origins, source: manifest.BootstrapSourceID, inputs: inputs},
			scope.Source(manifest.BootstrapSourceID).Record(manifest.WorkPreparation, "readers"),
		)
		out.declarations, out.removals = bindings.declarations, bindings.removals
		return out, nil
	}
	out := *s
	out.paired = indexes[0] != nil && indexes[1] != nil
	out.sources = maps.Clone(s.sources)
	out.inputs = nil
	for ref := range s.sources {
		evidence := s.sources[ref]
		if evidence.changes == nil {
			continue
		}
		qualified := evidence.changes.withReaders(
			indexes,
			&bindings,
			&readerComparison{artifacts: evidence.artifacts, source: ref, inputs: inputs},
			scope.Source(ref).Record(manifest.WorkPreparation, "readers"),
		)
		evidence.changes = qualified
		out.sources[ref] = evidence
		if ref == manifest.BootstrapSourceID {
			out.inputs = evidence.changes.inputs
		}
	}
	out.declarations, out.removals = bindings.declarations, bindings.removals
	out.groupSources()
	return &out, nil
}

type readerComparison struct {
	inputs    [2]map[manifest.NamedResource]inputprojection.Projection
	source    manifest.NamedResource
	artifacts [2]*store.SourceArtifact
}

type readerScope struct {
	changes        *Set
	bindings       *Set
	evidence       *readerComparison
	indexes        [2]*manifest.DiscoveryIndex
	roots, origins [2]string
	usable         [2]bool
	qualified      [2]map[manifest.NamedResource]bool
	work           *manifest.WorkRecord
	out            *Set
	removalsCopied bool
}

func (s *Set) withReaders(
	indexes [2]*manifest.DiscoveryIndex,
	bindings *Set,
	evidence *readerComparison,
	work *manifest.WorkRecord,
) *Set {
	r := readerScope{changes: s, bindings: bindings, evidence: evidence, indexes: indexes, work: work}
	r.initialize()
	r.resetDeclaredKnown()
	out := *s
	r.out = &out
	if r.completeSources() {
		r.compareDeclarations()
	}
	r.out.inputs = nil
	r.collectVisibility()
	r.routeReaders()
	return r.out
}

func (r *readerScope) initialize() {
	for side, input := range r.bindings.origins {
		if input != nil {
			r.roots[side] = input.LocalPath
		}
	}
	for side, input := range r.evidence.artifacts {
		if input == nil {
			continue
		}
		r.origins[side] = input.OriginPath(input.LocalPath)
		r.usable[side] = input.FS != nil && input.Reads.Valid()
	}
}

func (r *readerScope) qualifiedSource(side int, actual manifest.NamedResource) bool {
	if actual == (manifest.NamedResource{}) {
		actual = manifest.BootstrapSourceID
	}
	if actual == r.evidence.source {
		return true
	}
	if known, present := r.qualified[side][actual]; present {
		return known
	}
	_, admitted, _ := r.bindings.ForSource(actual)
	left, right := r.evidence.artifacts[side], admitted[side]
	workingTrees := right.WorkingTree() && left.WorkingTree()
	known := r.usable[side] && workingTrees && right.Available() &&
		r.origins[side] == right.OriginPath(right.LocalPath)
	if r.qualified[side] == nil {
		r.qualified[side] = map[manifest.NamedResource]bool{}
	}
	r.qualified[side][actual] = known
	return known
}

func (r *readerScope) qualifiedRecord(side int, record *manifest.DiscoveryRecord) bool {
	if len(record.Productions) == 0 {
		return r.qualifiedSource(side, manifest.BootstrapSourceID)
	}
	for i := range record.Productions {
		if r.qualifiedSource(side, record.Productions[i].Source) {
			return true
		}
	}
	return false
}

func (r *readerScope) resetDeclaredKnown() {
	for key, comparison := range r.bindings.declarations { //nolint:gocritic // Map iteration preserves a value snapshot without an extra lookup.
		if key.source == r.evidence.source {
			comparison.declaredKnown = false
			r.bindings.declarations[key] = comparison
		}
	}
}

func (r *readerScope) completeSources() bool {
	complete := [2]bool{}
	for side, index := range r.indexes {
		if index == nil || !r.usable[side] {
			continue
		}
		for actual, known := range index.CompleteSources {
			complete[side] = complete[side] || known && r.qualifiedSource(side, actual)
		}
	}
	return complete[0] && complete[1]
}

func (r *readerScope) fileAt(side int, file string) string {
	relative, _ := r.evidence.artifacts[side].SourcePath(r.roots[side], file)
	return relative
}

func (r *readerScope) compareDeclarations() {
	if r.bindings.declarations == nil {
		r.bindings.declarations = map[comparisonKey]declarationComparison{}
	}
	for side, index := range r.indexes {
		for id, record := range index.Files() { //nolint:gocritic // The iterator supplies independent value snapshots.
			r.work.Add(&manifest.WorkCounts{FileEntries: 1})
			r.compareDeclared(side, id, &record)
		}
		production := [1]manifest.Production{{Source: r.evidence.source}}
		for file, observation := range index.Declarations[r.evidence.source] {
			if !r.changes.Contains(file) {
				continue
			}
			for id := range observation.Objects {
				if _, indexed := index.Lookup(id); indexed {
					continue
				}
				record := manifest.DiscoveryRecord{
					Authored:    id,
					File:        r.coordinate(side, file),
					Productions: production[:],
				}
				r.compareDeclared(side, id, &record)
			}
		}
	}
}

func (r *readerScope) compareDeclared(side int, id manifest.NamedResource, record *manifest.DiscoveryRecord) {
	if !r.qualifiedRecord(side, record) {
		return
	}
	peerID := store.Bindings(r.indexes[side]).Peer(id, store.Bindings(r.indexes[1-side]))
	peer, indexed := r.indexes[1-side].Lookup(peerID)
	present := indexed && r.qualifiedRecord(1-side, &peer)
	key := comparisonKey{source: r.evidence.source, owner: id, input: id}
	comparison := r.bindings.declarations[key]
	comparison.inputContent[side], comparison.inputKnown[side] = r.evidence.inputs[side][id]
	comparison.inputContent[1-side], comparison.inputKnown[1-side] = r.evidence.inputs[1-side][peerID]
	r.bindings.declarations[key] = comparison
	file, peerFile := r.fileAt(side, record.File), r.fileAt(1-side, peer.File)
	if !r.changes.Contains(file) && (!present || !r.changes.Contains(peerFile)) {
		return
	}
	authored := record.Authored
	if authored == (manifest.NamedResource{}) {
		authored = id
	}
	fingerprint := r.declaredContent(side, id, authored, file)
	if fingerprint == "" {
		return
	}
	comparison.declared = [2]string{}
	comparison.implicitNamespace = [2]bool{}
	comparison.declared[side] = fingerprint
	comparison.implicitNamespace[side] = record.Authored != (manifest.NamedResource{}) &&
		record.Authored.Namespace == ""
	if present {
		peerAuthored := peer.Authored
		if peerAuthored == (manifest.NamedResource{}) {
			peerAuthored = peerID
		}
		comparison.declared[1-side] = r.observation(1-side, peerFile).Objects[peerAuthored]
		if comparison.declared[1-side] == "" {
			return
		}
		comparison.implicitNamespace[1-side] = peer.Authored != (manifest.NamedResource{}) &&
			peer.Authored.Namespace == ""
	} else if !indexed && peerID != (manifest.NamedResource{}) {
		var known bool
		comparison.declared[1-side], known = r.observeDeclaration(1-side, authored)
		if !known {
			return
		}
		comparison.implicitNamespace[1-side] = authored.Namespace == ""
	}

	comparison.declaredKnown = true
	r.bindings.declarations[key] = comparison
	r.recordDeclarationPresence(id, &comparison)
}

func (r *readerScope) recordDeclarationPresence(id manifest.NamedResource, comparison *declarationComparison) {
	source := r.evidence.source
	record := r.bindings.removals[source].records[id]
	authored := [2]bool{comparison.declared[0] == "", comparison.declared[1] == ""}
	if record.authored == authored {
		return
	}
	if !r.removalsCopied {
		r.bindings.removals = maps.Clone(r.bindings.removals)
		if r.bindings.removals == nil {
			r.bindings.removals = make(map[manifest.NamedResource]declarationRemovals)
		}
		removals := r.bindings.removals[source]
		removals.records = maps.Clone(removals.records)
		if removals.records == nil {
			removals.records = make(map[manifest.NamedResource]declarationRemoval)
		}
		r.bindings.removals[source] = removals
		r.removalsCopied = true
	}
	records := r.bindings.removals[source].records
	record.authored = authored
	if record == (declarationRemoval{}) {
		delete(records, id)
	} else {
		records[id] = record
	}
}

func (r *readerScope) declaredContent(side int, id, authored manifest.NamedResource, file string) string {
	fingerprint := r.observation(side, file).Objects[authored]
	_, currentIndexed := r.indexes[side].Lookup(id)
	peerPresent, peerKnown := r.changes.present(1-side, file)
	if !currentIndexed && peerKnown && !peerPresent {
		var known bool
		fingerprint, known = r.observeDeclaration(side, authored)
		if !known {
			return ""
		}
	}
	return fingerprint
}

func (r *readerScope) observeDeclaration(side int, authored manifest.NamedResource) (string, bool) {
	observed := false
	content := ""
	for file := range r.changes.paths {
		present, known := r.changes.present(side, file)
		peer, peerKnown := r.changes.present(1-side, file)
		if !known || !peerKnown {
			return "", false
		}
		if !present || peer {
			continue
		}
		declarations := r.observation(side, file)
		if !declarations.Complete {
			return "", false
		}
		fingerprint, found := declarations.Objects[authored]
		if !found {
			continue
		}
		if fingerprint == "" || observed && content != fingerprint {
			return "", false
		}
		content, observed = fingerprint, true
	}
	return content, true
}

func (r *readerScope) observation(side int, file string) manifest.FileDeclarations {
	observation := r.indexes[side].Declarations[r.evidence.source][file]
	if !observation.Complete {
		return manifest.FileDeclarations{}
	}
	return observation
}

func (r *readerScope) coordinate(side int, name string) string {
	relative, _ := r.evidence.artifacts[side].IndexPath(r.roots[side], name)
	return relative
}

func (r *readerScope) collectVisibility() {
	type domain struct{ root, ignore string }
	domains := map[domain][2]bool{}
	visible := [2]map[manifest.NamedResource]string{{}, {}}
	for side, index := range r.indexes {
		if index == nil {
			continue
		}
		for _, observation := range index.Visibility {
			if !r.qualifiedSource(side, observation.Source) {
				continue
			}
			key := domain{observation.Root, observation.Ignore}
			observed := domains[key]
			observed[side] = observation.Complete
			domains[key] = observed
			if !observation.Complete {
				continue
			}
			mergeVisible(visible[side], &observation)
		}
	}
	observed := [2]bool{len(domains) != 0, len(domains) != 0}
	for _, complete := range domains {
		for side := range observed {
			observed[side] = observed[side] && complete[side]
		}
	}
	for side, identities := range visible {
		r.publishVisible(side, identities, visible[1-side], observed[1-side])
	}
}

func mergeVisible(visible map[manifest.NamedResource]string, observation *manifest.InputVisibility) {
	for id, files := range observation.Inputs {
		for _, file := range files {
			if previous, ok := visible[id]; !ok || file < previous {
				visible[id] = file
			}
		}
	}
}

func (r *readerScope) publishVisible(side int, identities, opposite map[manifest.NamedResource]string, observed bool) {
	for id, file := range identities {
		if _, present := opposite[id]; present || !observed {
			continue
		}
		input := InputChange{File: file, Unbound: true}
		for reader := range r.indexes[side].ReadersOfFile(r.coordinate(side, file)) {
			if r.qualifiedSource(side, reader.Source) {
				input.Unbound = false
				break
			}
		}
		if r.out.inputs == nil {
			r.out.inputs = map[manifest.NamedResource]InputChange{}
		}
		r.out.inputs[id] = input
	}
}

func (r *readerScope) routeReaders() {
	for side, index := range r.indexes {
		if index == nil {
			continue
		}
		files := make(map[string]string, len(r.changes.paths))
		for name := range r.changes.paths {
			files[r.coordinate(side, name)] = name
		}
		for id, record := range index.Files() { //nolint:gocritic // The iterator supplies independent value snapshots.
			r.work.Add(&manifest.WorkCounts{FileEntries: 1})
			r.routeRecord(side, id, &record, files)
		}
		r.routeFiles(side, index)
	}
}

func (r *readerScope) routeFiles(side int, index *manifest.DiscoveryIndex) {
	for name := range r.changes.paths {
		present, known := r.changes.present(side, name)
		peer, peerKnown := r.changes.present(1-side, name)
		if known && (!present || peerKnown && peer) {
			continue
		}
		r.work.Add(&manifest.WorkCounts{FileEntries: 1})
		for reader := range index.ReadersOfFile(r.coordinate(side, name)) {
			r.work.Add(&manifest.WorkCounts{ReaderEdges: 1})
			r.routeInputReader(side, name, &reader)
		}
	}
}

func (r *readerScope) routeInputReader(side int, name string, reader *manifest.FileReader) {
	if reader.Materialize || !r.qualifiedSource(side, reader.Source) {
		return
	}
	if reader.Declaration != (manifest.NamedResource{}) {
		if comparison := r.bindings.declaredChanged(
			r.evidence.source,
			reader.Declaration,
		); comparison.Known && !comparison.Changed {
			return
		}
	}
	if r.out.inputs == nil {
		r.out.inputs = make(map[manifest.NamedResource]InputChange)
	}
	id, _ := store.Bindings(r.indexes[side]).Slot(reader.Reader)
	input := r.out.inputs[id]
	if input.File == "" || len(input.Declarations) == 0 && name < input.File {
		input.File = name
	}
	input.Unbound = false
	r.out.inputs[id] = input
}

type readerRoute struct {
	scope  *readerScope
	side   int
	id     manifest.NamedResource
	record *manifest.DiscoveryRecord
	files  map[string]string
	input  InputChange
}

func (r *readerScope) routeRecord(
	side int,
	id manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	files map[string]string,
) {
	if !r.qualifiedRecord(side, record) {
		return
	}
	route := readerRoute{scope: r, side: side, id: id, record: record, files: files}
	route.collect()
	if route.input.File == "" {
		return
	}
	if r.out.inputs == nil {
		r.out.inputs = map[manifest.NamedResource]InputChange{}
	}
	key, _ := store.Bindings(r.indexes[side]).Slot(id)
	input := r.out.inputs[key]
	input.File, input.Unbound = route.input.File, false
	input.Declarations = append(slices.Clone(input.Declarations), route.input.Declarations...)
	slices.Sort(input.Declarations)
	input.Declarations = slices.Compact(input.Declarations)
	input.Productions = append(slices.Clone(input.Productions), route.input.Productions...)
	slices.SortFunc(input.Productions, func(a, b manifest.Production) int {
		return cmp.Or(
			a.Owner.Compare(b.Owner),
			a.Authored.Compare(b.Authored),
			a.Source.Compare(b.Source),
			strings.Compare(a.File, b.File),
		)
	})
	input.Productions = slices.Compact(input.Productions)
	r.out.inputs[key] = input
}

func (r *readerRoute) collect() {
	pending := []manifest.NamedResource{r.id}
	seen := map[manifest.NamedResource]bool{}
	for len(pending) != 0 {
		owner := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if seen[owner] {
			continue
		}
		seen[owner] = true
		record, found := r.scope.indexes[r.side].Lookup(owner)
		if !found || !r.scope.qualifiedRecord(r.side, &record) {
			continue
		}
		pending = r.visit(owner, &record, pending)
	}
}

func (r *readerRoute) visit(
	owner manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	pending []manifest.NamedResource,
) []manifest.NamedResource {
	if owner != r.id && owner.KindInfo().Render && !owner.ReportHidden() {
		r.input.Productions = append(
			r.input.Productions,
			manifest.Production{
				Owner:       owner,
				Declaration: owner,
				Authored:    r.record.Authored,
				Source:      r.scope.evidence.source,
				File:        r.record.File,
			},
		)
	}
	comparison, known := r.scope.ownerComparison(owner)
	if known && !comparison.changed {
		return pending
	}
	if !r.recordFile(owner, record, &comparison, known) {
		return pending
	}
	for _, file := range record.Inputs {
		if changed, found := r.files[file]; found && (!known || comparison.changed) &&
			(r.input.File == "" || changed < r.input.File) {
			r.input.File = changed
		}
	}
	pending = append(pending, record.Parent, record.BuilderOwner)
	for i := range record.Productions {
		production := &record.Productions[i]
		pending = append(pending, production.Owner, production.Declaration)
	}
	return pending
}

func (r *readerRoute) recordFile(
	owner manifest.NamedResource,
	record *manifest.DiscoveryRecord,
	comparison *declarationComparison,
	known bool,
) bool {
	if record.File == "" {
		return true
	}
	file := record.File
	if artifact := r.scope.evidence.artifacts[r.side]; artifact != nil && r.scope.roots[r.side] != "" {
		file = r.scope.fileAt(r.side, file)
		if !filepath.IsLocal(file) {
			return false
		}
	}
	r.input.Declarations = append(r.input.Declarations, file)
	changed, found := r.files[record.File]
	if !found {
		return true
	}
	declared := r.scope.bindings.declaredChanged(r.scope.evidence.source, owner)
	if known && comparison.changed || !known && (!declared.Known || declared.Changed) {
		if r.input.File == "" || changed < r.input.File {
			r.input.File = changed
		}
	}
	return true
}

func (r *readerScope) ownerComparison(owner manifest.NamedResource) (declarationComparison, bool) {
	comparison, known := r.bindings.declarations[comparisonKey{source: r.evidence.source, owner: owner, input: owner}]
	known = known && comparison.objects[0] != nil && comparison.objects[1] != nil
	if known {
		return comparison, true
	}
	for alias := range r.bindings.Sources() {
		if alias == r.evidence.source || !r.qualifiedSource(0, alias) || !r.qualifiedSource(1, alias) {
			continue
		}
		paired, present := r.bindings.declarations[comparisonKey{source: alias, owner: owner, input: owner}]
		if present && paired.objects[0] != nil && paired.objects[1] != nil {
			return paired, true
		}
	}
	return comparison, false
}

type hashBuffer struct {
	hash  hash.Hash
	bytes [32 * 1024]byte
	sum   [sha256.Size]byte
}

var hashBuffers = sync.Pool{New: func() any {
	return &hashBuffer{hash: sha256.New()}
}}

func hashFile(ctx context.Context, input fs.FS, name string) ([sha256.Size]byte, error) {
	if err := ctx.Err(); err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("context: %w", err)
	}
	f, err := input.Open(name)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("open %s: %w", name, err)
	}
	defer func() { _ = f.Close() }()
	buf := hashBuffers.Get().(*hashBuffer) //nolint:errcheck // The pool stores only hashBuffer pointers.
	defer hashBuffers.Put(buf)
	h := buf.hash
	h.Reset()
	for {
		if err := ctx.Err(); err != nil {
			return [sha256.Size]byte{}, fmt.Errorf("context: %w", err)
		}
		n, err := f.Read(buf.bytes[:])
		if localErr := ctx.Err(); localErr != nil {
			return [sha256.Size]byte{}, fmt.Errorf("context: %w", localErr)
		}
		if n > 0 {
			_, _ = h.Write(buf.bytes[:n])
		}
		if err == io.EOF { //nolint:errorlint // io.Reader requires an unwrapped EOF; preserve other read errors.
			break
		}
		if err != nil {
			return [sha256.Size]byte{}, fmt.Errorf("read %s: %w", name, err)
		}
	}
	h.Sum(buf.sum[:0])
	return buf.sum, nil
}

// Inputs yields qualified one-sided inputs matching a name, or all inputs for an empty name.
func (s *Set) Inputs(input manifest.NamedResource) iter.Seq2[manifest.NamedResource, InputChange] {
	return func(yield func(manifest.NamedResource, InputChange) bool) { s.yieldInputs(input, yield) }
}

func (s *Set) yieldInputs(input manifest.NamedResource, yield func(manifest.NamedResource, InputChange) bool) {
	if s == nil {
		return
	}
	if input.Name != "" && input.Namespace != "" {
		if changed, known := s.inputs[input]; known && !yield(input, changed) {
			return
		}
		unqualified := input
		unqualified.Namespace = ""
		if changed, known := s.inputs[unqualified]; known {
			yield(unqualified, changed)
		}
		return
	}
	for id, file := range s.inputs {
		if input.Name != "" && (id.Group != input.Group || id.Kind != input.Kind || id.Name != input.Name) {
			continue
		}
		if !yield(id, file) {
			return
		}
	}
}

// Sources yields the source identities carrying immutable comparison evidence.
func (s *Set) Sources() iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if s == nil {
			return
		}
		if _, ok := s.sources[manifest.BootstrapSourceID]; !ok && !yield(manifest.BootstrapSourceID) {
			return
		}
		for id := range s.sources {
			if !yield(id) {
				return
			}
		}
	}
}

// ForSource returns source-relative changes, exact admitted artifacts and their source declarations.
func (s *Set) ForSource(source manifest.NamedResource) (*Set, [2]*store.SourceArtifact, [2]manifest.BaseManifest) {
	if s == nil {
		return nil, [2]*store.SourceArtifact{}, [2]manifest.BaseManifest{}
	}
	if evidence, ok := s.sources[source]; ok {
		return evidence.changes, evidence.artifacts, evidence.declarations
	}
	if source == manifest.BootstrapSourceID {
		return s, s.origins, [2]manifest.BaseManifest{}
	}
	return nil, [2]*store.SourceArtifact{}, [2]manifest.BaseManifest{}
}

// Paired reports whether both sides participate in source qualification.
func (s *Set) Paired() bool { return s != nil && s.paired }

// PendingSourceOwner returns the prior producer that still owes absence evidence on this side.
func (s *Set) PendingSourceOwner(source manifest.NamedResource, side manifest.TreeSide) manifest.NamedResource {
	if s == nil || side > manifest.TreeHead {
		return manifest.NamedResource{}
	}
	return s.sources[source].pendingOwner[side]
}

// SourceMaterializers borrows indexed and accepted candidates for this side.
func (s *Set) SourceMaterializers(source manifest.NamedResource, side manifest.TreeSide) []manifest.NamedResource {
	if s == nil || side > manifest.TreeHead {
		return nil
	}
	return s.sources[source].materializers[side]
}

// GeneratedSource reports whether either side establishes generated source authority.
func (s *Set) GeneratedSource(source manifest.NamedResource, side manifest.TreeSide) bool {
	if !s.Paired() || side > manifest.TreeHead {
		return false
	}
	evidence := s.sources[source]
	input := evidence.artifacts[side]
	return evidence.generated && !CheckoutAlias(input)
}

// CheckoutAlias identifies an alias that reads directly from the checkout.
func CheckoutAlias(input *store.SourceArtifact) bool {
	return input.CheckoutView() && input.Provider == store.ProviderAlias
}

// CompareSource evaluates a generated read against its current paired source generation.
func (s *Set) CompareSource(
	source manifest.NamedResource, side manifest.TreeSide, current *store.SourceArtifact,
	compare func(*Set) Comparison,
) (Comparison, bool) {
	if !s.GeneratedSource(source, side) || CheckoutAlias(current) {
		return Comparison{}, false
	}
	evidence := s.sources[source]
	if current != evidence.artifacts[side] ||
		current != nil && !current.Reads.Valid() {
		return Comparison{}, true
	}
	if evidence.absent[0] || evidence.absent[1] {
		return Comparison{Changed: true, Known: true}, true
	}
	if evidence.changes == nil {
		return Comparison{}, true
	}
	if compare != nil {
		return compare(evidence.changes), true
	}
	a, b := evidence.artifacts[0], evidence.artifacts[1]
	if a.Content != "" && b.Content != "" {
		return Comparison{Changed: a.Content != b.Content, Known: true}, true
	}
	return evidence.changes.ComparePaths(nil), true
}

// ComparePaths applies a read footprint to the paired file delta.
func (s *Set) ComparePaths(match func(string) bool) Comparison {
	if s == nil {
		return Comparison{}
	}
	if match == nil {
		return Comparison{Changed: len(s.paths) != 0, Known: true}
	}
	for file := range s.paths {
		if match(file) {
			return Comparison{Changed: true, Known: true}
		}
	}
	return Comparison{Known: true}
}

type comparisonKey struct {
	source, owner, input manifest.NamedResource
	use                  string
	position             int
}

type declarationComparison struct {
	inputContent      [2]inputprojection.Projection
	inputKnown        [2]bool
	objects           [2]manifest.BaseManifest
	references        [2]manifest.Reference
	changed           bool
	declared          [2]string
	declaredKnown     bool
	implicitNamespace [2]bool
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
