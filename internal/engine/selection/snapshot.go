package selection

import (
	"cmp"
	"maps"
	"path/filepath"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type projectionFacts interface {
	CatalogObject(manifest.NamedResource) manifest.BaseManifest
	RootEvidence(manifest.NamedResource, *store.ReadSet) RootEvidence
	SourceExternal(manifest.NamedResource, *store.ReadSet) bool
}

// EntryIdentity MUST retain both the physical producer and its comparison key.
type EntryIdentity struct {
	Producer, Key, Source manifest.NamedResource
	Descendant            string
	Documents             map[manifest.NamedResource]struct{}
}

// DocumentFact MUST preserve the accepted child identity for producer conflicts.
type DocumentFact struct {
	Document         map[string]any
	Original         map[string]any
	Identity         manifest.NamedResource
	Child            manifest.NamedResource
	GeneratedOverlap bool
}

// EmissionFacts MUST retain actual emitter and reporting parent separately.
type EmissionFacts struct {
	Emitter          manifest.BaseManifest
	Parent           manifest.BaseManifest
	Documents        []DocumentFact
	ParentAttributed bool
	ParentRecorded   bool
}

// LookupFailure captures a failed exploratory render with current discovery support.
type LookupFailure struct {
	Package manifest.DiagnosticIdentity
	Path    string
	Cause   error
}

// Snapshot borrows completed storage. Its owners MUST remain immutable through projection.
type Snapshot struct {
	Store            *store.Store
	Index            *manifest.DiscoveryIndex
	Facts            projectionFacts
	EntryScopes      *EntryScopes
	Decision         *Decision
	RestrictedLookup bool
	Entry            EntryIdentity
	Emissions        []EmissionFacts
	Manifests        []manifest.DocumentBatch
	owners           batchOwners
	Failed           map[manifest.NamedResource]store.StatusInfo
	LookupFailures   []manifest.NamedResource
	LookupEvidence   []LookupFailure
	Blocked          map[manifest.NamedResource][]manifest.NamedResource
	Warnings         []manifest.Warning
	ClusterWarnings  []manifest.Warning
	ChangeNamespaces []string
	Err              error
	ErrorIdentity    error
	Complete         bool
	HasResult        bool
	Absent           bool
}

func (d *Decision) restricted() bool { return d != nil && !d.unrestricted }

// CollectEmissions applies committed membership without mutating the captured emission facts.
func (s *Snapshot) CollectEmissions(other *Snapshot) {
	s.collectEmissions(other, nil, other != nil)
	s.Manifests = collapseOverlaps(s.Manifests, s.owners)
}

func (s *Snapshot) collectEmissions(other *Snapshot, reads *store.ReadSet, project bool) batchIndex {
	if s.Emissions == nil {
		return batchIndex{}
	}
	s.owners = nil
	s.Manifests = make([]manifest.DocumentBatch, 0, len(s.Emissions))
	collection := emissionCollection{
		positions: make(map[manifest.NamedResource]int, len(s.Emissions)),
		scope:     s.entryScope(),
		other:     other,
		paired:    s.pairsOutput(other),
		project:   project,
	}
	changedOnly := project && other == nil && s.Decision != nil && s.Decision.changedOnly
	for i := range s.Emissions {
		emission := &s.Emissions[i]
		scoped := documentScoped(emission.Emitter, emission.Parent, &s.Entry)
		// An unchanged entry can be needed solely to publish the declarations of changed readers.
		if changedOnly && scoped && emission.Emitter.Named().ReportHidden() {
			roles := s.Decision.roles(emission.Emitter.Named())
			if roles&selected == 0 && !contentChanged(roles) {
				continue
			}
		}
		s.collectEmission(emission, reads, &collection, scoped)
	}
	return collection.batchIndex
}

type batchIndex struct {
	scope     map[manifest.NamedResource]bool
	positions map[manifest.NamedResource]int
}

type emissionCollection struct {
	batchIndex

	other   *Snapshot
	paired  bool
	project bool
}

func (s *Snapshot) emissionParent(emission *EmissionFacts, reads *store.ReadSet) manifest.BaseManifest {
	// A bound application owns output at the literal entry's comparison key.
	if s.Entry.Producer != (manifest.NamedResource{}) && s.Entry.Producer != s.Entry.Key &&
		emission.Emitter.Named() == s.Entry.Key {
		return nil
	}
	if !emission.ParentAttributed || emission.ParentRecorded || emission.Parent != nil {
		return emission.Parent
	}
	if !manifest.KindOf(emission.Emitter).Parent {
		return emission.Emitter
	}
	if s.Facts == nil || s.Index == nil {
		return nil
	}
	id := emission.Emitter.Named()
	if reads == nil && s.Store != nil {
		var capture store.ReadSet
		capture.Init(s.Store, id, nil)
		defer capture.ReleaseCapture()
		defer s.Store.Retire(&capture)
		reads = &capture
	}
	root := Root(s.captureRoot(id, reads))
	if root.Admitted && root.Independent {
		return emission.Emitter
	}
	return nil
}

func documentScoped(emitter, reporting manifest.BaseManifest, entry *EntryIdentity) bool {
	if manifest.KindOf(emitter).Parent && emitter.EmissionPolicy().DocumentScope ||
		manifest.KindOf(reporting).Parent && reporting.EmissionPolicy().DocumentScope {
		return true
	}
	return emitter != nil && entry != nil && entry.Descendant != "" && emitter.Named() == entry.Producer
}

func (s *Snapshot) documentProjection(
	id, parent manifest.NamedResource, collection *emissionCollection, scoped bool,
) documentProjection {
	var result documentProjection
	other := collection.other
	producer := s.producerOutput(id, other, scoped)
	if !producer.local {
		result |= documentLocallyExcluded
	}
	output := producer.output
	if other != nil && id != parent {
		reconciled := s.Decision.Reconcile(id)
		if collection.paired || !output && reconciled {
			if s.producerOutput(parent, other, false).output {
				result |= documentParentSelected
				output = output || reconciled
			}
		}
	}
	if !output {
		result |= documentPeerExcluded
	}
	if scoped {
		result |= documentScopedProjection
		if other != nil && !other.Absent {
			peer := producer.peer
			if peer == (manifest.NamedResource{}) || !other.Decision.Reconcile(peer) {
				result |= documentDeclarationUnpaired
			}
		}
	}
	return result
}

func (s *Snapshot) eligibleDocument(emission *EmissionFacts, doc *DocumentFact, scoped bool) bool {
	if !emission.ParentAttributed && !scoped || doc.GeneratedOverlap {
		return true
	}
	if doc.Child != (manifest.NamedResource{}) {
		owner := s.Store.EmissionOwner(doc.Child)
		emitter := emission.Emitter.Named()
		return owner == emitter || doc.Child == emitter && owner == (manifest.NamedResource{})
	}
	id := doc.Identity
	if id.Name == "" || id.Kind == "" || id.Group == manifest.KustomizeDomain ||
		manifest.DocAPIVersion(doc.Document) == "" {
		return true
	}
	return !emission.ParentAttributed && s.Store.EmissionOwner(id) == (manifest.NamedResource{})
}

func (s *Snapshot) collectEmission(
	emission *EmissionFacts,
	reads *store.ReadSet,
	collection *emissionCollection,
	scoped bool,
) {
	id := emission.Emitter.Named()
	subject := manifest.DiagnosticFor(id, emission.Emitter)
	var rootFacts projectionFacts
	if collection.project && scoped && subject.Resource == (manifest.NamedResource{}) {
		rootFacts = s.Facts
	}
	parentObject := s.emissionParent(emission, reads)
	if parentObject == nil {
		return
	}
	parent := parentObject.Named()
	var producer *manifest.DiagnosticIdentity
	if id != parent {
		producer = new(subject)
	}
	projection := s.documentProjection(id, parent, collection, scoped)
	var ownerProjection documentProjection
	if collection.project {
		ownerProjection = projection
	}
	entryScope := s.EntryScopes.Scope(id)
	retainInventory := scoped && !s.RestrictedLookup
	owners := s.owners[parent]
	for i := range emission.Documents {
		document := &emission.Documents[i]
		if !entryScope.Allows(cmp.Or(document.Child, document.Identity)) ||
			!s.eligibleDocument(emission, document, scoped) ||
			!s.entryIncludesDocument(collection.scope, id, document) {
			continue
		}
		peerOnly := !retainInventory && projection&documentPeerExcluded != 0 && !s.Decision.Reconcile(document.Identity)
		if peerOnly && (!collection.paired || !s.Decision.Reconcile(id)) {
			continue
		}
		position, found := collection.positions[parent]
		if !found {
			position = len(s.Manifests)
			collection.positions[parent] = position
			s.Manifests = append(s.Manifests, manifest.DocumentBatch{Parent: parentObject})
		}
		owner := documentOwner{
			producer: producer, original: document.Original, peerOnly: peerOnly, projection: ownerProjection,
		}
		owners.recordEmission(len(s.Manifests[position].Documents), &owner, document, rootFacts)
		s.Manifests[position].Documents = append(s.Manifests[position].Documents, document.Document)
		s.Manifests[position].Identities = append(s.Manifests[position].Identities, document.Identity)
	}
	s.owners.set(parent, owners)
}

func (s *Snapshot) pairsOutput(other *Snapshot) bool {
	return s.presentAndComplete() && other.presentAndComplete() &&
		(s.Decision.restricted() || other.Decision.restricted())
}

func (s *Snapshot) presentAndComplete() bool {
	return s != nil && s.Complete && !s.Absent
}

func (s *Snapshot) entryScope() map[manifest.NamedResource]bool {
	if s.Entry.Descendant == "" {
		return nil
	}
	scope := map[manifest.NamedResource]bool{s.Entry.Producer: true}
	frontier := s.entryDocumentChildren(scope)
	for id, record := range s.Index.Files() { //nolint:gocritic // The index yields immutable record snapshots.
		inEntry := slices.ContainsFunc(record.Productions, func(p manifest.Production) bool {
			entrySource := p.Source == s.Entry.Source || p.Source == manifest.BootstrapSourceID
			return entrySource && p.File != "" && containsPath(s.Entry.Descendant, filepath.FromSlash(p.File))
		})
		if inEntry && !scope[id] {
			scope[id] = true
			frontier = append(frontier, id)
		}
	}
	if len(frontier) == 0 {
		return scope
	}
	children := s.childrenByParent()
	for i := 0; i < len(frontier); i++ {
		for _, id := range children[frontier[i]] {
			if id != s.Entry.Producer && !scope[id] {
				scope[id] = true
				frontier = append(frontier, id)
			}
		}
	}
	return scope
}

func (s *Snapshot) entryIncludesDocument(
	scope map[manifest.NamedResource]bool,
	emitter manifest.NamedResource,
	doc *DocumentFact,
) bool {
	if scope == nil {
		return true
	}
	if emitter == s.Entry.Producer {
		_, inEntry := s.Entry.Documents[doc.Identity]
		return inEntry
	}
	return scope[emitter] || scope[doc.Identity]
}

func (s *Snapshot) entryDocumentChildren(scope map[manifest.NamedResource]bool) []manifest.NamedResource {
	i := slices.IndexFunc(s.Emissions, func(e EmissionFacts) bool { return e.Emitter.Named() == s.Entry.Producer })
	if i < 0 {
		return nil
	}
	var children []manifest.NamedResource
	emission := &s.Emissions[i]
	scoped := documentScoped(emission.Emitter, emission.Parent, &s.Entry)
	for j := range emission.Documents {
		doc := &emission.Documents[j]
		child := doc.Child
		_, inEntry := s.Entry.Documents[doc.Identity]
		if !inEntry || child == (manifest.NamedResource{}) || scope[child] {
			continue
		}
		if s.eligibleDocument(emission, doc, scoped) && s.Store.EmissionOwner(child) == s.Entry.Producer {
			scope[child] = true
			children = append(children, child)
		}
	}
	return children
}

type producerSelection struct {
	peer          manifest.NamedResource
	local, output bool
}

// Both sides MUST project completed output when either side selects the same producer.
func (s *Snapshot) producerOutput(id manifest.NamedResource, other *Snapshot, scoped bool) producerSelection {
	local := s.Decision.Output(id)
	result := producerSelection{local: local, output: local}
	if other == nil || other.Absent {
		return result
	}
	needsPeerOutput := !local && s.Decision.Reconcile(id)
	if scoped || needsPeerOutput {
		result.peer = store.Bindings(s.Index).Peer(id, store.Bindings(other.Index))
	}
	if needsPeerOutput && result.peer != (manifest.NamedResource{}) {
		result.output = other.Decision.Output(result.peer)
	}
	return result
}

func prepareProjectionSides(runs []Snapshot, request Request) []selectionSide {
	sides := make([]selectionSide, len(runs))
	for i := range runs {
		run := &runs[i]
		sides[i].run, sides[i].request = *run, request
		if run.Facts != nil && run.Store != nil {
			sides[i].reads.Init(run.Store, manifest.BootstrapSourceID, nil)
		}
		sides[i].prepareNamespaces(request.Roots[0].Namespace, run)
		var other *Snapshot
		if len(runs) == comparisonSides {
			other = &runs[1-i]
		}
		sides[i].batches = sides[i].run.collectEmissions(other, sides[i].rootCapture(), true)
	}
	return sides
}

func (s *Snapshot) childrenByParent() map[manifest.NamedResource][]manifest.NamedResource {
	children := map[manifest.NamedResource][]manifest.NamedResource{}
	for _, obj := range s.Store.Objects() {
		id := obj.Named()
		for parent := range s.Store.RenderedParents(id, s.Index) {
			children[parent] = append(children[parent], id)
		}
	}
	if s.Index != nil {
		for child := range s.Index.Records {
			record := s.Index.Records[child]
			if record.Parent != (manifest.NamedResource{}) {
				children[record.Parent] = append(children[record.Parent], child)
			}
		}
	}
	for parent, ids := range children {
		slices.SortFunc(ids, manifest.NamedResource.Compare)
		children[parent] = slices.Compact(ids)
	}
	return children
}

func (s *selectionSide) catalogObject(id manifest.NamedResource) manifest.BaseManifest {
	var object manifest.BaseManifest
	if s.run.Facts != nil {
		object = s.reads.GetDeclaration(id)
	} else {
		object = s.run.Store.GetDeclaration(id)
	}
	if object != nil {
		return manifest.CatalogObject(object, id)
	}
	if s.run.Facts != nil {
		return s.run.Facts.CatalogObject(id)
	}
	record, _ := s.run.Index.Lookup(id)
	return record.Declaration
}

func (s *selectionSide) rootCapture() *store.ReadSet {
	if s.run.Facts != nil && s.run.Store != nil {
		return &s.reads
	}
	return nil
}

func (s *Snapshot) captureRoot(id manifest.NamedResource, reads *store.ReadSet) RootEvidence {
	if s.Facts == nil {
		return RootEvidence{}
	}
	facts := s.Facts.RootEvidence(id, reads)
	if reads == nil || s.Index == nil {
		return facts
	}
	return CaptureRoot(facts, reads, s.Index)
}

func (s *selectionSide) diagnostic(id manifest.NamedResource) manifest.DiagnosticIdentity {
	obj := s.run.Store.GetObject(id)
	if obj == nil {
		record, _ := s.run.Index.Lookup(id)
		obj = s.unchangedDeclaration(id, &record)
	}
	return manifest.DiagnosticFor(id, obj)
}

// ProjectIndex prunes excluded reader edges without mutating the borrowed index.
func ProjectIndex(index *manifest.DiscoveryIndex, decision *Decision) *manifest.DiscoveryIndex {
	if index == nil || decision == nil || decision.unrestricted {
		return index
	}
	var projected *manifest.DiscoveryIndex
	for file, readers := range index.Readers {
		kept := 0
		for i := range readers {
			if decision.Reconcile(readers[i].Reader) {
				kept++
			}
		}
		if kept == len(readers) {
			continue
		}
		if projected == nil {
			copyIndex := *index
			copyIndex.Readers = maps.Clone(index.Readers)
			projected = &copyIndex
		}
		if kept == 0 {
			delete(projected.Readers, file)
			continue
		}
		selected := make([]manifest.FileReader, 0, kept)
		for i := range readers {
			if decision.Reconcile(readers[i].Reader) {
				selected = append(selected, readers[i])
			}
		}
		projected.Readers[file] = selected
	}
	if projected == nil {
		return index
	}
	return projected
}
