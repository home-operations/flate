package loader

import (
	"cmp"
	"hash/maphash"
	"maps"
	"slices"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *Loader) entryScope() (string, bool) {
	reach := cmp.Or(l.EntryReachPath, l.entryPath)
	return reach, reach != l.entryPath
}

func (l *Loader) loadIntent(owner manifest.NamedResource) manifest.DocumentRole {
	if !l.documents.compact || owner == (manifest.NamedResource{}) ||
		l.Options.Session.Snapshot().OrdinaryDemand(owner) {
		return l.documents.intent
	}
	if purpose := l.constructionPurpose.Load(); purpose != nil && slices.Contains(*purpose, owner) {
		return l.documents.intent
	}
	if !l.frozen {
		view := l.physicalView()
		evidence := view.rootFacts(owner, l, nil)
		if evidence.Scope.Prepared || evidence.Occurrence.Declaration != (selection.OccurrenceID{}) &&
			selection.Root(evidence).Independent {
			return l.documents.intent
		}
	}
	return manifest.ApplicationDocuments
}

func (l *Loader) selectionContext() selection.SourceContext {
	side, known := l.comparisonSide()
	roots := l.scopeRoots
	if l.scopes != nil {
		roots = l.scopes.rootFacts
	}
	entry, split := l.entryScope()
	kind := l.entry
	if split && kind == entryKustomize {
		kind = entryPlain
	}
	return selection.SourceContext{
		ConstructionRevision:  l.construction,
		Root:                  l.SourceRoot,
		EntryPath:             entry,
		NativeEntry:           kind == entryKustomize,
		PlainEntry:            kind == entryPlain,
		Frozen:                l.frozen,
		SideKnown:             known,
		Side:                  side,
		Roots:                 roots,
		InputReaders:          l.inputReaders,
		InputObjects:          l.inputObjects,
		TransformingProducers: l.transformingProducers,
		TemplateProjections:   l.templateProjections,
	}
}

// Producer cache snapshots share immutable records. The record owns its census allocation.
type producerFact struct {
	occurrencePath

	facts                   occurrenceFacts
	omitName, omitNamespace bool
}

func (f *producerFact) occurrence(object manifest.BaseManifest) authoredOccurrence {
	authored := object.Named()
	id := authored
	if f.omitName {
		id.Name = ""
	}
	if f.omitNamespace {
		id.Namespace = ""
	}
	return authoredOccurrence{
		Identity: id, Authored: authored, object: object, facts: &f.facts, occurrencePath: f.occurrencePath,
	}
}

// ProducerFacts reuses immutable projections across concurrent preparations.
func (l *Loader) ProducerFacts(object manifest.BaseManifest) selection.ProducerFacts {
	bucket := &l.producerFacts[producerBucket(object)]
	previous := bucket.Load()
	if previous != nil {
		if cached, known := (*previous)[object]; known {
			occurrence := cached.occurrence(object)
			return selection.ProducerFacts{Declaration: object, Occurrence: occurrenceView(&occurrence)}
		}
	}
	projection, _ := manifest.ProjectProducer(object, nil)
	derived := new(producerFact)
	occurrence := derived.facts.compactOccurrence(object, projection)
	occurrence.object, occurrence.Authored = object, object.Named()
	derived.omitName = occurrence.Identity.Name == ""
	derived.omitNamespace = occurrence.Identity.Namespace == ""
	derived.occurrencePath = occurrence.occurrencePath
	for {
		var current map[manifest.BaseManifest]*producerFact
		if previous != nil {
			current = *previous
		}
		next := make(map[manifest.BaseManifest]*producerFact, len(current)+1)
		maps.Copy(next, current)
		next[object] = derived
		if bucket.CompareAndSwap(previous, &next) {
			return selection.ProducerFacts{Declaration: object, Occurrence: occurrenceView(&occurrence), Derived: true}
		}
		previous = bucket.Load()
		if cached, known := (*previous)[object]; known {
			occurrence = cached.occurrence(object)
			return selection.ProducerFacts{Declaration: object, Occurrence: occurrenceView(&occurrence)}
		}
	}
}

// SelectionIndex borrows the loader-owned census; callers must not mutate it.
func (l *Loader) SelectionIndex() *manifest.DiscoveryIndex {
	return l.Index
}

// Occurrence borrows exact declaration coordinates and immutable parsed facts.
func (l *Loader) Occurrence(id manifest.NamedResource) (selection.OccurrenceFacts, bool) {
	record, indexed := l.Index.Lookup(id)
	occurrence, catalog := l.catalogOccurrence(id)
	located := catalog && !occurrence.requiresBuild && occurrence.Identity.Name == occurrence.Authored.Name
	occurrence.setIdentity(id)
	facts := l.referenceOccurrence(&occurrence, catalog)
	facts.Located = located
	view := l.physicalView()
	facts.Mounted = view.authoredMount(facts.Declaration)
	facts.Traversed = l.documents.cache[record.Path].traversed
	if facts.Catalog == nil {
		facts.Catalog = view.object(id, &record, l)
		if facts.Catalog != nil && occurrence.facts == nil {
			resolved := objectPath(facts.Catalog)
			facts.Source, facts.Path, facts.HasPath, facts.Application =
				resolved.source, resolved.path, resolved.hasPath, resolved.application
		}
	}
	return facts, indexed || catalog
}

// AdmissionCandidate borrows the immutable declaration prepared during construction.
func (l *Loader) AdmissionCandidate(id manifest.NamedResource) store.Child {
	return l.candidates[id]
}

// OccurrenceRoots borrows the parsed render paths in the effective source namespace.
//
//nolint:gocritic // The census method returns a source and its immutable paths.
func (l *Loader) OccurrenceRoots(id manifest.NamedResource) (manifest.NamedResource, []string) {
	occurrence, known := l.catalogOccurrence(id)
	if !known || occurrence.facts == nil || len(occurrence.facts.roots) == 0 {
		return manifest.NamedResource{}, nil
	}
	source, _, _ := occurrence.SourcePath()
	return source, occurrence.facts.roots
}

func (l *Loader) referenceOccurrence(occurrence *authoredOccurrence, catalog bool) selection.OccurrenceFacts {
	view := occurrenceView(occurrence)
	view.CatalogKnown, view.AllowAuthored = catalog, !l.documents.eager
	return view
}

func occurrenceView(occurrence *authoredOccurrence) selection.OccurrenceFacts {
	view := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{
			Source: occurrence.Declaration.Source, File: occurrence.Declaration.File,
			Document: occurrence.Declaration.Document, Item: occurrence.Declaration.item,
		},
		Identity: occurrence.Identity, Authored: occurrence.Authored,
		Object: occurrence.object, Parsed: occurrence.object,
		RequiresBuild: occurrence.requiresBuild, OrderingKnown: occurrence.orderingKnown,
	}
	if facts := occurrence.facts; facts != nil {
		view.Catalog = facts.catalog
		// Only the Kustomization catalog retains the full specification for ordering.
		if view.Parsed == nil && facts.structural != nil {
			view.Parsed = facts.catalog
		}
		view.Namespaced, view.Uncertain = facts.namespaced, facts.uncertain
		view.Retained, view.Structural, view.NeedsCandidates = facts.retained ||
			occurrence.hasPath, facts.structural, facts.needsCandidates
		view.Labels, view.Labeled, view.Witness = facts.labels, facts.labeled, facts
		if facts.hasImplicitGate {
			view.ImplicitGate = &facts.implicitGate
		}
		view.Refs, view.Reverse = facts.refs, facts.reverse
		view.DerivedInputs = facts.derivedInputs
		view.TemplateInputs, view.TemplateObjects = facts.templateInputs, facts.templateObjects
		view.Roots, view.Targets, view.AuthoredTargets = facts.roots, facts.targets, facts.authoredTargets
		view.Policy = facts.policy
	} else if occurrence.object != nil {
		view.Namespaced = manifest.KindOf(occurrence.object).Namespaced()
		view.Catalog = occurrence.object
	}
	view.Source, view.Path, view.HasPath = occurrence.SourcePath()
	view.Application = occurrence.application
	return view
}

// RootEvidence MUST remain physical evidence until selection.CaptureRoot enriches it.
func (l *Loader) RootEvidence(
	id manifest.NamedResource,
	reads *store.ReadSet,
) selection.RootEvidence {
	view := l.physicalView()
	facts := view.evidence(id, reads, l)
	facts.EntryScope = l.EntryScope(id)
	return facts
}

func occurrenceCoordinate(view *selection.OccurrenceFacts) occurrenceID {
	return occurrenceID{
		Source: view.Declaration.Source, File: view.Declaration.File,
		Document: view.Declaration.Document, item: view.Declaration.Item,
	}
}

func setViewIdentity(view *selection.OccurrenceFacts, id manifest.NamedResource) {
	if view.Identity == id {
		return
	}
	occurrence := physicalOccurrence(view)
	occurrence.setIdentity(id)
	view.Identity = id
	view.Source, view.Path, view.HasPath = occurrence.SourcePath()
	view.Application = occurrence.application
}

func physicalOccurrence(view *selection.OccurrenceFacts) authoredOccurrence {
	facts, _ := view.Witness.(*occurrenceFacts)
	return authoredOccurrence{
		Declaration: occurrenceCoordinate(view),
		Identity:    view.Identity, Authored: view.Authored, object: view.Object,
		facts: facts, requiresBuild: view.RequiresBuild,
		source: view.Source, path: view.Path, hasPath: view.HasPath, application: view.Application,
	}
}

var producerFactSeed = maphash.MakeSeed()

func producerBucket(object manifest.BaseManifest) uint64 {
	return maphash.Comparable(producerFactSeed, object) % uint64(len(Catalog{}.projections))
}

func (l *Loader) comparisonSide() (manifest.TreeSide, bool) {
	if l.sideKnown {
		return l.side, true
	}
	if l.Options.Changes != nil {
		input := l.Store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
		_, snapshots, _ := l.Options.Changes.ForSource(manifest.BootstrapSourceID)
		for side, snapshot := range snapshots {
			if snapshot != nil && (snapshot == input || snapshot == l.Options.ConfiguredInput) {
				return manifest.TreeSide(side), true
			}
		}
	}
	return 0, false
}
