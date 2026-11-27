package selection

import (
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type documentOwner struct {
	child      manifest.NamedResource
	producer   *manifest.DiagnosticIdentity
	original   map[string]any
	projection documentProjection
	peerOnly   bool
}

type documentProjection uint8

const (
	documentScopedProjection documentProjection = 1 << iota
	documentLocallyExcluded
	documentPeerExcluded
	documentParentSelected
	documentDeclarationUnpaired
	documentRootExcluded
)

func (o *documentOwner) empty() bool {
	return o.child == (manifest.NamedResource{}) && o.projection == 0 && !o.hasMetadata() && !o.peerOnly
}

func (o *documentOwner) hasMetadata() bool {
	return o.producer != nil || o.original != nil
}

type documentOwners map[int]documentOwner

func (o *documentOwners) record(position int, owner *documentOwner) {
	if owner.empty() {
		return
	}
	if *o == nil {
		*o = make(documentOwners)
	}
	(*o)[position] = *owner
}

type batchOwners map[manifest.NamedResource]documentOwners

func (o *batchOwners) set(parent manifest.NamedResource, owners documentOwners) {
	if len(owners) == 0 {
		return
	}
	if *o == nil {
		*o = make(batchOwners)
	}
	(*o)[parent] = owners
}

func (o *documentOwners) recordEmission(
	position int,
	owner *documentOwner,
	document *DocumentFact,
	rootFacts projectionFacts,
) {
	if rootFacts != nil && document.Identity.KindInfo().Runnable {
		// Initial membership depends on discovery evidence, before live owner support.
		facts := rootFacts.RootEvidence(document.Identity, nil)
		if !facts.Scope.NativeOperand && Root(facts).InitialIndependent {
			owner.projection |= documentRootExcluded
		}
	}
	if document.GeneratedOverlap {
		owner.child = document.Child
	}
	o.record(position, owner)
}

func (o *batchOwners) documentMetadata(batches []manifest.DocumentBatch) map[int]map[int]DocumentMetadata {
	if len(*o) == 0 {
		return nil
	}
	var metadata map[int]map[int]DocumentMetadata
	for i, batch := range batches {
		for position, owner := range (*o)[batch.Parent.Named()] {
			if !owner.hasMetadata() {
				continue
			}
			if metadata == nil {
				metadata = make(map[int]map[int]DocumentMetadata)
			}
			if metadata[i] == nil {
				metadata[i] = make(map[int]DocumentMetadata)
			}
			metadata[i][position] = DocumentMetadata{Producer: owner.producer, Original: owner.original}
		}
	}
	return metadata
}

type selectedOccurrence struct {
	batch, position int
	emitter         manifest.NamedResource
}

func collapseOverlaps(
	batches []manifest.DocumentBatch,
	owners batchOwners,
) []manifest.DocumentBatch {
	if len(owners) == 0 {
		return batches
	}
	selected := make(map[manifest.NamedResource]selectedOccurrence)
	selectPreferredOccurrences(batches, owners, selected)
	if len(selected) == 0 {
		return batches
	}
	for i := range batches {
		batch := &batches[i]
		if positions := owners[batch.Parent.Named()]; len(positions) != 0 {
			owners[batch.Parent.Named()] = filterDocuments(batch, positions, func(j int) bool {
				child := positions[j].child
				if child == (manifest.NamedResource{}) {
					return true
				}
				winner := selected[child]
				return winner.batch == i && winner.position == j
			})
		}
	}
	return slices.DeleteFunc(batches, func(batch manifest.DocumentBatch) bool { return len(batch.Documents) == 0 })
}

func selectPreferredOccurrences(
	batches []manifest.DocumentBatch,
	owners batchOwners,
	selected map[manifest.NamedResource]selectedOccurrence,
) {
	for i, batch := range batches {
		parent := batch.Parent.Named()
		positions := owners[parent]
		if len(positions) == 0 {
			continue
		}
		for j := range batch.Documents {
			owner := positions[j]
			if owner.child == (manifest.NamedResource{}) {
				continue
			}
			emitter := parent
			if owner.producer != nil {
				emitter = owner.producer.ID
			}
			winner, found := selected[owner.child]
			if !found || store.PreferProducer(emitter, winner.emitter) {
				selected[owner.child] = selectedOccurrence{batch: i, position: j, emitter: emitter}
			}
		}
	}
}

func filterDocuments(batch *manifest.DocumentBatch, owners documentOwners, keep func(int) bool) documentOwners {
	var documents []map[string]any
	var identities []manifest.NamedResource
	var kept documentOwners
	filtered := false
	for i, doc := range batch.Documents {
		if !keep(i) {
			if !filtered {
				documents = slices.Clone(batch.Documents[:i])
				identities = slices.Clone(batch.Identities[:i])
				for position := range i {
					previous := owners[position]
					kept.record(position, &previous)
				}
				filtered = true
			}
			continue
		}
		if filtered {
			owner := owners[i]
			kept.record(len(documents), &owner)
			documents = append(documents, doc)
			identities = append(identities, batch.Identities[i])
		}
	}
	if filtered {
		batch.Documents, batch.Identities = documents, identities
		return kept
	}
	return owners
}
