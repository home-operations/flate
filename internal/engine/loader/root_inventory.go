package loader

import (
	"path/filepath"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/pkg/manifest"
)

type rootCoordinate struct {
	declaration occurrenceID
	identity    manifest.NamedResource
	context     string
}

type rootInventory struct {
	occurrences map[rootCoordinate]*rootEvidence
	identities  map[manifest.NamedResource]*rootEvidence
	prepared    map[manifest.NamedResource]bool
}

func (r *rootInventory) lookup(id manifest.NamedResource) (*rootEvidence, bool) {
	evidence, known := r.identities[id]
	return evidence, known
}

func (r *rootInventory) get(id manifest.NamedResource) *rootEvidence {
	return r.identities[id]
}

func (r *rootInventory) init(size int) {
	if r.occurrences == nil && size > 0 {
		r.occurrences = make(map[rootCoordinate]*rootEvidence, size)
		r.identities = make(map[manifest.NamedResource]*rootEvidence, size)
	}
}

func (r *rootInventory) set(id manifest.NamedResource, evidence *rootEvidence) {
	occurrence := evidence.occurrence
	if evidence.current != nil && evidence.current.Identity != id {
		evidence.current = new(*evidence.current)
	}
	evidence.identity, evidence.currentOccurrence().Identity = id, id
	r.init(1)
	coordinate := rootCoordinate{
		declaration: occurrence.Declaration,
		identity:    id,
		context:     filepath.ToSlash(filepath.Dir(occurrence.Declaration.File)),
	}
	snapshot := new(*evidence)
	r.occurrences[coordinate] = snapshot
	r.identities[id] = snapshot
}

func (r *rootInventory) replace(coordinate *rootCoordinate, evidence *rootEvidence) {
	if previous := r.occurrences[*coordinate]; previous != nil && r.identities[coordinate.identity] == previous {
		r.identities[coordinate.identity] = evidence
	}
	r.occurrences[*coordinate] = evidence
}

func (r *rootInventory) retainMembership() {
	for coordinate, evidence := range r.occurrences {
		if !evidence.scope.PackageKnown && !evidence.independent() {
			delete(r.occurrences, coordinate)
			if r.identities[coordinate.identity] == evidence {
				delete(r.identities, coordinate.identity)
			}
		}
	}
}

func (r *rootInventory) removeSource(source string) {
	for coordinate, evidence := range r.occurrences {
		file := filepath.Join(coordinate.declaration.Source, filepath.FromSlash(coordinate.declaration.File))
		if evidence.packageRoot || kustpath.RelateHost(source, file).Contains() {
			delete(r.occurrences, coordinate)
			if r.identities[coordinate.identity] == evidence {
				delete(r.identities, coordinate.identity)
			}
		}
	}
}
