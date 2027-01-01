package change

import (
	"iter"
	"slices"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type declarationRemoval struct {
	authored, inventory [2]bool
}

type declarationRemovals struct {
	inputs  [2]*store.SourceArtifact
	records map[manifest.NamedResource]declarationRemoval
}

func (s *Set) retainDeclarationRemovals(source manifest.NamedResource, evidence *sourceDelta, previous *Set) {
	if previous == nil || len(previous.removals[source].records) == 0 {
		return
	}
	_, snapshots, declarations := previous.ForSource(source)
	const material = store.ArtifactContent | store.ArtifactRevision | store.ArtifactOrigin
	if declarations != evidence.declarations ||
		!snapshots[0].SameMaterial(evidence.artifacts[0], material) ||
		!snapshots[1].SameMaterial(evidence.artifacts[1], material) {
		return
	}
	if s.removals == nil {
		s.removals = make(map[manifest.NamedResource]declarationRemovals)
	}
	s.removals[source] = previous.removals[source]
}

func (d *declarationScope) compareInventories() {
	input := d.input
	if len(input.Inventories) == 0 {
		stale := false
		for _, removals := range d.changes.removals {
			stale = stale || removals.inputs != [2]*store.SourceArtifact{}
		}
		if !stale {
			return
		}
	}
	d.out.removals = make(map[manifest.NamedResource]declarationRemovals, len(d.changes.removals))
	for source, removals := range d.changes.removals {
		records := make(map[manifest.NamedResource]declarationRemoval, len(removals.records))
		for id, record := range removals.records {
			if record.authored != [2]bool{} {
				records[id] = declarationRemoval{authored: record.authored}
			}
		}
		if len(records) != 0 {
			d.out.removals[source] = declarationRemovals{records: records}
		}
	}
	for i := range input.Inventories {
		d.compareInventory(&input.Inventories[i], input.IndexedFile)
	}
}

func (d *declarationScope) compareInventory(
	pair *[2]DeclarationInventory, indexedFile func(int, manifest.NamedResource) string,
) {
	source, inputs, qualified := d.qualifiedInventoryInputs(pair)
	if !qualified {
		return
	}
	removals := d.out.removals[source]
	for side, inventory := range pair {
		present := make(map[manifest.NamedResource]bool, len(inventory.Output.Children))
		for i := range inventory.Output.Children {
			present[inventory.Output.Children[i].Obj.Named()] = true
		}
		for i := range pair[1-side].Output.Children {
			id := pair[1-side].Output.Children[i].Obj.Named()
			if present[id] || d.input.Stores[side].GetDeclaration(id) != nil || d.objects[side][id].object != nil {
				continue
			}
			if indexedFile != nil &&
				survivingIndexedDeclaration(d.input.Stores[side], source, id, indexedFile(side, id)) {
				continue
			}
			if removals.records == nil {
				removals.records = make(map[manifest.NamedResource]declarationRemoval)
			}
			record := removals.records[id]
			record.inventory[side] = true
			removals.records[id] = record
			removals.inputs = inputs
		}
	}
	if len(removals.records) != 0 {
		d.out.removals[source] = removals
	}
}

func survivingIndexedDeclaration(st *store.Store, source, id manifest.NamedResource, file string) bool {
	if file == "" {
		return false
	}
	return slices.ContainsFunc(st.Productions(id, nil), func(p manifest.Production) bool {
		return p.Source == source && p.File == file && manifest.Resolve(p.Authored, id.Namespace, "") == id
	})
}

func (d *declarationScope) qualifiedInventoryInputs(
	pair *[2]DeclarationInventory,
) (manifest.NamedResource, [2]*store.SourceArtifact, bool) {
	var sources [2]manifest.NamedResource
	for side, inventory := range pair {
		st := d.input.Stores[side]
		declaration := st.GetDeclaration(inventory.Owner)
		output := inventory.Output
		if !output.HasCurrentInventory() || declaration == nil ||
			st.GetArtifact(inventory.Owner, store.ArtifactContent) != output {
			return manifest.NamedResource{}, [2]*store.SourceArtifact{}, false
		}
		source, _, applies := declaration.SourcePath()
		if !applies {
			return manifest.NamedResource{}, [2]*store.SourceArtifact{}, false
		}
		sources[side] = source
	}
	source := sources[0]
	if source != sources[1] {
		return manifest.NamedResource{}, [2]*store.SourceArtifact{}, false
	}
	_, snapshots, _ := d.changes.ForSource(source)
	var inputs [2]*store.SourceArtifact
	for side, st := range d.input.Stores {
		artifact, _ := st.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)
		if artifact == nil || snapshots[side] == nil || !artifact.Reads.Valid() ||
			!snapshots[side].SameMaterial(artifact, store.ArtifactContent|store.ArtifactRevision) {
			return manifest.NamedResource{}, [2]*store.SourceArtifact{}, false
		}
		inputs[side] = artifact
	}
	return source, inputs, true
}

// DeclarationRemovals yields qualified targets absent from the given side.
func (s *Set) DeclarationRemovals(
	side manifest.TreeSide, source manifest.NamedResource, input *store.SourceArtifact, paired bool,
) iter.Seq[manifest.NamedResource] {
	return func(yield func(manifest.NamedResource) bool) {
		if s == nil || side > manifest.TreeHead {
			return
		}
		removals := s.removals[source]
		inventory := removals.matchesInput(side, input)
		for target, record := range removals.records {
			if !record.absent(side, paired, inventory) {
				continue
			}
			if side == manifest.TreeBase && !removals.hasRemovalKind(target, paired, inventory) {
				continue
			}
			if !yield(target) {
				return
			}
		}
	}
}

func (r *declarationRemovals) hasRemovalKind(target manifest.NamedResource, paired, inventory bool) bool {
	for id, record := range r.records {
		if id.Group == target.Group && id.Kind == target.Kind &&
			record.absent(manifest.TreeHead, paired, inventory) {
			return true
		}
	}
	return false
}

// DeclarationRemoved reports inventory absence from either side for an ordering reference.
func (s *Set) DeclarationRemoved(
	side manifest.TreeSide, id manifest.NamedResource, inputFor func(manifest.NamedResource) *store.SourceArtifact,
) bool {
	if s == nil || side > manifest.TreeHead {
		return false
	}
	for source, removals := range s.removals {
		if removals.records[id].inventory != [2]bool{} && removals.matchesInput(side, inputFor(source)) {
			return true
		}
	}
	return false
}

func (r declarationRemoval) absent(side manifest.TreeSide, paired, inventory bool) bool {
	return paired && r.authored[side] || inventory && r.inventory[side]
}

func (r *declarationRemovals) matchesInput(side manifest.TreeSide, input *store.SourceArtifact) bool {
	return input != nil && input == r.inputs[side] && input.Reads.Valid()
}
