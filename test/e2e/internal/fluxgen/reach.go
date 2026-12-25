package fluxgen

import (
	"slices"
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
)

// MayRender returns the owners that the changed inputs can reach on a snapshot.
func (s *Spec) MayRender(side Side) []manifest.NamedResource {
	if s.Edit.Kind == NoOp {
		return nil
	}
	current := s.layout(side)
	otherSide := Base
	if side == Base {
		otherSide = Head
	}
	changed := changedFiles(current.files, s.Files(otherSide))
	var pending []manifest.NamedResource
	for input, readers := range current.readers {
		for _, name := range changed {
			if name == input || strings.HasSuffix(input, "/") && strings.HasPrefix(name, input) {
				pending = append(pending, readers...)
				break
			}
		}
	}
	seen := make(map[manifest.NamedResource]bool)
	var reached []manifest.NamedResource
	for i := 0; i < len(pending); i++ {
		id := pending[i]
		if !seen[id] {
			seen[id] = true
			reached = append(reached, id)
			pending = append(pending, current.reaches[id]...)
		}
	}
	slices.SortFunc(reached, manifest.NamedResource.Compare)
	return reached
}

// UnchangedArtifactChild identifies the declaration emitted by the edited consumer.
func (s *Spec) UnchangedArtifactChild() (manifest.NamedResource, bool) {
	if len(s.Placements) != 2 || s.Edit.Kind != EditInput || s.Edit.PatchConsumer {
		return manifest.NamedResource{}, false
	}
	fanout, nested := s.Placements[0], s.Placements[1]
	if fanout.Feature != ArtifactFanout || nested.Feature != Nested ||
		fanout.Subject != nested.Subject || fanout.Subject != s.Edit.Owner {
		return manifest.NamedResource{}, false
	}
	return s.Owners[nested.Peer].identity(), true
}

func changedFiles(before, after map[string]string) []string {
	var changed []string
	for name, old := range before {
		if current, exists := after[name]; !exists || old != current {
			changed = append(changed, name)
		}
	}
	for name := range after {
		if _, exists := before[name]; !exists {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed
}

type contribution struct {
	id, publisher manifest.NamedResource
	data          string
}

// Conflicts counts head outputs with unequal contributions from distinct publishers.
func (s *Spec) Conflicts() int {
	byIdentity := make(map[manifest.NamedResource][]*contribution)
	conflicts := make(map[manifest.NamedResource]bool)
	outputs := s.layout(Head).outputs
	for i := range outputs {
		output := &outputs[i]
		for _, prev := range byIdentity[output.id] {
			if prev.publisher != output.publisher && prev.data != output.data {
				conflicts[output.id] = true
				break
			}
		}
		byIdentity[output.id] = append(byIdentity[output.id], output)
	}
	return len(conflicts)
}
