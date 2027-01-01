package change

import (
	"maps"
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

func (r *readerScope) collectVisibility() {
	type domain struct{ root, ignore string }
	domains := map[domain][2]bool{}
	var visible [2]visibleInputs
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
			if observation.Complete {
				visible[side].merge(observation.Inputs)
			}
		}
	}
	observed := [2]bool{len(domains) != 0, len(domains) != 0}
	for _, complete := range domains {
		for side := range observed {
			observed[side] = observed[side] && complete[side]
		}
	}
	for side := range visible {
		if observed[1-side] {
			r.publishVisible(side, visible[side].files, visible[1-side].files)
		}
	}
}

type visibleInputs struct {
	files map[manifest.NamedResource][]string
	owned bool
}

func (v *visibleInputs) merge(inputs map[manifest.NamedResource][]string) {
	if len(inputs) == 0 {
		return
	}
	if v.files == nil {
		v.files = inputs
		return
	}
	if !v.owned {
		files := make(map[manifest.NamedResource][]string, len(v.files)+len(inputs))
		maps.Copy(files, v.files)
		v.files = files
		v.owned = true
	}
	for id, files := range inputs {
		prior := v.files[id]
		if len(files) != 0 && (len(prior) == 0 || slices.Min(files) < slices.Min(prior)) {
			v.files[id] = files
		}
	}
}

func (r *readerScope) publishVisible(side int, identities, opposite map[manifest.NamedResource][]string) {
	for id, files := range identities {
		if len(files) == 0 || len(opposite[id]) != 0 {
			continue
		}
		file := slices.Min(files)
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
