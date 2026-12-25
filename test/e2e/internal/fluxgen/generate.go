package fluxgen

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"path"
	"slices"
	"strconv"
)

type graphNames struct {
	suffix, editDir string
}

func namesFor(seed uint64) graphNames {
	// Keep names and resource depth independent of the placement and edit draws.
	const stream = 17
	draw := rand.NewPCG(seed, stream)
	names := graphNames{suffix: strconv.FormatUint(draw.Uint64()>>48, 36)}
	if draw.Uint64()&1 != 0 {
		names.editDir = names.label("resources")
	}
	return names
}

func (n graphNames) label(role string) string { return role + "-" + n.suffix }

// Generate draws a scenario from the fixed PCG stream for its seed.
func Generate(seed uint64, tier Tier) Spec {
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // A fixed PCG stream makes failing fixtures reproducible.
	first := RootKS + Feature(rng.Uint64()%uint64(Conflict))
	kind := Add + EditKind(rng.Uint64()%uint64(NoOp))
	mode := Committed + Mode(rng.Uint64()%uint64(Dirty))
	placements := []Placement{{Feature: first}}
	var count int
	switch tier {
	case Single:
		const minOwners, maxOwners = 3, 10
		count = minOwners + rng.IntN(maxOwners-minOwners+1)
	case Pair:
		const minOwners, maxOwners = 10, 40
		count = minOwners + rng.IntN(maxOwners-minOwners+1)
		var compatible []Feature
		for feature := RootKS; feature <= Conflict; feature++ {
			if first.compatibleWith(feature) {
				compatible = append(compatible, feature)
			}
		}
		placements = append(placements, Placement{Feature: compatible[rng.IntN(len(compatible))]})
	default:
		panic("fluxgen: unsupported tier")
	}
	for _, placement := range placements {
		if placement.Feature.addsOwner() {
			count--
		}
	}
	available := make([]int, count)
	for i := range available {
		available[i] = i
	}
	names := namesFor(seed)
	namespaces := make(map[int]string)
	for i := range placements {
		subject := rng.IntN(len(available))
		peer := (subject + 1 + rng.IntN(len(available)-1)) % len(available)
		placement := &placements[i]
		placement.Subject, placement.Peer = available[subject], available[peer]
		if placement.Feature == DependsOnXNS {
			namespaces[placement.Peer] = names.label("upstream")
		}
		available = slices.DeleteFunc(available, func(index int) bool {
			return index == placement.Subject || index == placement.Peer
		})
		switch {
		case i == 1 && first == ArtifactFanout && placement.Feature == Nested:
			placement.Subject = placements[0].Subject
		case tier == Single && placement.Feature == Component:
			placement.Peer = -1
		}
	}
	spec := Spec{
		Seed: seed, Tier: tier, Entry: names.label("cluster"), Mode: mode, Placements: placements,
		Value: "value-" + strconv.FormatUint(rng.Uint64(), 36), Owners: names.owners(count, namespaces, rng),
	}
	spec.Edit = generateEdit(&spec, kind, rng)
	if spec.Edit.MissingInput {
		spec.Exits = Exits{ProbeExits: [2]int{0, 1}, Diff: 1}
	}
	return spec
}

func (n graphNames) owners(count int, namespaces map[int]string, rng *rand.Rand) []Owner {
	owners := make([]Owner, count)
	group := n.label("apps")
	for i := range owners {
		name := fmt.Sprintf("a%s-%02d", n.suffix, i)
		owners[i] = Owner{
			Name: name, Namespace: cmp.Or(namespaces[i], group), Path: path.Join(group, name),
			Workload: Workload{File: name + "-workload.yaml", Name: name, Image: image(name, rng.Uint64())},
		}
	}
	return owners
}

func (f Feature) compatibleWith(other Feature) bool {
	if f == other {
		return false
	}
	switch f { //nolint:exhaustive // These pairs share a bootstrap or Helm release.
	case RootKS:
		return other != FluxInstanceRoot
	case FluxInstanceRoot:
		return other != RootKS
	case HelmLocal:
		return other != ValuesFrom
	case ValuesFrom:
		return other != HelmLocal
	default:
		return true
	}
}

func generateEdit(s *Spec, kind EditKind, rng *rand.Rand) Edit {
	placement := s.Placements[0]
	edit := Edit{Kind: kind}
	switch kind {
	case NoOp:
		if s.Tier == Pair {
			edit.Owner = placement.Subject
		}
		return edit
	case EditInput, EditValues:
		edit.Owner = placement.Subject
		edit.Value = "changed-" + strconv.FormatUint(rng.Uint64(), 36)
	case Add, Remove, Rename:
		edit.Owner = rng.IntN(len(s.Owners))
	}
	owner := s.Owners[edit.Owner]
	switch kind {
	case Add, Remove, Rename:
		name := owner.Name + "-extra"
		if kind == Rename {
			name = owner.Name + "-renamed"
		}
		file := path.Join(namesFor(s.Seed).editDir, name+".yaml")
		edit.Workload = Workload{File: file, Name: name, Image: image(name, rng.Uint64())}
	case EditInput, EditValues:
		changedImage := image(owner.Name, rng.Uint64()) + "-edit"
		if placement.Feature == ArtifactFanout {
			edit.PatchConsumer = rng.Uint64()&1 == 0
		}
		if placement.Feature == Component && kind == EditInput {
			edit.MissingInput = rng.Uint64()&1 != 0
		}
		inputOnly := edit.changesInputOnly(s.Tier, placement.Feature)
		if edit.PatchConsumer || !inputOnly {
			edit.Workload = owner.Workload
			edit.Workload.Image = changedImage
		}
		if kind == EditInput && !inputOnly {
			edit.WorkloadAnnotation = edit.Value
		}
	case NoOp:
	}
	return edit
}

func (e *Edit) changesInputOnly(tier Tier, feature Feature) bool {
	if feature == Component && e.Kind == EditInput {
		return true
	}
	if tier == Single {
		return false
	}
	switch feature { //nolint:exhaustive // Other features use the workload as their edit target.
	case Component, Patch, HelmLocal, ValuesFrom, Substitute, SubstituteFromProduced, ResourceSetInputs:
		return true
	case ArtifactFanout:
		return e.PatchConsumer
	default:
		return false
	}
}

func image(name string, tag uint64) string {
	return "example.test/" + name + ":" + strconv.FormatUint(tag, 36)
}
