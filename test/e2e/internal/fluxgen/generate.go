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
func Generate(seed uint64, tier Tier) Spec { return generate(seed, tier, nil) }

// Choice fixes a coverage cell while the seed draws the repository around it.
type Choice struct {
	Feature, PeerFeature   Feature
	Edit                   EditKind
	Mode                   Mode
	MissingInput           bool
	UnchangedArtifactChild bool
}

func (c Choice) stream() uint64 {
	const booleanChoices = 2
	stream := uint64(c.Feature)
	stream = stream*uint64(Conflict+1) + uint64(c.PeerFeature)
	stream = stream*uint64(NoOp+1) + uint64(c.Edit)
	stream = stream*uint64(Dirty+1) + uint64(c.Mode)
	stream *= booleanChoices
	if c.MissingInput {
		stream++
	}
	stream *= booleanChoices
	if c.UnchangedArtifactChild {
		stream++
	}
	return stream + 1
}

// GenerateConstrained draws repository details within a required behavior cell.
func GenerateConstrained(seed uint64, tier Tier, choice Choice) Spec {
	return generate(seed, tier, &choice)
}

func generate(seed uint64, tier Tier, choice *Choice) Spec {
	stream := uint64(1)
	if choice != nil {
		stream = choice.stream()
	}
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // A fixed PCG stream makes failing fixtures reproducible.
	first := RootKS + Feature(rng.Uint64()%uint64(Conflict))
	kind := Add + EditKind(rng.Uint64()%uint64(NoOp))
	mode := Committed + Mode(rng.Uint64()%uint64(Dirty))
	if choice != nil {
		first, kind, mode = choice.Feature, choice.Edit, choice.Mode
	}
	draw := placementFeatures(tier, first, rng, choice)
	placements, count := draw.placements, draw.count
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
	spec.Edit = generateEdit(&spec, kind, rng, choice)
	if spec.Edit.MissingInput {
		spec.Exits = Exits{ProbeExits: [2]int{0, 1}, Diff: 1}
	}
	return spec
}

type placementDraw struct {
	placements []Placement
	count      int
}

func placementFeatures(tier Tier, first Feature, rng *rand.Rand, choice *Choice) placementDraw {
	placements := []Placement{{Feature: first}}
	switch tier {
	case Single:
		const minOwners, maxOwners = 3, 10
		return placementDraw{placements: placements, count: minOwners + rng.IntN(maxOwners-minOwners+1)}
	case Pair:
		const minOwners, maxOwners = 10, 40
		count := minOwners + rng.IntN(maxOwners-minOwners+1)
		var compatible []Feature
		for feature := RootKS; feature <= Conflict; feature++ {
			if first.compatibleWith(feature) {
				compatible = append(compatible, feature)
			}
		}
		peer := compatible[rng.IntN(len(compatible))]
		if choice != nil && choice.PeerFeature != 0 {
			peer = choice.PeerFeature
		}
		return placementDraw{placements: append(placements, Placement{Feature: peer}), count: count}
	default:
		panic("fluxgen: unsupported tier")
	}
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

func generateEdit(s *Spec, kind EditKind, rng *rand.Rand, choice *Choice) Edit {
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
		edit.drawInput(s, rng, choice)
	case NoOp:
	}
	return edit
}

func (e *Edit) drawInput(s *Spec, rng *rand.Rand, choice *Choice) {
	owner, placement := s.Owners[e.Owner], s.Placements[0]
	changedImage := image(owner.Name, rng.Uint64()) + "-edit"
	if placement.Feature == ArtifactFanout {
		e.PatchConsumer = rng.Uint64()&1 == 0
		if choice != nil && choice.UnchangedArtifactChild {
			e.PatchConsumer = false
		}
	}
	if placement.Feature == Component && e.Kind == EditInput {
		e.MissingInput = rng.Uint64()&1 != 0
		if choice != nil {
			e.MissingInput = choice.MissingInput
		}
	}
	inputOnly := e.changesInputOnly(s.Tier, placement.Feature)
	if e.PatchConsumer || !inputOnly {
		e.Workload = owner.Workload
		e.Workload.Image = changedImage
	}
	if e.Kind == EditInput && !inputOnly {
		e.WorkloadAnnotation = e.Value
	}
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
