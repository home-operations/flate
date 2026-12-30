package fluxgen

import (
	"math/rand/v2"
	"strconv"
)

// ArtifactValues generates an artifact-sourced HelmRelease and edits the ConfigMap that feeds it.
func ArtifactValues(seed uint64) Spec {
	return artifactValues(seed, nil)
}

// ArtifactValuesChoice fixes the comparison and declaration shapes.
type ArtifactValuesChoice struct {
	Mode      Mode
	Split     bool
	RootEntry bool
}

func (c ArtifactValuesChoice) stream() uint64 {
	const booleanChoices = 2
	stream := uint64(c.Mode) * booleanChoices
	if c.Split {
		stream++
	}
	stream *= booleanChoices
	if c.RootEntry {
		stream++
	}
	return stream + 1
}

// ArtifactValuesConstrained draws repository details within a required behavior cell.
func ArtifactValuesConstrained(seed uint64, choice ArtifactValuesChoice) Spec {
	return artifactValues(seed, &choice)
}

func artifactValues(seed uint64, choice *ArtifactValuesChoice) Spec {
	const providerLayouts, entryLayouts = 2, 2
	const minOwners, maxOwners = 3, 5
	stream := uint64(1)
	if choice != nil {
		stream = choice.stream()
	}
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // A fixed PCG stream makes failing fixtures reproducible.
	modes := [...]Mode{Committed, Directories, Dirty}
	mode := modes[rng.IntN(len(modes))]
	split := rng.IntN(providerLayouts) == 0
	if choice != nil {
		mode, split = choice.Mode, choice.Split
	}
	count := minOwners + rng.IntN(maxOwners-minOwners+1)
	placement := rng.Perm(count)
	consumer, otherReader, producer := placement[0], placement[1], placement[2]
	valuesOwner := consumer
	if split {
		valuesOwner = producer
	}
	namespace := "team-" + strconv.FormatUint(rng.Uint64(), 36)
	names := namesFor(seed)
	spec := Spec{
		Seed: seed, Tier: Pair, Mode: mode, Entry: names.label("cluster"),
		Owners: names.owners(count, map[int]string{consumer: namespace, valuesOwner: namespace}, rng),
		Placements: []Placement{
			{Feature: ValuesFrom, Subject: consumer, Peer: producer, ValuesFromPeer: split},
			{Feature: ArtifactFanout, Subject: consumer, Peer: otherReader},
		},
		Value: "previous-" + strconv.FormatUint(rng.Uint64(), 36),
		Edit: Edit{
			Kind: EditInput, Owner: valuesOwner, Value: "current-" + strconv.FormatUint(rng.Uint64(), 36),
		},
	}
	rootEntry := rng.IntN(entryLayouts) != 0
	if choice != nil {
		rootEntry = choice.RootEntry
	}
	if rootEntry {
		spec.Placements = append(spec.Placements, Placement{Feature: RootKS, Subject: consumer, Peer: otherReader})
	}
	return spec
}
