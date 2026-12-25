package fluxgen

import (
	"math/rand/v2"
	"strconv"
)

// ArtifactValues generates an artifact-sourced HelmRelease and edits the ConfigMap that feeds it.
func ArtifactValues(seed uint64) Spec {
	const providerLayouts, entryLayouts = 2, 2
	const minOwners, maxOwners = 3, 5
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // A fixed PCG stream makes failing fixtures reproducible.
	mode := Committed + Mode(rng.IntN(int(Dirty)))
	split := rng.IntN(providerLayouts) == 0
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
	if rng.IntN(entryLayouts) != 0 {
		spec.Placements = append(spec.Placements, Placement{Feature: RootKS, Subject: consumer, Peer: otherReader})
	}
	return spec
}
