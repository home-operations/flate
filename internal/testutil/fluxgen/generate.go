package fluxgen

import (
	"fmt"
	"math/rand/v2"
	"strconv"
)

// Generate draws one Single scenario from a seed.
func Generate(seed uint64, tier Tier) Spec {
	if tier != Single {
		panic("fluxgen: unsupported tier")
	}
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // A fixed PCG stream makes failing fixtures reproducible.
	feature := RootKS + Feature(rng.Uint64()%uint64(Conflict))
	kind := Add + EditKind(rng.Uint64()%uint64(NoOp))
	mode := Committed + Mode(rng.Uint64()%uint64(Dirty))
	const minOwners, maxOwners = 3, 10
	count := minOwners + rng.IntN(maxOwners-minOwners+1)
	if feature.addsOwner() {
		count--
	}
	subject := rng.IntN(count)
	peer := (subject + 1 + rng.IntN(count-1)) % count
	spec := Spec{
		Seed: seed, Tier: tier, Entry: "cluster", Feature: feature, Mode: mode,
		Subject: subject, Peer: peer, Value: "value-" + strconv.FormatUint(rng.Uint64(), 36),
		Owners: make([]Owner, count),
	}
	for i := range spec.Owners {
		name := fmt.Sprintf("app-%02d", i)
		namespace := "apps"
		if feature == DependsOnXNS && i == peer {
			namespace = "upstream"
		}
		spec.Owners[i] = Owner{
			Name: name, Namespace: namespace, Path: "apps/" + name,
			Workload: Workload{File: "workload.yaml", Name: name, Image: image(name, rng.Uint64())},
		}
	}
	spec.Edit = generateEdit(&spec, kind, rng)
	if spec.Edit.MissingInput {
		spec.Exits = Exits{ProbeExits: [2]int{0, 1}, Diff: 1}
	}
	return spec
}

func generateEdit(s *Spec, kind EditKind, rng *rand.Rand) Edit {
	edit := Edit{Kind: kind}
	if kind == NoOp {
		return edit
	}
	if kind == EditInput || kind == EditValues {
		edit.Owner = s.Subject
		edit.Value = "changed-" + strconv.FormatUint(rng.Uint64(), 36)
	} else {
		edit.Owner = rng.IntN(len(s.Owners))
	}
	owner := s.Owners[edit.Owner]
	switch kind {
	case Add, Remove:
		name := owner.Name + "-extra"
		edit.Workload = Workload{File: "extra.yaml", Name: name, Image: image(name, rng.Uint64())}
	case Rename:
		name := owner.Name + "-renamed"
		edit.Workload = Workload{File: "renamed.yaml", Name: name, Image: image(name, rng.Uint64())}
	case EditInput, EditValues:
		edit.Workload = owner.Workload
		edit.Workload.Image = image(owner.Name, rng.Uint64()) + "-edit"
	case NoOp:
	}
	if s.Feature == ArtifactFanout && edit.Owner == s.Subject && (kind == EditInput || kind == EditValues) {
		edit.PatchConsumer = rng.Uint64()&1 == 0
	}
	edit.MissingInput = s.Feature == Component && kind == EditInput && rng.Uint64()&1 != 0
	return edit
}

func image(name string, tag uint64) string {
	return "example.test/" + name + ":" + strconv.FormatUint(tag, 36)
}
