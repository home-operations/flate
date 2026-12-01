package fluxgen

import (
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestGenerate_SingleMatrix(t *testing.T) {
	t.Parallel()

	features := make(map[Feature]bool)
	seeds := make(map[uint64]bool)
	var cells [NoOp + 1][Dirty + 1]int
	for _, seed := range SingleSeeds() {
		spec := Generate(seed, Single)
		assert.FatalIf(t, seeds[seed], "duplicate seed %d", seed)
		seeds[seed] = true
		features[spec.Feature] = true
		cells[spec.Edit.Kind][spec.Mode]++

		owners := len(spec.Owners)
		if spec.Feature.addsOwner() {
			owners++
		}
		assert.FatalIf(t, owners < 3 || owners > 10, "seed %d: %d owners outside the tier bounds", seed, owners)
	}
	assert.Equal(t, len(seeds), 36)
	for edit := Add; edit <= NoOp; edit++ {
		for mode := Committed; mode <= Dirty; mode++ {
			count := cells[edit][mode]
			assert.FatalIf(t, count != 2, "edit %d and mode %d: got %d seeds, want 2", edit, mode, count)
		}
	}
	for feature := RootKS; feature <= Conflict; feature++ {
		assert.FatalIf(t, !features[feature], "uncovered feature %d", feature)
	}
}

func TestGenerate_SingleSeedAllocation(t *testing.T) {
	t.Parallel()

	all, perPR := SingleSeeds(), PerPRSingleSeeds()
	remaining := make(map[uint64]bool, len(all))
	for _, seed := range all {
		remaining[seed] = true
	}
	nightly := NightlySingleSeeds()
	assert.FatalIf(t, len(nightly) == 0, "nightly list is empty")
	for _, seed := range slices.Concat(perPR[:], nightly) {
		assert.ErrorIf(t, !remaining[seed], "seed %d is duplicated or outside the catalogue", seed)
		delete(remaining, seed)
	}
	assert.Equal(t, len(remaining), 0)

	features := make(map[Feature]bool)
	edits := make(map[EditKind]bool)
	modes := make(map[Mode]bool)
	var successful, failing bool
	for _, seed := range perPR {
		spec := Generate(seed, Single)
		features[spec.Feature] = true
		edits[spec.Edit.Kind] = true
		modes[spec.Mode] = true
		successful = successful || spec.Exits.Diff == 0
		failing = failing || spec.Exits.Diff == 1
	}
	assert.Equal(t, len(features), len(perPR))
	assert.Equal(t, successful && failing, true)
	assert.Equal(t, len(edits), int(NoOp))
	assert.Equal(t, len(modes), int(Dirty))
}

func TestGenerate_RepeatAndRoundTrip(t *testing.T) {
	t.Parallel()
	for _, seed := range SingleSeeds() {
		spec := Generate(seed, Single)
		if diff := cmp.Diff(spec, Generate(seed, Single)); diff != "" {
			t.Fatalf("seed %d changed between draws (-want +got):\n%s", seed, diff)
		}
		body, err := json.Marshal(spec)
		assert.NoError(t, err)
		var restored Spec
		assert.NoError(t, json.Unmarshal(body, &restored))
		base, head := spec.Files(Base), spec.Files(Head)
		assert.Equal(t, maps.Equal(base, head), spec.Edit.Kind == NoOp)
		for _, side := range []Side{Base, Head, DirtyTree} {
			if diff := cmp.Diff(spec.Files(side), restored.Files(side)); diff != "" {
				t.Fatalf("seed %d, side %d changed after JSON round trip (-want +got):\n%s", seed, side, diff)
			}
		}
		assert.Equal(t, maps.Equal(head, spec.Files(DirtyTree)), true)
	}
}
