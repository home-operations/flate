package fluxgen

import (
	"maps"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestCoverage_SeedChangesRepositories(t *testing.T) {
	t.Parallel()
	for _, catalog := range []struct {
		name    string
		tier    Tier
		choices []Choice
	}{
		{name: "single", tier: Single, choices: SingleCoverage(false)},
		{name: "pair", tier: Pair, choices: PairCoverage(false)},
	} {
		t.Run(catalog.name, func(t *testing.T) {
			t.Parallel()
			for _, choice := range catalog.choices {
				first := GenerateConstrained(991, catalog.tier, choice)
				second := GenerateConstrained(992, catalog.tier, choice)
				assert.Equal(t, first.Placements[0].Feature, choice.Feature)
				assert.Equal(t, first.Edit.Kind, choice.Edit)
				assert.Equal(t, first.Mode, choice.Mode)
				assert.FatalIf(t, maps.Equal(first.Files(Base), second.Files(Base)),
					"different seeds wrote identical repositories")
			}
		})
	}
}

func TestCoverage_RowsChangeTopology(t *testing.T) {
	t.Parallel()
	choices := SingleCoverage(false)
	first := GenerateConstrained(991, Single, choices[0])
	var different bool
	for _, choice := range choices[1:] {
		next := GenerateConstrained(991, Single, choice)
		if len(next.Owners) != len(first.Owners) ||
			next.Placements[0].Subject != first.Placements[0].Subject ||
			next.Placements[0].Peer != first.Placements[0].Peer {
			different = true
			break
		}
	}
	assert.FatalIf(t, !different, "coverage rows reused one owner topology")
}

func TestCoverage_RequiredPairWitnesses(t *testing.T) {
	t.Parallel()
	choices := PairCoverage(false)
	assert.Equal(t, len(choices), 2)
	for _, seed := range []uint64{991, 992} {
		conflict := GenerateConstrained(seed, Pair, choices[0])
		assert.FatalIf(t, conflict.Conflicts() == 0, "seed %d has no conflicting producers", seed)
		fanout := GenerateConstrained(seed, Pair, choices[1])
		_, unchanged := fanout.UnchangedArtifactChild()
		assert.FatalIf(t, !unchanged, "seed %d has no unchanged artifact child", seed)
	}
}

func TestCoverage_ExpandedCells(t *testing.T) {
	t.Parallel()
	single, pair := SingleCoverage(true), PairCoverage(true)
	assert.Equal(t, len(single), 37)
	assert.Equal(t, len(pair), 25)
	var cells [NoOp + 1][Dirty + 1]int
	features := make(map[Feature]bool)
	for _, choice := range single {
		cells[choice.Edit][choice.Mode]++
		features[choice.Feature] = true
	}
	for edit := Add; edit <= NoOp; edit++ {
		for mode := Committed; mode <= Dirty; mode++ {
			want := 2
			if edit == EditInput && mode == Directories {
				want++
			}
			assert.Equal(t, cells[edit][mode], want)
		}
	}
	for feature := RootKS; feature <= Conflict; feature++ {
		assert.FatalIf(t, !features[feature], "feature %d is absent", feature)
	}
}
