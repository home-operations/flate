package fluxgen

import "slices"

// SingleSeeds returns the fixed cases for all edit and mode pairs in the Single tier.
func SingleSeeds() [37]uint64 {
	return [37]uint64{
		60, 168, 41, 123, 37, 228,
		293, 260, 180, 646, 204, 242,
		92, 488, 160, 191, 673, 219,
		174, 11, 445, 688, 274, 35,
		26, 32, 74, 71, 57, 599,
		50, 28, 170, 101, 188, 10,
		105,
	}
}

// PerPRSingleSeeds covers every edit and comparison mode and both Component input verdicts.
func PerPRSingleSeeds() [14]uint64 {
	return [14]uint64{
		37, 293, 180, 646, 191,
		174, 688, 26, 32, 74,
		71, 57, 170, 105,
	}
}

// NightlySingleSeeds returns the Single cases outside the per-PR budget.
func NightlySingleSeeds() []uint64 {
	all, perPR := SingleSeeds(), PerPRSingleSeeds()
	return nightlySeeds(all[:], perPR[:])
}

// PairSeeds returns the fixed candidate cases for the Pair tier.
func PairSeeds() [25]uint64 {
	return [25]uint64{
		1, 2, 3, 4, 5, 6, 7, 8,
		9, 10, 11, 12, 13, 14, 15, 16,
		17, 18, 19, 20, 21, 22, 23, 24, 445,
	}
}

// PerPRPairSeeds retains the conflict and artifact fanout witnesses.
func PerPRPairSeeds() [2]uint64 {
	return [2]uint64{16, 445}
}

// NightlyPairSeeds returns the Pair cases outside the per-PR budget.
func NightlyPairSeeds() []uint64 {
	all, perPR := PairSeeds(), PerPRPairSeeds()
	return nightlySeeds(all[:], perPR[:])
}

func nightlySeeds(all, perPR []uint64) []uint64 {
	return slices.DeleteFunc(all, func(seed uint64) bool { return slices.Contains(perPR, seed) })
}
