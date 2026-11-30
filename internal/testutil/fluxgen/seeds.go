package fluxgen

import "slices"

// SingleSeeds returns the fixed cases for all edit and mode pairs in the Single tier.
func SingleSeeds() [36]uint64 {
	return [36]uint64{
		60, 168, 41, 123, 37, 228,
		293, 260, 180, 646, 204, 242,
		92, 488, 160, 191, 673, 219,
		174, 11, 445, 688, 274, 35,
		26, 32, 74, 71, 57, 599,
		50, 28, 170, 101, 188, 10,
	}
}

// PerPRSingleSeeds covers distinct Single features across every edit and input mode within the race-test budget.
func PerPRSingleSeeds() [13]uint64 {
	return [13]uint64{
		37, 293, 180, 646, 191,
		174, 688, 26, 32, 74,
		71, 57, 170,
	}
}

// NightlySingleSeeds returns the Single cases outside the per-PR budget.
func NightlySingleSeeds() []uint64 {
	all, perPR := SingleSeeds(), PerPRSingleSeeds()
	return slices.DeleteFunc(all[:], func(seed uint64) bool { return slices.Contains(perPR[:], seed) })
}
