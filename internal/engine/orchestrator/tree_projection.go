package orchestrator

import (
	"slices"

	"github.com/home-operations/flate/pkg/manifest"
)

// Expanded trees are sorted and each cluster has at most one tree per side.
func pairTreeSides(trees []Tree) []Tree {
	var sides [2]bool
	for i := range trees {
		sides[trees[i].ID.Side] = true
	}
	if !sides[manifest.TreeBase] || !sides[manifest.TreeHead] {
		return trees
	}

	n := len(trees)
	for i := 0; i < n; i++ {
		other := trees[i].ID
		if i+1 < n && trees[i+1].ID.Cluster == other.Cluster {
			i++
			continue
		}
		trees[i].BaseInput, trees[i].ExternalChanges = nil, nil
		other.Side = manifest.TreeHead - other.Side
		trees = append(trees, Tree{ID: other})
	}
	if len(trees) != n {
		slices.SortFunc(trees, func(a, b Tree) int { return a.ID.Compare(b.ID) })
	}
	return trees
}
