package harness

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

func checkModelDiff(t *testing.T, result Result, property *fluxgen.CLIProperty) {
	t.Helper()
	groups, err := reportedGroups(result.Stdout)
	assert.NoError(t, err)
	assert.FatalIf(t, len(groups) != 1 || groups[0].Cluster != "", "expected ungrouped diff: %s", result.Stdout)
	renders := [2][]renderGroup[document]{{{Payload: property.Before}}, {{Payload: property.Documents}}}
	moves := make(map[objectID][2]diff.Parent)
	for i := range property.Moves {
		move := &property.Moves[i]
		if !move.Suppressed {
			id, endpoints := transfer(move)
			moves[id] = endpoints
		}
	}
	assert.NoError(t, compareInventories(renders, groups, &diffInvocation{}, diffEvidence{moves: moves}))
	for i := range groups[0].Changes {
		row := &groups[0].Changes[i]
		doc := row.New
		if doc == nil {
			doc = row.Old
		}
		owner, assigned := property.Parents[manifest.DocIdentity(doc)]
		if endpoints, moved := moves[objectIdentity("", doc)]; moved {
			owner = endpoints[1].NamedResource
		} else if !assigned {
			owner = renderedOwner(doc)
		}
		assert.Equal(t, row.Parent.NamedResource, owner)
	}
}
