package change

import (
	"maps"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSet_SourceInputsIgnoreUnqualifiedCollision(t *testing.T) {
	t.Parallel()
	supplier := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "infra",
		Name:      "supplier",
	}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"}
	changes := &Set{
		inputs: map[manifest.NamedResource]InputChange{input: {File: "inputs/optional.yaml", Unbound: true}},
		sources: map[manifest.NamedResource]sourceDelta{
			manifest.BootstrapSourceID: {changes: &Set{paths: map[string][2]filePresence{}}},
			supplier:                   {changes: &Set{paths: map[string][2]filePresence{}}},
		},
	}
	changes.groupSources()
	for source := range changes.Sources() {
		delta, _, _ := changes.ForSource(source)
		assert.Equal(t, len(maps.Collect(delta.Inputs(manifest.NamedResource{}))), 0)
	}
	assert.Equal(t, len(slices.Collect(changes.InputSources(input))), 0)

	missingPair := supplier
	missingPair.Name = "unpaired"
	changes.sources[missingPair] = sourceDelta{}
	qualified := changes.sources[supplier].changes
	qualified.inputs = map[manifest.NamedResource]InputChange{input: {File: "inputs/optional.yaml"}}
	changes.groupSources()
	assert.Diff(t, slices.Collect(changes.InputSources(input)), []manifest.NamedResource{supplier})
	assert.Equal(t, len(slices.Collect(changes.InputSources(manifest.NamedResource{
		Kind: input.Kind, Namespace: "other", Name: input.Name,
	}))), 0)

	checkout, _, _ := changes.ForSource(manifest.BootstrapSourceID)
	checkout.inputs = changes.inputs
	assert.Diff(t, slices.SortedFunc(changes.InputSources(input), manifest.NamedResource.Compare),
		slices.SortedFunc(changes.Sources(), manifest.NamedResource.Compare))
}
