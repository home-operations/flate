package harness

import (
	"cmp"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

const scopedStep = "scoped"

func checkPublications(t *testing.T, spec *fluxgen.Spec, results []Result) {
	t.Helper()
	model := spec.Publications()
	built, err := modelDocuments("json", results[0].Stdout)
	assert.NoError(t, err)
	assert.Diff(t, canonicalDocuments(t, built), canonicalDocuments(t, model.Documents))
	if g := spec.Placements[0].Providers; g != nil {
		selected := fluxgen.CLIProperty{Step: g.Consumer, Format: g.Format}
		for _, doc := range model.Documents {
			if manifest.DocKind(doc) == manifest.KindConfigMap {
				selected.Documents = append(selected.Documents, doc)
			}
		}
		index := slices.IndexFunc(results, func(r Result) bool { return r.Step == selected.Step })
		assert.FatalIf(t, index < 0, "missing named provider consumer build")
		CheckModelDocuments(t, results[index:index+1], []fluxgen.CLIProperty{selected})
	}
	for _, row := range results {
		if row.Step != diffVerb && row.Step != scopedStep {
			continue
		}
		want := model
		if row.Step == scopedStep {
			owner := spec.Owners[spec.Edit.Owner]
			outside := func(doc document) bool {
				publisher := cmp.Or(model.Parents[manifest.DocIdentity(doc)], renderedOwner(doc))
				return publisher.Kind != manifest.KindKustomization || publisher.Namespace != owner.Namespace ||
					publisher.Name != owner.Name
			}
			want.Before = slices.DeleteFunc(slices.Clone(want.Before), outside)
			want.Documents = slices.DeleteFunc(slices.Clone(want.Documents), outside)
		}
		if spec.Edit.MissingInput {
			checkMissingComponent(t, row, spec, want.Before)
			continue
		}
		checkModelDiff(t, row, &want)
	}
}

func checkMissingComponent(t *testing.T, result Result, spec *fluxgen.Spec, before []document) {
	t.Helper()
	groups, err := reportedGroups(result.Stdout)
	assert.NoError(t, err)
	assert.Equal(t, len(groups), 1)
	reports := groups[0].Suppressed
	counts := make(map[manifest.NamedResource]int)
	placement := spec.Placements[0]
	for _, i := range []int{placement.Subject, placement.Peer} {
		if i < 0 || result.Step == scopedStep && i != spec.Edit.Owner {
			continue
		}
		owner := spec.Owners[i]
		id := manifest.NamedResource{
			Group:     manifest.FluxKustomizeDomain,
			Kind:      manifest.KindKustomization,
			Namespace: owner.Namespace,
			Name:      owner.Name,
		}
		for _, doc := range before {
			if renderedOwner(doc) == id {
				counts[id]++
			}
		}
		assert.FatalIf(t, counts[id] == 0, "failed component owner %s had no baseline documents", id)
	}
	assert.Equal(t, len(groups[0].Changes), 0)
	assert.Equal(t, len(reports), len(counts))
	for i := range reports {
		entry := &reports[i]
		assert.Equal(t, string(entry.Side), "current")
		count, ok := counts[entry.Parent.NamedResource]
		assert.FatalIf(t, !ok, "unexpected suppression for %s", entry.Parent.NamedResource)
		assert.Equal(t, entry.Count, count)
		delete(counts, entry.Parent.NamedResource)
	}
}
