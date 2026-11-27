package selection

import (
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOccurrenceFacts_IndexedReferenceViews(t *testing.T) {
	t.Parallel()
	relation := manifest.Reference{
		Kind: manifest.KindConfigMap, Name: "values",
		Use: "substituteFrom", NamespaceDefault: true,
	}
	gate := manifest.Reference{
		Kind: manifest.KindGitRepository, Name: "source",
		Gate: manifest.GateArtifacts, NamespaceDefault: true,
	}
	occurrence := OccurrenceFacts{
		Identity:     manifest.NamedResource{Namespace: "apps"},
		Refs:         []manifest.Reference{relation},
		ImplicitGate: &gate,
	}
	projected := relation
	projected.Namespace = "apps"
	projectedGate := gate
	projectedGate.Namespace = "apps"
	for _, tc := range []struct {
		name     string
		view     manifest.ReferenceView
		gateOnly bool
		stop     bool
		want     []manifest.Reference
	}{
		{name: "relations", view: manifest.ReferenceRelations, want: []manifest.Reference{projected}},
		{name: "all", view: manifest.ReferenceAll, want: []manifest.Reference{projectedGate, projected}},
		{name: "gate only", view: manifest.ReferenceAll, gateOnly: true, want: []manifest.Reference{projectedGate}},
		{name: "gate only relations", view: manifest.ReferenceRelations, gateOnly: true},
		{name: "stop at gate", view: manifest.ReferenceAll, stop: true, want: []manifest.Reference{projectedGate}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			view := occurrence
			if tc.gateOnly {
				view.Refs = nil
			}
			var refs []manifest.Reference
			for ref := range view.References(tc.view) {
				refs = append(refs, ref)
				if tc.stop {
					break
				}
			}
			assert.FatalIf(t, len(refs) != len(tc.want), "got %d references, want %d", len(refs), len(tc.want))
			for i := range refs {
				assert.Equal(t, refs[i].NamedResource, tc.want[i].NamedResource)
				assert.Equal(t, refs[i].Use, tc.want[i].Use)
				assert.Equal(t, refs[i].Gate, tc.want[i].Gate)
			}
		})
	}
	assert.Equal(t, occurrence.Refs[0].Namespace, "")

	t.Run("known empty", func(t *testing.T) {
		t.Parallel()
		object := &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "./work"}
		assert.Equal(t, len(slices.Collect(manifest.References(object, manifest.ReferenceAll))), 1)
		indexed := OccurrenceFacts{Identity: object.Named(), Object: object, CatalogKnown: true}
		completed := indexed.walkReferences(manifest.ReferenceAll, func(ref manifest.Reference) bool {
			t.Errorf("empty index yielded %s", ref.NamedResource)
			return true
		})
		assert.Equal(t, completed, true)
	})

	t.Run("gate stops iteration", func(t *testing.T) {
		t.Parallel()
		var refs []manifest.NamedResource
		completed := occurrence.walkReferences(manifest.ReferenceAll, func(ref manifest.Reference) bool {
			refs = append(refs, ref.NamedResource)
			return false
		})
		assert.Equal(t, completed, false)
		assert.Diff(t, refs, []manifest.NamedResource{projectedGate.NamedResource})
	})
	assert.Equal(t, gate.Namespace, "")
}
