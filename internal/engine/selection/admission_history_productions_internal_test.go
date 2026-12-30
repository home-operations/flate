package selection

import (
	"iter"
	"maps"
	"strconv"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // AllocsPerRun changes process-global runtime state.
func TestAdmission_HistoryProductionAllocations(t *testing.T) {
	for _, matching := range []bool{false, true} {
		t.Run(strconv.FormatBool(matching), func(t *testing.T) {
			st := store.New()
			facts := &solverFacts{
				index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
			}
			id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "input"}
			owner := testutil.KustomizationID("apps", "owner")
			other := testutil.KustomizationID("apps", "other")
			want := []manifest.Production{{Owner: owner, Authored: id, File: "apps/input.yaml"}}
			facts.index.Records[id] = manifest.DiscoveryRecord{Productions: want}
			c := solverClosure(t, st, facts)
			c.accepted = map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord{other: {}}
			c.replace = map[manifest.NamedResource]bool{other: true}

			if matching {
				c.accepted = map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord{
					owner: {id: {Productions: want}},
				}
				c.replace = map[manifest.NamedResource]bool{owner: true}
			}
			assert.Diff(t, c.productions(id), want)
			if allocations := testing.AllocsPerRun(100, func() { c.productions(id) }); allocations != 0 {
				t.Fatalf("accepted history allocates %g times per repeated production lookup", allocations)
			}
			if !matching {
				if allocations := testing.AllocsPerRun(100, func() {
					c.historyProductions = nil
					c.productions(id)
				}); allocations != 0 {
					t.Fatalf("unrelated history allocates %g times per cold production lookup", allocations)
				}
			}
			assert.Diff(t, facts.index.Records[id].Productions, want)
		})
	}
}

func TestAdmission_HistoryProductionRefresh(t *testing.T) {
	t.Parallel()

	t.Run("self production cannot qualify lookup", func(t *testing.T) {
		t.Parallel()
		st := store.New()
		owner := testutil.KustomizationID("apps", "owner")
		child := testutil.KustomizationID("apps", "child")
		productions := []manifest.Production{{Owner: child}}
		facts := &solverFacts{store: st, index: manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				child: {BuilderOwner: owner, Productions: productions},
			},
		}}
		c := solverClosure(t, st, facts)
		c.scopes.scopes = &EntryScopes{owner: {}}
		assert.Diff(t, c.productions(child), productions)
		assert.Equal(t, c.lookupEligible(child), false)
	})

	t.Run("restricted history", func(t *testing.T) {
		t.Parallel()
		st := store.New()
		owner := testutil.KustomizationID("apps", "owner")
		inside := testutil.KustomizationID("apps", "inside")
		outside := testutil.KustomizationID("apps", "outside")
		undeclared := manifest.Production{Owner: owner, File: "unknown.yaml"}
		declaredOutside := manifest.Production{Owner: owner, Declaration: outside, File: "outside.yaml"}
		records := map[manifest.NamedResource]manifest.DiscoveryRecord{
			inside:  {Productions: []manifest.Production{undeclared, declaredOutside}},
			outside: {Productions: []manifest.Production{declaredOutside}},
		}
		facts := &solverFacts{roots: map[manifest.NamedResource]RootEvidence{
			owner: {EntryScope: &EntryScope{Support: &store.ReadSet{}}},
		}}
		c := solverClosure(t, st, facts)
		c.scopes.scopes = &EntryScopes{owner: facts.roots[owner].EntryScope}
		c.history = map[manifest.NamedResource]struct {
			Records  iter.Seq2[manifest.NamedResource, manifest.DiscoveryRecord]
			Complete bool
		}{owner: {Records: maps.All(records), Complete: true}}
		c.readHistory()
		assert.Equal(t, len(c.accepted[owner]), 0)
		c.scopes.scopes = &EntryScopes{
			owner: {Support: &store.ReadSet{}, Children: map[manifest.NamedResource]bool{inside: true}},
		}
		c.readHistory()
		assert.Equal(t, len(c.accepted[owner]), 1)
		assert.Diff(t, c.accepted[owner][inside].Productions, []manifest.Production{undeclared})
		assert.Diff(t, records[inside].Productions, []manifest.Production{undeclared, declaredOutside})
	})
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			FS: fstest.MapFS{
				"owner.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "owner", "./payload")),
			},
		},
	)
	changes := detectChanges(t, []string{"owner.yaml"}, []string{"owner.yaml"})
	facts := &solverFacts{
		store:   st,
		changes: changes,
		index:   manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}},
	}
	facts.context.Root = root
	ownerObject := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "payload"}
	st.AddObject(ownerObject)
	facts.index.Records[ownerObject.Named()] = manifest.DiscoveryRecord{File: "owner.yaml"}
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "input"}
	owner := testutil.KustomizationID("apps", "owner")
	current := manifest.Production{Owner: owner, Authored: id, File: "current.yaml"}
	accepted := manifest.Production{Owner: owner, Authored: id, File: "accepted.yaml"}
	facts.index.Records[id] = manifest.DiscoveryRecord{Productions: []manifest.Production{current}}
	c := solverClosure(t, st, facts)
	c.proposal.Request.Changes = changes
	c.accepted = map[manifest.NamedResource]map[manifest.NamedResource]manifest.DiscoveryRecord{
		owner: {id: {Productions: []manifest.Production{accepted}}},
	}
	c.replace = map[manifest.NamedResource]bool{owner: true}

	assert.Diff(t, c.productions(id), []manifest.Production{accepted})
	assert.NoError(t, c.start(t.Context(), func(materializerDemand, manifest.NamedResource) bool { return false }))
	assert.Equal(t, c.states[owner].generation > 1, true)
	assert.Equal(t, c.replace[owner], false)
	assert.Diff(t, c.productions(id), []manifest.Production{current, accepted})
}
