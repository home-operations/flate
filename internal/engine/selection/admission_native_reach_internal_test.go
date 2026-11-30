package selection

import (
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_NativeConstructionReachExpires(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		root NativeRootFacts
		want bool
	}{
		{name: "pending", root: NativeRootFacts{Path: "entry", Entry: true}, want: true},
		{name: "built", root: NativeRootFacts{Path: "entry", Entry: true, Built: true}},
		{name: "selected", root: NativeRootFacts{Path: "entry", Entry: true, Selected: true}},
		{name: "claimed", root: NativeRootFacts{Path: "entry", Entry: true, Index: &manifest.DiscoveryIndex{Claims: map[string][]manifest.NamedResource{"entry/": {{Name: "owner"}}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, frozen := range []bool{false, true} {
				st := store.New()
				root := t.TempDir()
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
				)
				entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
				id := entry.Named()
				session := newSolverSession(
					t,
					st,
					detectChanges(t, []string{"other/child.yaml"}, []string{"other/child.yaml"}),
					Request{Changed: true},
				)
				facts := session.facts.(*solverFacts)
				facts.context.Root, facts.context.Frozen = root, frozen
				facts.context.Roots = []NativeRootFacts{tc.root}
				facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{id: {
					ContentRoots: map[manifest.NamedResource][]string{
						manifest.BootstrapSourceID: {"entry/kustomization.yaml", "other/child.yaml"},
					},
				}}
				c := solverClosure(t, st, facts)
				c.context = facts.context
				c.proposal.Request.Changes = facts.changes
				if frozen {
					c.catalog = session.catalogSnapshot(facts.context.Roots)
				}
				assert.Equal(t, c.affected(id, entry), tc.want)
				assert.Equal(t, len(facts.index.Records[id].ContentRoots[manifest.BootstrapSourceID]), 2)
			}
		})
	}
}

func TestAdmission_NativeConstructionGeneration(t *testing.T) {
	t.Parallel()
	st := store.New()
	facts := &solverFacts{store: st}
	owner := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).Named()
	facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{owner: {
		ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"child.yaml"}},
	}}
	c := solverClosure(t, st, facts)
	for _, built := range []bool{false, true, false} {
		c.context.Roots = []NativeRootFacts{{Path: "entry", Entry: true, Built: built}}
		assert.Equal(t, len(c.contentRecord(owner).ContentRoots) != 0, !built)
		assert.Equal(t, len(c.contentRecord(owner).ContentRoots) != 0, !built)
	}
	c.context.Roots = nil
	assert.Equal(t, len(c.contentRecord(owner).ContentRoots), 1)
}

func TestAdmission_NativeConstructionRequiresGeneratedInput(t *testing.T) {
	t.Parallel()
	file := "entry/imported/kustomization.yaml"
	direct := "entry/kustomization.yaml"
	root := &NativeRootFacts{Path: "entry", GeneratorFiles: []string{direct, file}}
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	for _, tc := range []struct {
		name      string
		requested bool
		owner     manifest.NamedResource
		source    manifest.NamedResource
		file      string
		present   bool
		unchanged bool
		want      bool
	}{
		{name: "required", requested: true, source: manifest.BootstrapSourceID, file: file, want: true},
		{
			name: "owned production", requested: true, source: manifest.BootstrapSourceID, file: file,
			owner: manifest.NamedResource{Kind: manifest.KindKustomization, Name: "producer"},
		},
		{name: "direct package", requested: true, source: manifest.BootstrapSourceID, file: direct, want: true},
		{name: "unrequested", source: manifest.BootstrapSourceID, file: file},
		{name: "unchanged selection", requested: true, source: manifest.BootstrapSourceID, file: file, unchanged: true},
		{name: "available", requested: true, source: manifest.BootstrapSourceID, file: file, present: true},
		{name: "other root", requested: true, source: manifest.BootstrapSourceID, file: "other/kustomization.yaml"},
		{name: "other source", requested: true, source: manifest.NamedResource{Name: "remote"}, file: file},
		{name: "unimported package", requested: true, source: manifest.BootstrapSourceID, file: "entry/unimported/kustomization.yaml"},
		{name: "ordinary YAML", requested: true, source: manifest.BootstrapSourceID, file: "entry/config.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			if tc.present {
				st.AddObject(&manifest.ConfigMap{Name: id.Name, Namespace: id.Namespace})
			}
			facts := &solverFacts{}
			facts.index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{
				id: {File: "other/first.yaml", Productions: []manifest.Production{{
					Owner: tc.owner, Source: tc.source, File: tc.file,
				}}},
			}
			c := solverClosure(t, st, facts)
			c.states[id] = admissionState{requested: tc.requested, role: admissionRole{needed: true, ordinary: true}}
			reader := manifest.NamedResource{Kind: manifest.KindKustomization, Name: "reader"}
			c.states[reader] = admissionState{role: admissionRole{needed: true, selected: true, dirty: !tc.unchanged}}
			assert.Equal(t, c.rootRequired(root), tc.want)
			c.context.Roots = []NativeRootFacts{
				*root, {Path: "optional", Entry: true, Identities: []manifest.NamedResource{reader}},
			}
			c.session.comparisonOnly = true
			c.admitChangedRoots()
			var want []string
			if tc.want {
				want = []string{root.Path}
			}
			assert.Diff(t, c.proposal.Blocked, want)
		})
	}
}
