package selection

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_NativeConstructionReachExpires(t *testing.T) {
	t.Parallel()
	const component = "components/alerts/provider.yaml"
	owner := []manifest.NamedResource{{Name: "owner"}}
	for _, tc := range []struct {
		name              string
		root              NativeRootFacts
		changed           string
		shared            bool
		native, generated bool
	}{
		{name: "pending", root: NativeRootFacts{Path: "apps/network"}, changed: component, native: true, generated: true},
		{name: "built", root: NativeRootFacts{Path: "apps/network", Built: true}, changed: component, generated: true},
		{name: "selected", root: NativeRootFacts{Path: "apps/network", Selected: true}, changed: component, generated: true},
		{
			name: "claimed", changed: component, generated: true,
			root: NativeRootFacts{Path: "apps/network", Owners: owner, Index: &manifest.DiscoveryIndex{
				Claims: map[string][]manifest.NamedResource{"apps/network/": owner},
			}},
		},
		{
			name: "input shared with an application", root: NativeRootFacts{Path: "apps/network"}, changed: component,
			shared: true, native: true, generated: true,
		},
		{name: "unread file", root: NativeRootFacts{Path: "apps/network"}, changed: "components/other/provider.yaml"},
		{name: "package outside path", root: NativeRootFacts{Path: "other/network"}, changed: component, native: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			native := manifest.NewEntryKustomization(manifest.BootstrapSourceID, tc.root.Path, manifest.NamedResource{})
			inputs := []string{tc.root.Path + "/kustomization.yaml", component}
			for _, mode := range []struct{ generated, frozen bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
				st := store.New()
				root := t.TempDir()
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
				)
				reader, want, entryPath := native, tc.native, ""
				if mode.generated {
					reader = &manifest.Kustomization{Name: "flux-system", Namespace: "flux-system", Path: "./apps"}
					reader.SourceRef.Kind, reader.SourceRef.Name = manifest.KindGitRepository, "flux-system"
					st.AddObject(reader)
					want, entryPath = tc.generated, filepath.Join(root, "apps")
				}
				index := manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					native.Named(): {
						ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: inputs},
					},
				}}
				if tc.shared {
					app := &manifest.Kustomization{Name: "echo", Namespace: "network", Path: "./apps/network/echo/app"}
					app.SourceRef.Kind, app.SourceRef.Name = manifest.KindGitRepository, "flux-system"
					app.SourceRef.Namespace = "flux-system"
					index.Records[app.Named()] = manifest.DiscoveryRecord{Declaration: app}
					index.Claims = map[string][]manifest.NamedResource{"components/alerts/": {app.Named()}}
				}
				changes := detectChanges(t, []string{tc.changed}, []string{tc.changed})
				session := newSolverSession(t, st, changes, Request{Changed: true})
				facts := session.facts.(*solverFacts)
				facts.context.Root, facts.context.Frozen = root, mode.frozen
				facts.context.EntryPath, facts.context.PlainEntry = entryPath, mode.generated
				facts.context.Roots = []NativeRootFacts{tc.root}
				facts.context.Roots[0].Entry = !mode.generated
				facts.index = index
				c := solverClosure(t, st, facts)
				c.context = facts.context
				c.proposal.Request.Changes = facts.changes
				if mode.frozen {
					c.catalog = session.catalogSnapshot(facts.context.Roots)
				}
				// Only a generated root reaches the native package through the entry comparison.
				assert.Equal(t, c.compareEntry(manifest.NamedResource{}, nil).literal, mode.generated && want)
				assert.Equal(t, c.affected(reader.Named(), reader), want)
				assert.Equal(t, len(facts.index.Records[native.Named()].ContentRoots[manifest.BootstrapSourceID]), 2)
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
