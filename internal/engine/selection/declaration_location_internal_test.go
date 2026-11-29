package selection

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ProjectedDeclarationReach(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "index-only", want: true},
		{name: "prepared producer", want: true},
		{name: "unanchored"},
		{name: "unrelated contributor"},
		{name: "different mount"},
		{name: "discontinuous source"},
		{name: "wrong declaration"},
		{name: "outside index"},
		{name: "excluded namespace"},
		{name: "terminal producer"},
		{name: "stale producer"},
		{name: "inactive producer"},
		{name: "cycle"},
		{name: "outside entry scope"},
		{name: "declaration outside entry scope"},
		{name: "declaration inside entry scope", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			facts, child := projectedDeclarationFixture(t)
			parent := facts.index.Records[child].Parent
			root := facts.index.Records[parent].Productions[0].Owner
			rootFacts, parentFacts := facts.roots[root], facts.roots[parent]
			switch tc.name {
			case "prepared producer":
				record := facts.index.Records[parent]
				record.Path, record.Builder, record.BuilderOwner = "", "kustomization.yaml", root
				record.Productions[0].Path = ""
				facts.index.Records[parent] = record
				parentFacts.Record = RootRecordFrom(&record)
				parentFacts.Occurrence = OccurrenceFacts{}
			case "unanchored":
				rootFacts.Scope.Initial = false
			case "unrelated contributor":
				rootFacts.Scope.Initial = false
				other := (&manifest.ResourceSet{Name: "other", Namespace: "apps"}).Named()
				otherPath := filepath.Join(rootFacts.Occurrence.Declaration.Source, "other.yaml")
				otherRecord := manifest.DiscoveryRecord{Path: otherPath, File: "other.yaml", Authored: other}
				otherRoot := facts.roots[root]
				otherRoot.Identity, otherRoot.Record = other, RootRecordFrom(&otherRecord)
				otherRoot.StaticRecord = &otherRoot.Record
				otherRoot.Occurrence.Declaration.File = otherRecord.File
				facts.roots[other], facts.index.Records[other] = otherRoot, otherRecord
				record := facts.index.Records[child]
				record.Productions = append(record.Productions, manifest.Production{
					Owner: other, Declaration: other, Source: manifest.BootstrapSourceID,
				})
				facts.index.Records[child] = record
			case "different mount":
				source := (&manifest.GitRepository{Name: "other", Namespace: "apps"}).Named()
				otherMount := *parentFacts.Occurrence.Mounted
				facts.store.SetArtifact(source, &otherMount)
				for _, id := range []manifest.NamedResource{child, parent} {
					facts.index.Records[id].Productions[0].Source = source
				}
			case "discontinuous source":
				source := (&manifest.GitRepository{Name: "other", Namespace: "apps"}).Named()
				facts.store.SetArtifact(source, parentFacts.Occurrence.Mounted)
				facts.index.Records[parent].Productions[0].Source = source
			case "wrong declaration":
				facts.index.Records[child].Productions[0].Declaration = root
			case "outside index":
				assertUnindexedProduction(t, facts, child)
				return
			case "excluded namespace":
				parentFacts.Scope.NamespaceEligible = false
			case "terminal producer":
				parentFacts.Scope.Terminal = true
			case "stale producer":
				parentFacts.Stale = true
			case "inactive producer":
				parentFacts.Scope.Eligibility = RootInactive
			case "cycle":
				rootFacts.Scope.Initial = false
				record := facts.index.Records[root]
				record.Productions = []manifest.Production{{
					Owner: parent, Source: manifest.BootstrapSourceID, Path: record.Path, File: record.File,
				}}
				facts.index.Records[root] = record
			case "outside entry scope":
				rootFacts.EntryScope = &EntryScope{}
			case "declaration outside entry scope", "declaration inside entry scope":
				parentFacts.EntryScope = &EntryScope{
					Children: map[manifest.NamedResource]bool{child: true, parent: tc.want},
					Support:  &store.ReadSet{},
				}
			}
			facts.roots[root], facts.roots[parent] = rootFacts, parentFacts
			assertDeclarationReach(t, facts, child, tc.want)
		})
	}
}

func assertUnindexedProduction(t *testing.T, facts *solverFacts, child manifest.NamedResource) {
	t.Helper()
	var reads store.ReadSet
	reads.Init(facts.store, child, nil)
	defer reads.Retire()
	location := DeclarationLocation{
		Index: &facts.index, Objects: &reads, Initial: true,
		Root: func(id manifest.NamedResource) RootEvidence { return facts.roots[id] },
		Productions: func(id manifest.NamedResource) []manifest.Production {
			productions := facts.index.Records[id].Productions
			if id == child {
				production := productions[0]
				production.File = "unindexed.yaml"
				return []manifest.Production{production}
			}
			return productions
		},
	}
	assert.Equal(t, location.Located(child), false)
	assert.Equal(t, reads.Valid(), true)
}

func TestAdmission_ProjectedDeclarationRemoval(t *testing.T) {
	t.Parallel()
	for _, side := range []string{"base", "head"} {
		t.Run(side, func(t *testing.T) {
			t.Parallel()
			facts, child := projectedDeclarationFixture(t)
			st := facts.store
			parent := facts.index.Records[child].Parent
			st.SetDiscoveryIndex(&facts.index)
			if side == "head" {
				st.AddObject(&manifest.ResourceSet{Name: parent.Name, Namespace: parent.Namespace})
				var reads store.ReadSet
				reads.Init(st, parent, nil)
				defer reads.Retire()
				output := &store.Emission{Complete: true}
				reads.Bind(output)
				st.RecordEmitted(parent, output, nil)
			}
			assertDeclarationReach(t, facts, child, side == "base")
		})
	}
}

func projectedDeclarationFixture(t *testing.T) (*solverFacts, manifest.NamedResource) {
	t.Helper()
	st := store.New()
	source := manifest.BootstrapSourceID
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}}
	st.SetArtifact(source, input)
	root := (&manifest.Kustomization{Name: "entry", Namespace: "apps"}).Named()
	parent := (&manifest.ResourceSet{Name: "factory", Namespace: "apps"}).Named()
	child := (&manifest.Kustomization{Name: "app", Namespace: "apps"}).Named()
	rootPath, parentPath := filepath.Join(input.LocalPath, "entry.yaml"), filepath.Join(input.LocalPath, "factory.yaml")
	facts := &solverFacts{
		store: st,
		index: manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			root: {Path: rootPath, File: "entry.yaml", Authored: root},
			parent: {Path: parentPath, File: "factory.yaml", Authored: parent, Productions: []manifest.Production{{
				Owner: root, Source: source, Path: parentPath, File: "factory.yaml", Authored: parent,
			}}},
			child: {File: "factory.yaml", Parent: parent, Productions: []manifest.Production{{
				Owner: parent, Declaration: parent, Source: source,
			}}},
		}},
		roots: map[manifest.NamedResource]RootEvidence{
			root: {
				Identity: root, Record: RootRecord{Path: rootPath, Authored: root},
				StaticRecord: &RootRecord{Path: rootPath, Authored: root},
				Scope:        RootScopeFacts{Initial: true, NamespaceEligible: true},
				Occurrence: OccurrenceFacts{
					Declaration: OccurrenceID{Source: input.LocalPath, File: "entry.yaml"}, Mounted: input,
				},
			},
			parent: {
				Identity: parent, Record: RootRecord{Path: parentPath, Authored: parent},
				Scope: RootScopeFacts{
					NamespaceEligible: true, Owners: []RootOwnerFacts{{Identity: root, Indexed: true, Initial: true}},
				},
				Occurrence: OccurrenceFacts{
					Declaration: OccurrenceID{Source: input.LocalPath, File: "factory.yaml"}, Mounted: input,
				},
			},
		},
	}
	return facts, child
}

func assertDeclarationReach(
	t *testing.T, facts *solverFacts, child manifest.NamedResource, want bool,
) {
	t.Helper()
	c := solverClosure(t, facts.store, facts)
	var reads store.ReadSet
	reads.Init(facts.store, child, nil)
	defer reads.Retire()
	c.objects, c.proposal.reads = &reads, &reads
	assert.Equal(t, c.declarationLocated(child), want)
	assert.Equal(t, reads.GetObject(child), nil)
	assert.Equal(t, reads.Valid(), true)
}
