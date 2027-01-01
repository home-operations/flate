package loader

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDeclarationLocation_LoaderMount(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want bool
	}{
		{name: "current mount", want: true},
		{name: "different mount with the same coordinates"},
		{name: "configured checkout", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			mounted := &store.SourceArtifact{LocalPath: root, Provider: store.ProviderInput, FS: fstest.MapFS{}}
			other := *mounted
			other.Provider = store.ProviderAlias
			st := store.New()
			l := New(st)
			l.SourceRoot = root
			l.documents.artifacts = map[string]*store.SourceArtifact{root: mounted}

			source := manifest.BootstrapSourceID
			switch tc.name {
			case "current mount":
				st.SetArtifact(source, mounted)
			case "configured checkout":
				l.Options.ConfiguredInput = mounted
				st.SetArtifact(source, &other)
			default:
				source = (&manifest.GitRepository{Name: "other", Namespace: "apps"}).Named()
				st.SetArtifact(source, &other)
			}

			factory := &manifest.ResourceSet{Name: "factory", Namespace: "apps"}
			owner, child := factory.Named(), testutil.KustomizationID("apps", "child")
			parent := manifest.DiscoveryRecord{
				Path: filepath.Join(root, "factory.yaml"), File: "factory.yaml", Authored: owner,
			}
			occurrence := authoredOccurrence{
				Declaration: occurrenceID{Source: root, File: parent.File},
				Identity:    owner, Authored: owner, object: factory,
				source: source,
			}
			l.locations = map[manifest.NamedResource]authoredOccurrence{owner: occurrence}
			l.Index.Records[owner] = parent
			l.Index.Records[child] = manifest.DiscoveryRecord{Parent: owner, Productions: []manifest.Production{{
				Owner: owner, Declaration: owner, Source: source,
			}}}
			l.roots.set(owner, &rootEvidence{
				identity: owner, occurrence: occurrence, record: selection.RootRecordFrom(&parent),
				scope: selection.RootScopeFacts{Initial: true, NamespaceEligible: true},
			})
			facts, known := l.Occurrence(owner)
			assert.Equal(t, known, true)
			assert.Equal(t, facts.Source, source)
			assert.Equal(t, facts.Mounted, mounted)
			record, _ := l.Index.Lookup(child)
			assert.Equal(t, l.declarationLocated(child, &record), tc.want)

			var reads store.ReadSet
			reads.Init(st, child, nil)
			defer reads.Retire()
			location := selection.DeclarationLocation{
				Index: l.Index, Objects: &reads, Initial: true, ConfiguredInput: l.Options.ConfiguredInput,
				Root: func(id manifest.NamedResource) selection.RootEvidence { return l.RootEvidence(id, &reads) },
				Productions: func(id manifest.NamedResource) []manifest.Production {
					return reads.Productions(id, l.Index)
				},
			}
			assert.Equal(t, location.Located(child), tc.want)
			assert.Equal(t, reads.Valid(), true)

			catalog := l.DetachCatalog()
			defer catalog.Close()
			l.Close()
			assert.Equal(t, catalog.RootEvidence(owner, nil).Occurrence.Mounted, mounted)
		})
	}
}
