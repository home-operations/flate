package loader

import (
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/filtertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSourceFacts_CheckoutProvider(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, source string
		provider     store.SourceProvider
		extent       store.SourceExtent
		checkout     bool
	}{
		{name: "fleet checkout", source: "fleet", provider: store.ProviderAlias, checkout: true},
		{name: "flux-system checkout", source: "flux-system", provider: store.ProviderAlias, checkout: true},
		{name: "flux-system external", source: "flux-system", provider: store.ProviderFetch},
		{name: "flux-system composed", source: "flux-system", provider: store.ProviderInput, extent: store.ExtentComposed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			source := &manifest.GitRepository{
				Name: tc.source, Namespace: "flux-system", URL: "https://fixture.invalid/source",
			}
			id := source.Named()
			st.AddObject(source)
			st.SetArtifact(id, &store.SourceArtifact{
				Provider: tc.provider, Extent: tc.extent, LocalPath: root, LocalRoot: root, FS: fstest.MapFS{},
			})
			l := New(st)
			l.SourceRoot = root
			l.Options.Changes = detectChanges(t, []string{"apps/changed.yaml"}, []string{"apps/changed.yaml"})
			l.SourceProvider = func(source manifest.NamedResource, reads *store.ReadSet, index *manifest.DiscoveryIndex) store.SourceProvider {
				assert.Equal(t, source, id)
				assert.Equal(t, index, l.Index)
				return reads.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact).Provider
			}
			var reads store.ReadSet
			reads.Init(st, manifest.NamedResource{}, nil)
			defer reads.Retire()
			facts := l.SourceFacts(id, &reads)
			assert.Equal(t, facts.Paired, false)
			assert.Equal(t, facts.External, tc.provider == store.ProviderFetch)
			if tc.checkout {
				assert.Equal(t, facts.Delta, l.Options.Changes)
				assert.Diff(t, facts.Files, []selection.SourceFile{
					{Path: "apps/changed.yaml", Indexed: "apps/changed.yaml"},
				})
			} else {
				assert.Equal(t, facts.Delta, (*change.Set)(nil))
				assert.Equal(t, len(facts.Files), 0)
			}
		})
	}
}

func TestSourceFacts_SuppliedCheckoutComparison(t *testing.T) {
	t.Parallel()
	st := store.New()
	l := New(st)
	l.SourceRoot = t.TempDir()
	l.Options.Changes = detectChanges(t, []string{"changed.yaml"}, []string{"changed.yaml"})
	checkoutProvider := filtertest.CheckoutProvider(st, l.SourceProvider)
	l.SourceProvider = checkoutProvider
	var reads store.ReadSet
	reads.Init(st, manifest.NamedResource{}, nil)
	defer reads.Retire()

	facts := l.SourceFacts(manifest.BootstrapSourceID, &reads)
	assert.Equal(t, facts.Input, (*store.SourceArtifact)(nil))
	assert.Equal(t, facts.Path, "")
	assert.Equal(t, facts.Delta, l.Options.Changes)
	assert.Diff(t, facts.Files, []selection.SourceFile{{Path: "changed.yaml", Indexed: "changed.yaml"}})

	l.SourceProvider = func(
		manifest.NamedResource, *store.ReadSet, *manifest.DiscoveryIndex,
	) store.SourceProvider {
		return store.ProviderGenerator
	}
	facts = l.SourceFacts(manifest.BootstrapSourceID, &reads)
	assert.Equal(t, facts.Path, "")
	assert.Equal(t, facts.External, false)
	assert.Equal(t, facts.PendingGeneration, true)
	assert.Equal(t, facts.Delta, (*change.Set)(nil))
	assert.Equal(t, len(facts.Files), 0)

	l.SourceProvider = checkoutProvider
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{Provider: store.ProviderInput})
	facts = l.SourceFacts(manifest.BootstrapSourceID, nil)
	assert.Equal(t, facts.Path, "")
	assert.Equal(t, facts.Delta, l.Options.Changes)
	assert.Diff(t, facts.Files, []selection.SourceFile{{Path: "changed.yaml", Indexed: "changed.yaml"}})
}

func TestParsedInputs_CheckoutAlias(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		separate, composed bool
		reads              int64
	}{
		{name: "shared", reads: 1},
		{name: "different view", separate: true, reads: 2},
		{name: "composed", composed: true, reads: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const name = "work.yaml"
			var reads atomic.Int64
			source := func(path string) *gittree.FS {
				t.Helper()
				obj := manifesttest.Kustomization("apps", "${VALUE}", path)
				files := fstest.MapFS{name: {Data: []byte(manifesttest.YAML(obj))}}
				view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash, gittree.ViewOptions{
					Mode:    gittree.Direct,
					Current: parsedReadFS{FS: files, reads: map[string]*atomic.Int64{name: &reads}},
				})
				assert.NoError(t, err)
				return view
			}
			root, alias := t.TempDir(), t.TempDir()
			view := source("./${VALUE}")
			checkout := &store.SourceArtifact{Provider: store.ProviderInput, FS: view, LocalPath: root}
			mapped := &store.SourceArtifact{Provider: store.ProviderAlias, FS: view, LocalPath: alias, LocalRoot: root}
			if tc.separate {
				mapped.FS = source("./other/${VALUE}")
			}
			if tc.composed {
				mapped.Extent = store.ExtentComposed
			}
			l := New(store.New())
			defer l.Close()
			l.SourceRoot = root
			l.scopes = &scopeConstruction{}
			l.documents.compact, l.documents.bootstrap = true, root
			l.documents.setSources(map[string]*store.SourceArtifact{root: checkout, alias: mapped})
			reads.Store(0)
			resolution := substitutionResolution{loader: l}
			for _, mount := range []struct{ dir, value string }{{root, "first"}, {alias, "second"}} {
				owner := &manifest.Kustomization{Name: mount.value, Namespace: "apps"}
				owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": mount.value}}
				l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
				file := filepath.Join(mount.dir, name)
				_, err := l.loadFile(t.Context(), file, &l.documents)
				assert.NoError(t, err)
				visit := graphVisit{
					file: file, owner: owner.Named(), source: manifest.BootstrapSourceID, readable: true,
				}
				assert.NoError(t, resolution.resolveVisit(t.Context(), &visit))
			}
			assert.Equal(t, len(resolution.contextual), 2)
			for id, projected := range resolution.contextual {
				path := "./" + id.owner.Name
				if tc.separate && id.owner.Name == "second" {
					path = "./other/second"
				}
				assert.Equal(t, projected.Identity.Name, id.owner.Name)
				assert.Equal(t, projected.path, path)
			}
			assert.Equal(t, reads.Load(), tc.reads)
		})
	}
}
