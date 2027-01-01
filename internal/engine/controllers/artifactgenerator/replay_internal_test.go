package artifactgenerator

import (
	"io/fs"
	"testing"
	"testing/fstest"

	sourcewatcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestArtifactGenerator_CheckoutReplay(t *testing.T) {
	t.Parallel()
	st := store.New()
	c := New(st, task.NewBounded(2), cachetest.New(t, "", cache.New))
	fixture := generatorForTest(t, []any{
		map[string]any{"name": "output", "copy": []any{map[string]any{"from": "@repo/file", "to": "@artifact/file"}}},
	})
	st.AddObject(fixture.object, fixture.document)
	repo := (&manifest.GitRepository{Name: "repo", Namespace: "apps"}).Named()
	root := t.TempDir()
	loc, locateErr := gitrepo.Locate(t.Context(), root, "")
	assert.NoError(t, locateErr)
	admit := func(body string) *store.SourceArtifact {
		t.Helper()
		testutil.WriteFile(t, root, "file", body)
		directory, err := gittree.OpenDirectory(t.Context(), loc)
		assert.NoError(t, err)
		st.SetArtifact(repo, directory.Artifact())
		assert.NoError(t, directory.Close())
		return directory.Artifact()
	}
	check := func(want string, acquisitions uint64) {
		t.Helper()
		st.SetWorkTree(manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead}, (&manifest.WorkRecorder{}).Scope())
		runForTest(t, c, fixture.object.Named())
		output, ok := st.GetArtifact(managedArtifact("output", "apps"), store.ArtifactContent).(*store.SourceArtifact)
		assert.FatalIf(t, !ok, "missing output")
		got, err := fs.ReadFile(output.FS, "file")
		assert.NoError(t, err)
		assert.Equal(t, string(got), want)
		var count uint64
		for _, r := range st.WorkSnapshot() {
			count += r.Counts.LocalAcquisitions
		}
		assert.Equal(t, count, acquisitions)
	}
	admit("first")
	check("first", 1)
	check("first", 0)
	authored := admit("second")
	check("second", 1)
	project := func(body string) {
		t.Helper()
		builder := tree.NewBuilder(authored.FS)
		assert.NoError(t, builder.AddImmutableFile("file", []byte(body), 0o644))
		view, err := builder.Build()
		assert.NoError(t, err)
		st.SetArtifact(repo, authored.WithSourceView(&inputprojection.Overlay{Tree: view, Authored: authored}))
	}
	project("projected")
	check("projected", 1)
	check("projected", 0)
	project("reprojected")
	check("reprojected", 1)
	files := fstest.MapFS{"file": {Data: []byte("third")}}
	wrapped, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash, gittree.ViewOptions{
		Mode: gittree.Direct, Location: loc, Current: files,
	})
	assert.NoError(t, err)
	st.SetArtifact(repo, authored.WithSourceView(wrapped))
	check("third", 1)
	files["file"].Data = []byte("fourth")
	check("fourth", 1)
}

func TestArtifactGenerator_RepeatedCopies(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(&sourcewatcherv1.ArtifactGenerator{
		Name: "site", Namespace: "apps",
		Spec: sourcewatcherv1.ArtifactGeneratorSpec{
			PathPattern: "@repo/apps/{app}",
			Sources: []sourcewatcherv1.SourceReference{
				{Alias: "repo", Name: "repo", Kind: manifest.KindGitRepository},
			},
			OutputArtifacts: []sourcewatcherv1.OutputArtifact{{
				Name: "{app}",
				Copy: []sourcewatcherv1.CopyOperation{
					{From: "@repo/apps/{app}/**", To: "@artifact/"},
					{From: "@repo/shared/**", To: "@artifact/", Exclude: []string{"skip"}},
				},
			}},
		},
	})
	for _, tc := range []struct {
		name, content string
		reads         int64
	}{
		{"immutable", "generation", 1},
		{"mutable", "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			files := &observedFS{FS: fstest.MapFS{
				"apps/alpha/site/local": {Data: []byte("alpha")},
				"apps/beta/site/local":  {Data: []byte("beta")},
				"shared/site/file":      {Data: []byte("common")},
				"shared/site/skip":      {Data: []byte("excluded")},
			}}
			st := store.New()
			st.AddObject(parsed.Object, parsed.Document)
			repo := (&manifest.GitRepository{Name: "repo", Namespace: "apps"}).Named()
			st.SetArtifact(repo, &store.SourceArtifact{Kind: repo.Kind, FS: files, Content: tc.content})
			runForTest(t, New(st, task.NewBounded(2), cachetest.New(t, "", cache.New)), parsed.Object.Named())
			assert.Equal(t, files.opens.Load(), tc.reads)
			for _, name := range []string{"alpha", "beta"} {
				output, ok := st.GetArtifact(managedArtifact(name, "apps"), store.ArtifactContent).(*store.SourceArtifact)
				assert.FatalIf(t, !ok, "missing output %s", name)
				paths, err := fs.Glob(output.FS, "site/*")
				assert.NoError(t, err)
				assert.Diff(t, paths, []string{"site/file", "site/local"})
				common, err := fs.ReadFile(output.FS, "site/file")
				assert.NoError(t, err)
				assert.Equal(t, string(common), "common")
				local, err := fs.ReadFile(output.FS, "site/local")
				assert.NoError(t, err)
				assert.Equal(t, string(local), name)
			}
		})
	}
}
