package loader

import (
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestParsedInputs_OverlayUsesEffectiveMaterial(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const file = "resource.yaml"
	const url = "https://fixture.invalid/${AUTHORED}"
	body := manifesttest.YAML(
		manifesttest.GitRepository("apps", "payload", "https://fixture.invalid/${AUTHORED}"),
	)
	var opens atomic.Int64
	authored := &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: root, Content: "authored",
		FS: parsedReadFS{
			FS:    fstest.MapFS{file: {Data: []byte(body)}},
			reads: map[string]*atomic.Int64{file: &opens},
		},
	}
	builder := tree.NewBuilder(nil)
	assert.NoError(t, builder.AddFile(file, []byte(strings.ReplaceAll(body, "AUTHORED", "PROJECTED")), 0o644))
	projected, err := builder.Build()
	assert.NoError(t, err)
	overlay := authored.WithSourceView(&inputprojection.Overlay{Tree: projected, Authored: authored})
	overlay.Content = "projected"

	l := New(store.New())
	t.Cleanup(l.Close)
	l.documents.setSources(map[string]*store.SourceArtifact{root: authored})
	objects, err := l.documents.fileObjects(t.Context(), filepath.Join(root, file), manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.FatalIf(t, len(objects) != 1 || objects[0].Obj == nil, "expected one authored object, got %v", objects)
	id := objects[0].Obj.Named()
	occurrence := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: root, File: file, Document: objects[0].outcome.Ordinal},
		Identity:    id,
		Authored:    id,
	}
	prior, err := l.projectionFile(t.Context(), authored, file, true)
	assert.NoError(t, err)
	assert.Diff(t, prior.Names, map[string]struct{}{"AUTHORED": {}})

	opens.Store(0)
	child, err := l.OccurrenceObject(t.Context(), &occurrence, authored)
	assert.NoError(t, err)
	assert.FatalIf(t, child.Obj == nil, "expected cached authored object")
	assert.Equal(t, child.Obj.Named(), id)
	assert.Equal(t, opens.Load(), int64(0))
	child, err = l.OccurrenceObject(t.Context(), &occurrence, overlay)
	assert.NoError(t, err)
	assert.FatalIf(t, child.Obj == nil, "expected reread authored object")
	assert.Equal(t, child.Obj.(*manifest.GitRepository).URL, url)
	assert.Equal(t, opens.Load(), int64(1))

	projection, err := l.projectionFile(t.Context(), overlay, file, true)
	assert.NoError(t, err)
	assert.Diff(t, projection.Names, map[string]struct{}{"PROJECTED": {}})
	again, err := l.projectionFile(t.Context(), authored, file, true)
	assert.NoError(t, err)
	assert.Equal(t, again, prior)

	l.documents.parsed = l.ParsedInputs()
	l.documents.setSources(map[string]*store.SourceArtifact{root: overlay})
	opens.Store(0)
	projection, err = l.projectionFile(t.Context(), overlay, file, true)
	assert.NoError(t, err)
	assert.Diff(t, projection.Names, map[string]struct{}{"PROJECTED": {}})
	again, err = l.projectionFile(t.Context(), authored, file, true)
	assert.NoError(t, err)
	assert.Equal(t, again, prior)
	assert.Equal(t, opens.Load(), int64(0))
}

func TestInputCache_RestoreUsesAuthoredMaterial(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const file = "object.yaml"
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	persistent := owner.CanPersistRenders()
	t.Logf("render persistence enabled=%t", persistent)
	files := fstest.MapFS{
		file: manifesttest.ManifestFile(manifesttest.ConfigMap("", "object", nil)),
	}
	planning := cachedFixtureLoader(t, root, files, owner)
	t.Cleanup(planning.Close)
	assert.NoError(t, planning.PersistInputs(t.Context()))
	prepared := planning.ParsedInputs()
	authored := planning.documents.artifacts[root]
	revised := *authored
	revised.Revision = "different-revision"
	overlay := authored.WithSourceView(&inputprojection.Overlay{Authored: &revised})
	assert.Equal(t, prepared.Matches(authored), true)
	assert.Equal(t, prepared.Matches(overlay), false)

	l := New(store.New())
	t.Cleanup(l.Close)
	l.Options.Cache, l.Options.ParsedInputs = owner, prepared
	l.documents.compact, l.documents.parsed = true, prepared
	l.documents.setSources(map[string]*store.SourceArtifact{root: overlay})
	absolute := filepath.Join(root, file)
	l.documents.restore(absolute)
	assert.Equal(t, l.documents.cache[absolute].parsed == nil, true)

	before := planning.inputCaches[root]
	if persistent {
		assert.FatalIf(t, before == nil, "expected cached inputs before revision changed")
		l.inputCaches = map[string]*inputCache{root: before}
	}
	assert.NoError(t, l.restoreCachedInputs(t.Context()))
	after := l.inputCaches[root]
	if persistent {
		assert.FatalIf(t, after == nil, "expected cached inputs after revision changed")
		assert.Equal(t, after == before, false)
		assert.Equal(t, after.input, &revised)
		assert.Equal(t, l.documents.cache[absolute].deferred != nil, true)
	} else {
		assert.Equal(t, after == nil, true)
	}
}

func TestParsedInputs_SharesUnchangedDocuments(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"one.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "one", nil)),
			"two.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "two", nil)),
		}},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	first := l.ParsedInputs()
	assert.Equal(t, len(l.facts.sources[root].loads.values), 0)
	assert.Equal(t, len(l.facts.sources[root].walks.values), 0)
	second := l.ParsedInputs()
	assert.Equal(t, len(second.sources[root].documents), 0)
	source := second.sources[root]
	file := filepath.Join(root, "one.yaml")
	cached := l.documents.cache[file]
	cached.plugins = new([]pluginInputs)
	l.documents.cache[file] = cached
	third := l.ParsedInputs()
	updated := third.sources[root].documents[file]
	assert.Equal(t, updated != nil, true)
	assert.Equal(t, &updated.objects[0] == &source.lookup(file).objects[0], true)
	assert.Equal(t, source.lookup(file).plugins == nil, true)
	for file, doc := range first.sources[root].documents {
		assert.Equal(t, source.lookup(file) == doc, true)
	}
	replay := New(st)
	replay.SourceRoot, replay.Options.ParsedInputs = root, second
	_, err = replay.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	occurrences, err := replay.Occurrences(t.Context(), root, "")
	assert.NoError(t, err)
	assert.Equal(t, len(occurrences), 2)
}

func TestParsedInputs_LoadInvalidatesOnlyNewScopeFacts(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"apps/nested/object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("default", "first", nil)),
		"other/object.yaml":       manifesttest.ManifestFile(manifesttest.ConfigMap("default", "second", nil)),
	}
	planning := cachedFixtureLoader(t, root, files, nil)
	defer planning.Close()
	_, err := planning.Load(t.Context(), filepath.Join(root, "apps", "nested"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, planning.documents.artifacts[root])
	l := New(st)
	t.Cleanup(l.Close)
	l.SourceRoot, l.Options.ParsedInputs = root, planning.ParsedInputs()
	configureSelection(t, l, selection.Request{Changed: true})
	_, err = l.Load(t.Context(), filepath.Join(root, "apps"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, l.scopes.complete, true)
	_, err = l.Load(t.Context(), filepath.Join(root, "apps", "nested"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.Equal(t, l.scopes.complete, true)
	_, err = l.Load(t.Context(), filepath.Join(root, "other"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.Equal(t, l.scopes.complete, false)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, l.scopes.complete, true)
	_, known := l.Index.Lookup(
		manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "default", Name: "second"},
	)
	assert.Equal(t, known, true)
}

func TestParsedInputs_FactSnapshotIsolation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"left/object.yaml":  manifesttest.ManifestFile(manifesttest.ConfigMap("", "left", nil)),
		"right/object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "right", nil)),
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	t.Cleanup(l.Close)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	left, right := filepath.Join(root, "left"), filepath.Join(root, "right")
	_, err := l.Load(t.Context(), left, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	first := l.ParsedInputs()
	_, err = l.Load(t.Context(), right, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	second := l.ParsedInputs()
	before, after := first.sources[root], second.sources[root]
	leftFile := filepath.Join(left, "object.yaml")
	rightFile := filepath.Join(right, "object.yaml")
	assert.Equal(t, before.lookup(leftFile).declarations.Complete, true)
	assert.Equal(t, before.lookup(rightFile) == nil, true)
	assert.Equal(t, after.lookup(leftFile).declarations == before.lookup(leftFile).declarations, true)
	assert.Equal(t, after.lookup(rightFile).declarations.Complete, true)
	_, existed := before.load(loadContext{path: right})
	assert.Equal(t, existed, false)
	for _, path := range []string{left, right} {
		load, known := after.load(loadContext{path: path})
		assert.Equal(t, known, true)
		assert.Equal(t, load.complete, true)
	}
}
