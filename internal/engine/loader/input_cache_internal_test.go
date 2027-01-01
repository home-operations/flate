package loader

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil"

	appsv1 "k8s.io/api/apps/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestInputPass_SharesOnlyMatchingAliasReads(t *testing.T) {
	t.Parallel()
	files := fstest.MapFS{
		"a": {Data: []byte("first")},
		"b": {Data: []byte("second")},
	}
	var reads atomic.Int64
	input := parsedReadFS{FS: files, reads: map[string]*atomic.Int64{"a": &reads, "b": &reads}}
	view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Direct, Current: input})
	assert.NoError(t, err)
	pass := newInputPass(2)
	observe := func(requested []string) map[string]string {
		t.Helper()
		current, observeErr := pass.observe(t.Context(), view, requested)
		assert.NoError(t, observeErr)
		return current.Files
	}
	before := observe(nil)
	assert.Equal(t, len(before), 2)
	assert.Diff(t, observe(nil), before)
	assert.Equal(t, reads.Load(), int64(2))
	assert.Equal(t, len(observe([]string{})), 0)

	files["a"].Data = []byte("changed")
	pass = newInputPass(2)
	after := observe([]string{"b", "a"})
	assert.Equal(t, after["a"] != before["a"], true)
	assert.Diff(t, observe([]string{"a", "b"}), after)
	assert.Equal(t, reads.Load(), int64(4))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = pass.observe(ctx, view, []string{"a", "b"})
	assert.Equal(t, errors.Is(err, context.Canceled), true)
	assert.Diff(t, observe([]string{"a"}), map[string]string{"a": after["a"]})
	assert.Diff(t, observe([]string{"b"}), map[string]string{"b": after["b"]})
	assert.Equal(t, reads.Load(), int64(6))
}

func TestInputCache_ParsesOnlyEditedFile(t *testing.T) {
	t.Parallel()
	for _, count := range []int{32, 128} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			t.Parallel()
			persistent := cache.RenderPersistenceDisabledReason() == ""
			root, backing := t.TempDir(), t.TempDir()
			files := fstest.MapFS{}
			reads := map[string]*atomic.Int64{}
			for i := range count {
				name := fmt.Sprintf("cm-%03d.yaml", i)
				files[name] = &fstest.MapFile{
					Data: []byte(
						manifesttest.YAML(
							manifesttest.ConfigMap("", "cm-"+fmt.Sprintf("%03d", i), map[string]string{"value": "red"}),
						),
					),
				}
				reads[name] = new(atomic.Int64)
			}
			files["empty.yaml"] = &fstest.MapFile{}
			files["workload.yaml"] = &fstest.MapFile{
				Data: []byte(manifesttest.YAML(&appsv1.Deployment{Name: "work"})),
			}
			reads["empty.yaml"], reads["workload.yaml"] = new(atomic.Int64), new(atomic.Int64)
			fixture := inputCacheFixture{root: root, backing: backing, files: files, reads: reads}

			fixture.run(t, count+2, persistent)
			fixture.run(t, 0, persistent)
			files["cm-000.yaml"] = manifesttest.ManifestFile(
				manifesttest.ConfigMap("", "cm-000", map[string]string{"value": "blue"}),
			)
			fixture.run(t, 1, persistent)
		})
	}
}

type inputCacheFixture struct {
	root, backing string
	files         fstest.MapFS
	reads         map[string]*atomic.Int64
}

//nolint:gocognit // The owner lifetime MUST cover restored inputs, source reads, projections, and publication in both modes.
func (f *inputCacheFixture) run(t *testing.T, want int, persistent bool) {
	t.Helper()
	count := len(f.files)
	warm := want != count
	wantRestored := want == 0 && persistent
	wantUncached := want == 0 && !persistent
	wantReads := want
	if !persistent {
		wantReads = count
	}
	owner, err := cache.New(t.Context(), f.backing)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	view, _, err := gittree.New(
		t.Context(),
		nil,
		plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Direct, Current: parsedReadFS{FS: f.files, reads: f.reads}},
	)
	assert.NoError(t, err)
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: f.root, FS: view},
	)
	l := New(st)
	defer l.Close()
	l.SourceRoot, l.Options.Cache = f.root, owner
	l.Options.Changes, err = change.Qualify(
		t.Context(),
		detectChanges(t, []string{"cm-000.yaml"}, []string{"cm-000.yaml"}),
		change.SourcePair{Stores: [2]*store.Store{store.New(), store.New()}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	configureSelection(t, l, selection.Request{Changed: true})
	l.documents.compact = true
	l.mountSources()
	assert.NoError(t, l.restoreCachedInputs(t.Context()))
	if wantRestored {
		for name := range f.files {
			doc := l.documents.cache[filepath.Join(f.root, name)]
			assert.Equal(t, doc.deferred != nil, true)
			assert.Equal(t, len(doc.objects), 0)
		}
		source := l.sourceFacts(f.root)
		key := loadContext{path: f.root}
		pending, known, _ := source.loads.get(key)
		assert.Equal(t, known, true)
		assert.Equal(t, pending.cached != nil, true)
		assert.Equal(t, len(pending.files), 0)
		load, _ := source.load(key)
		assert.Equal(t, load.complete, true)
		assert.Equal(t, len(load.files), count)
		again, _ := source.load(key)
		assert.Equal(t, &load.files[0] == &again.files[0], true)
	}
	if wantUncached {
		for name := range f.files {
			_, known := l.documents.cache[filepath.Join(f.root, name)]
			assert.Equal(t, known, false)
		}
		source := l.sourceFacts(f.root)
		_, known, _ := source.loads.get(loadContext{path: f.root})
		assert.Equal(t, known, false)
	}
	for _, read := range f.reads {
		read.Store(0)
	}
	_, err = l.Load(t.Context(), f.root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	parsed := 0
	for name, read := range f.reads {
		if read.Load() == 0 {
			continue
		}
		parsed++
		if warm && persistent {
			assert.Equal(t, name, "cm-000.yaml")
		}
	}
	assert.Equal(t, parsed, wantReads)
	assert.Equal(t, len(l.Index.Records), count-2)
	assert.NoError(t, l.FinalizeIndex(t.Context(), f.root, false))
	declarations := l.Index.Declarations[manifest.BootstrapSourceID]
	assert.Equal(t, declarations["empty.yaml"].Present, true)
	assert.Equal(t, declarations["empty.yaml"].Complete, true)
	assert.Equal(t, len(declarations["empty.yaml"].Objects), 0)
	assert.Equal(t, declarations["workload.yaml"].Complete, true)
	assert.Equal(t, len(declarations["workload.yaml"].Objects), 1)
	if warm {
		occurrence, known := l.Occurrence(manifest.NamedResource{Kind: "ConfigMap", Name: "cm-000"})
		assert.Equal(t, known, true)
		child, err := l.OccurrenceObject(t.Context(), &occurrence, nil)
		assert.NoError(t, err)
		value := "blue"
		if want == 0 {
			value = "red"
		}
		assert.Equal(t, child.Doc["data"].(map[string]any)["value"], any(value))
	}
	for _, read := range f.reads {
		read.Store(0)
	}
	input := l.documents.artifacts[f.root]
	for name := range f.files {
		projection, err := l.projectionFile(t.Context(), input, name, true)
		assert.NoError(t, err)
		assert.FatalIf(t, projection == nil || !projection.Known, "unknown projection for %s", name)
		assert.Diff(t, projection.Names, map[string]struct{}{})
	}
	projected := 0
	for _, read := range f.reads {
		if read.Load() != 0 {
			projected++
		}
	}
	assert.Equal(t, projected, wantReads)
	assert.NoError(t, l.PersistInputs(t.Context()))
	if warm {
		restored := l.documents.cache[filepath.Join(f.root, "cm-001.yaml")]
		assert.Equal(t, len(restored.objects), 1)
	}
}

func TestInputCache_AdmittedMembership(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	files := fstest.MapFS{"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "object", nil))}
	open := func() *gittree.FS {
		t.Helper()
		view, _, openErr := gittree.New(t.Context(), nil, plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Source, Current: files})
		assert.NoError(t, openErr)
		return view
	}
	load := func(view *gittree.FS, names ...string) {
		t.Helper()
		st := store.New()
		st.SetArtifact(manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view})
		l := New(st)
		defer l.Close()
		l.SourceRoot, l.Options.Cache = root, owner
		configureSelection(t, l, selection.Request{Changed: true})
		_, loadErr := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, loadErr)
		assert.Equal(t, len(l.Index.Records), len(names))
		for _, name := range names {
			_, found := l.Index.Records[manifest.NamedResource{Kind: "ConfigMap", Namespace: "apps", Name: name}]
			assert.Equal(t, found, true)
		}
		assert.NoError(t, l.PersistInputs(t.Context()))
	}
	load(open(), "object")
	admitted := open()
	files["added.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "added", nil))
	load(admitted, "object")
	load(open(), "object", "added")
}

func TestInputCache_RejectsChangedPublication(t *testing.T) {
	t.Parallel()
	reason := cache.RenderPersistenceDisabledReason()
	t.Logf("render persistence reason=%q backing=disk", reason)
	for _, tc := range []struct {
		name        string
		mode        gittree.ViewMode
		builderOnly bool
	}{
		{name: "direct file", mode: gittree.Direct},
		{name: "source file", mode: gittree.Source},
		{name: "direct alternate builder", mode: gittree.Direct, builderOnly: true},
		{name: "source alternate builder", mode: gittree.Source, builderOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const builder, alternate = "kustomization.yaml", "kustomization.yml"
			root := t.TempDir()
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, owner.Close()) })
			persistent := reason == ""
			assert.Equal(t, owner.CanPersistRenders(), persistent)
			files := fstest.MapFS{
				"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "before", nil)),
			}
			if tc.builderOnly {
				files[builder] = &fstest.MapFile{Data: []byte(manifesttest.Resources("object.yaml"))}
			}
			view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash,
				gittree.ViewOptions{Mode: tc.mode, Current: files})
			assert.NoError(t, err)
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view})
			l := New(st)
			defer l.Close()
			l.SourceRoot, l.Options.Cache = root, owner
			configureSelection(t, l, selection.Request{Changed: true})
			if tc.builderOnly {
				l.documents.compact = true
				l.mountSources()
				assert.NoError(t, l.restoreCachedInputs(t.Context()))
				assert.Equal(t, l.documents.read(root).recipe, recipeResourceOnly)
				if persistent {
					frame, frameErr := l.cacheSourceInputs(l.inputCaches[root])
					assert.NoError(t, frameErr)
					assert.FatalIf(t, frame == nil || len(frame.Files) != 1, "want one builder file in the frame")
					assert.Equal(t, frame.Files[0].Builder, builder)
					assert.Equal(t, len(frame.Loads)+len(frame.Walks), 0)
				}
				files[alternate] = files[builder]
			} else {
				_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
				assert.NoError(t, err)
				files["object.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "after", nil))
			}
			err = l.PersistInputs(t.Context())
			assert.Equal(t, errors.Is(err, manifest.ErrInput), persistent)
			assert.Equal(t, errors.Is(err, manifest.ErrFlux), persistent)
			if !persistent {
				assert.NoError(t, err)
			}
		})
	}
}

func cachedFixtureLoader(tb testing.TB, root string, files fstest.MapFS, owner *cache.Cache) *Loader {
	tb.Helper()
	view, _, err := gittree.New(
		tb.Context(),
		nil,
		plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Direct, Current: files},
	)
	assert.NoError(tb, err)
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view},
	)
	l := New(st)
	l.SourceRoot, l.Options.Cache = root, owner
	configureSelection(tb, l, selection.Request{Changed: true})
	_, err = l.Load(tb.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(tb, err)
	return l
}

func TestInputCache_SubstitutionNamesFollowContent(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	files := fstest.MapFS{}
	for _, tc := range []struct {
		value string
		names map[string]struct{}
	}{
		{"${RED}", map[string]struct{}{"RED": {}}},
		{"${BLUE}", map[string]struct{}{"BLUE": {}}},
		{"literal", map[string]struct{}{}},
		{"${ARR[@]}", nil},
	} {
		files["object.yaml"] = manifesttest.ManifestFile(
			manifesttest.ConfigMap("", "object", map[string]string{"value": tc.value}),
		)
		// Inactive discovery must not certify an empty name set for later active substitutions.
		for _, active := range []bool{false, true, true} {
			l := cachedFixtureLoader(t, root, files, owner)
			input := l.documents.artifacts[root]
			projection, err := l.projectionFile(t.Context(), input, "object.yaml", active)
			assert.NoError(t, err)
			assert.FatalIf(t, projection == nil || !projection.Known, "unknown projection for %s", tc.value)
			if active {
				assert.Diff(t, projection.Names, tc.names)
			}
			assert.NoError(t, l.PersistInputs(t.Context()))
			l.Close()
		}
	}
}

func TestInputCache_DeferredSubstitutions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	fixture := effectiveInputCase{expression: "${OTHER}"}
	files := fixture.files(0)
	l := cachedFixtureLoader(t, root, files, owner)
	defer l.Close()
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	file := filepath.Join(root, "app", "payload.yaml")
	assert.Equal(t, l.documents.cache[file].projection == nil, true)
	plan := l.InputContent[testutil.KustomizationID("apps", "reader")].Substitutions
	assert.FatalIf(t, plan == nil, "missing substitution evidence")
	content, err := l.SubstitutionContent(t.Context(), plan)
	assert.NoError(t, err)
	assert.Equal(t, content != nil, true)
	assert.NoError(t, l.FinishInputComparisons(t.Context()))
	assert.Equal(t, l.documents.cache[file].projection == nil, true)
	restored := cachedFixtureLoader(t, root, files, owner)
	defer restored.Close()
	assert.Equal(t, restored.documents.cache[file].projection != nil, owner.CanPersistRenders())
}

func TestInputCache_SubstitutionExclusions(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"enabled", "annotations", "labels"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			persistent := cache.RenderPersistenceDisabledReason() == ""
			root := t.TempDir()
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			assert.Equal(t, owner.CanPersistRenders(), persistent)
			external := manifesttest.ExternalSecret("", "${BUCKET}", "${BUCKET}")
			if field != "enabled" {
				assert.NoError(
					t,
					unstructured.SetNestedStringMap(
						external.Object,
						map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue},
						"metadata",
						field,
					),
				)
			}
			files := fstest.MapFS{"object.yaml": {Data: []byte(
				manifesttest.YAML(external),
			)}}
			first := cachedFixtureLoader(t, root, files, owner)
			assert.NoError(t, first.PersistInputs(t.Context()))
			first.Close()
			restored := cachedFixtureLoader(t, root, files, owner)
			defer restored.Close()
			objects, err := restored.documents.censusFile(t.Context(), filepath.Join(root, "object.yaml"),
				manifest.ParseDocOptions{})
			assert.NoError(t, err)
			assert.FatalIf(t, len(objects) != 1, "restored objects: %d", len(objects))
			assert.Equal(t, objects[0].fact.facts.substituteDisabled, field != "enabled")
		})
	}
}

func TestInputCache_ParsedHandoffPublishesNewFacts(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	files := fstest.MapFS{
		"object.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("", "object", map[string]string{"value": "${COLOR}"}),
		),
	}
	planning := cachedFixtureLoader(t, root, files, owner)
	defer planning.Close()
	assert.NoError(t, planning.PersistInputs(t.Context()))
	prepared := planning.ParsedInputs()
	input := planning.documents.artifacts[root]
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := New(st)
	defer l.Close()
	l.SourceRoot, l.Options.Cache, l.Options.ParsedInputs = root, owner, prepared
	configureSelection(t, l, selection.Request{Changed: true})
	_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	_, err = l.projectionFile(t.Context(), input, "object.yaml", true)
	assert.NoError(t, err)
	assert.NoError(t, l.PersistInputs(t.Context()))
	if persistent {
		assert.Equal(
			t,
			prepared.sources[root].cache.files[inputCoordinate{name: "object.yaml"}].projection == nil,
			true,
		)
	} else {
		assert.Equal(t, prepared.sources[root].cache == nil, true)
	}
	restored := cachedFixtureLoader(t, root, files, owner)
	defer restored.Close()
	facts := restored.documents.cache[filepath.Join(root, "object.yaml")].projection
	assert.Equal(t, facts != nil, persistent)
	if persistent {
		assert.Equal(t, facts.Names == nil, true)
	}
	facts, err = restored.projectionFile(
		t.Context(),
		restored.documents.artifacts[root],
		"object.yaml",
		true,
	)
	assert.NoError(t, err)
	assert.Diff(t, facts.Names, map[string]struct{}{"COLOR": {}})
	captured := restored.ParsedInputs()
	file := filepath.Join(root, "object.yaml")
	assert.Equal(t, restored.documents.cache[file].parsed != nil, true)
	assert.NoError(t, restored.FinalizeIndex(t.Context(), root, true))
	assert.Equal(t, restored.documents.cache[file].parsed == nil, true)
	assert.Equal(t, restored.documents.cache[file].projection == nil, true)
	prior := captured.sources[root]
	assert.Diff(t, prior.lookup(file).projection.Names, map[string]struct{}{"COLOR": {}})
}

func TestInputCache_LoadEvidenceKeepsPathBoundaries(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	state := &inputCache{
		input: &store.SourceArtifact{LocalPath: root},
		types: map[string]fs.FileMode{
			"-extra":                   fs.ModeDir,
			"-extra/other.yaml":        0,
			".":                        fs.ModeDir,
			"app":                      fs.ModeDir,
			"app-before":               fs.ModeDir,
			"app-before/other.yaml":    0,
			"app/.hidden":              fs.ModeDir,
			"app/.hidden/ignored.yaml": 0,
			"app/object.yaml":          0,
			"app/part":                 fs.ModeDir,
			"app/part/child.yaml":      0,
			"app2":                     fs.ModeDir,
			"app2/other.yaml":          0,
		},
		digests: map[string]string{
			"-extra/other.yaml":        "first",
			"app-before/other.yaml":    "sibling-before",
			"app/.hidden/ignored.yaml": "hidden",
			"app/object.yaml":          "object",
			"app/part/child.yaml":      "child",
			"app2/other.yaml":          "sibling-after",
		},
	}
	for _, name := range []string{"app", "."} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			facts := &loadFacts{directories: map[string]loadDirectory{filepath.Join(root, name): {}}}
			load, valid := cacheLoad(
				state,
				loadContext{path: filepath.Join(root, name)},
				facts,
				slices.Sorted(maps.Keys(state.types)),
			)
			assert.Equal(t, valid, true)
			inputs := []string{
				filepath.ToSlash(
					filepath.Join(name, ".krmignore"),
				),
				"app/.hidden/ignored.yaml",
				"app/object.yaml",
				"app/part/child.yaml",
			}
			typePaths := []string{
				"app",
				"app/.hidden",
				"app/.hidden/ignored.yaml",
				"app/object.yaml",
				"app/part",
				"app/part/child.yaml",
			}
			if name == "." {
				inputs = append(inputs, "-extra/other.yaml", "app-before/other.yaml", "app2/other.yaml")
				typePaths = append(
					typePaths,
					"-extra",
					"-extra/other.yaml",
					".",
					"app-before",
					"app-before/other.yaml",
					"app2",
					"app2/other.yaml",
				)
			}
			slices.Sort(inputs)
			slices.Sort(typePaths)
			assert.Diff(t, load.Inputs, inputs)
			assert.Diff(t, load.Types, typePaths)
		})
	}
}

func TestInputCache_NestedMountOverridesParentFrame(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	nested := filepath.Join(root, "nested")
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	parentFiles := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("nested/object.yaml"))},
		"nested/object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "parent", nil)),
	}
	first := cachedFixtureLoader(t, root, parentFiles, owner)
	first.ensureScopes()
	mount := &graphVisit{root: root, dir: ".", role: kustomizeinput.Resource}
	assert.Equal(t, len(first.scopeWalk(mount)), 2)
	assert.NoError(t, first.PersistInputs(t.Context()))
	prepared := first.ParsedInputs()
	parent := first.documents.artifacts[root]
	first.Close()
	load := func(cached bool, inputs *ParsedInputs) *Loader {
		t.Helper()
		child, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: fstest.MapFS{
				"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "child", nil)),
			}},
		)
		assert.NoError(t, err)
		st := store.New()
		st.SetArtifact(manifest.BootstrapSourceID, parent)
		source := &manifest.GitRepository{Name: "nested", Namespace: "apps"}
		st.AddObject(source)
		st.SetArtifact(source.Named(), &store.SourceArtifact{LocalPath: nested, FS: child})
		l := New(st)
		l.SourceRoot, l.Options.ParsedInputs = root, inputs
		if cached {
			l.Options.Cache = owner
		}
		configureSelection(t, l, selection.Request{Changed: true})
		_, err = l.Load(t.Context(), nested, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		l.ensureScopes()
		assert.Equal(t, l.documents.read(root).recipe, recipeClass(0))
		assert.Equal(t, len(l.scopeWalk(mount)), 1)
		return l
	}
	cold := load(false, nil)
	defer cold.Close()
	warm := load(true, nil)
	defer warm.Close()
	assert.Diff(t, warm.Index, cold.Index)
	handoff := load(true, prepared)
	defer handoff.Close()
	assert.Diff(t, handoff.Index, cold.Index)
	assert.Equal(t, handoff.ParsedInputs().Matches(parent), false)
	assert.NoError(t, handoff.PersistInputs(t.Context()))
	restored := cachedFixtureLoader(t, root, parentFiles, owner)
	defer restored.Close()
	restored.ensureScopes()
	assert.Equal(t, len(restored.scopeWalk(mount)), 2)
}

func TestInputCache_OrderingCatalogMatchesCold(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	app := testutil.HelmRelease(
		"app",
		"apps",
		"app",
		manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "charts"},
	)
	app.Spec.Interval.Duration = 0
	app.Spec.Chart.Spec.Version = "1.2.3"
	ks := manifesttest.KustomizationFrom("apps", "site", "./site", manifesttest.GitSource("flux", "cluster"))
	ks.Labels = map[string]string{"version": "v2"}
	ks.Annotations = map[string]string{"owner": "site"}
	ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, "values")
	files := fstest.MapFS{
		"release.yaml": manifesttest.ManifestFile(app),
		"site.yaml":    manifesttest.ManifestFile(ks),
	}
	cold := cachedFixtureLoader(t, root, files, owner)
	defer cold.Close()
	assert.NoError(t, cold.PersistInputs(t.Context()))
	warm := cachedFixtureLoader(t, root, files, owner)
	defer warm.Close()
	id := manifest.NamedResource{
		Group:     manifest.HelmReleaseDomain,
		Kind:      manifest.KindHelmRelease,
		Name:      "app",
		Namespace: "apps",
	}
	before, known := cold.Occurrence(id)
	assert.Equal(t, known, true)
	after, known := warm.Occurrence(id)
	assert.Equal(t, known, true)
	assert.Equal(t, manifest.Equal(before.Catalog, after.Catalog), true)
	assert.Equal(t, after.Parsed == nil, true)

	id = testutil.KustomizationID("apps", "site")
	before, known = cold.Occurrence(id)
	assert.Equal(t, known, true)
	after, known = warm.Occurrence(id)
	assert.Equal(t, known, true)
	assert.Equal(t, after.Object == nil, true)
	assert.Equal(t, after.Parsed != nil && after.Parsed == after.Catalog, true)
	want, err := manifest.ObjectDocument(id, before.Parsed)
	assert.NoError(t, err)
	got, err := manifest.ObjectDocument(id, after.Parsed)
	assert.NoError(t, err)
	assert.Diff(t, got, want)
}

func TestInputCache_NestedMountInvalidatesTraversals(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	nested := filepath.Join(root, "nested")
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	files := fstest.MapFS{
		"nested/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(types.Kustomization{Resources: []string{"object.yaml"}, Namespace: "parent"}),
			),
		},
		"nested/object.yaml":       manifesttest.ManifestFile(manifesttest.ConfigMap("", "parent", nil)),
		"right/kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
		"right/object.yaml":        manifesttest.ManifestFile(manifesttest.ConfigMap("", "right", nil)),
	}
	first := cachedFixtureLoader(t, root, files, owner)
	first.ensureScopes()
	key := func(side string) graphContext {
		return graphContext{root: root, dir: side, role: kustomizeinput.Resource}
	}
	for _, side := range []string{"nested", "right"} {
		first.scopeWalk(&graphVisit{graphContext: key(side)})
	}
	assert.NoError(t, first.PersistInputs(t.Context()))
	first.Close()
	load := func(cached bool) *Loader {
		parent, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: files},
		)
		assert.NoError(t, err)
		child, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: fstest.MapFS{
				"kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(types.Kustomization{Resources: []string{"object.yaml"}, Namespace: "child"}),
					),
				},
				"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "child", nil)),
			}},
		)
		assert.NoError(t, err)
		st := store.New()
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: parent},
		)
		source := &manifest.GitRepository{Name: "nested", Namespace: "apps"}
		st.AddObject(source)
		st.SetArtifact(source.Named(), &store.SourceArtifact{LocalPath: nested, FS: child})
		l := New(st)
		l.SourceRoot = root
		if cached {
			l.Options.Cache = owner
		}
		configureSelection(t, l, selection.Request{Changed: true})
		l.documents.compact = true
		l.mountSources()
		assert.NoError(t, l.restoreCachedInputs(t.Context()))
		if cached {
			facts := l.sourceFacts(root)
			_, restored := facts.walk(new(key("nested")))
			assert.Equal(t, restored, false)
			_, restored = facts.walk(new(key("right")))
			assert.Equal(t, restored, persistent)
			_, restored = facts.load(loadContext{path: root})
			assert.Equal(t, restored, false)
			assert.Equal(t, l.documents.cache[nested].sourceRoot, "")
		}
		_, err = l.Load(t.Context(), nested, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		return l
	}
	cold := load(false)
	defer cold.Close()
	warm := load(true)
	defer warm.Close()
	assert.Diff(t, warm.Index, cold.Index)
}
