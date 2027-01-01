package loader

import (
	"errors"
	"path/filepath"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/google/go-cmp/cmp"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestInputCache_SharedCheckoutWalk(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	root, alias := filepath.Join(base, "root"), filepath.Join(base, "alias")
	const file = "data.yaml"
	for _, tc := range []struct {
		name, reference string
		recipe          recipeClass
		loaded, plugin  bool
		visits          int
	}{
		{name: "local", reference: file, recipe: recipeResourceOnly, loaded: true, visits: 2},
		{name: "checkout only", reference: "../root/" + file, visits: 1},
		{name: "alias only", reference: "../alias/" + file, recipe: recipeResourceOnly, loaded: true, visits: 2},
		{name: "absolute", reference: filepath.Join(root, file), visits: 1},
		{name: "plugin", reference: "../alias/" + file, recipe: recipeGenerators, plugin: true, visits: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			builder := types.Kustomization{Resources: []string{tc.reference}}
			files := fstest.MapFS{
				file: manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "data", nil)),
			}
			if tc.plugin {
				builder = types.Kustomization{Generators: []string{"plugin.yaml"}}
				files["plugin.yaml"] = manifesttest.ManifestFile(manifesttest.Builtin("config",
					&builtins.ConfigMapGeneratorPlugin{FileSources: []string{tc.reference}}))
			}
			files["kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.YAML(builder))}
			first := cachedFixtureLoader(t, root, files, owner)
			defer first.Close()
			first.ensureScopes()
			checkout := graphVisit{root: root, dir: ".", role: kustomizeinput.Resource}
			first.scopeWalk(&checkout)
			assert.NoError(t, first.PersistInputs(t.Context()))

			source := &manifest.GitRepository{Name: "alias", Namespace: "apps"}
			st := store.New()
			st.AddObject(source)
			input := first.documents.artifacts[root]
			st.SetArtifact(manifest.BootstrapSourceID, input)
			st.SetArtifact(source.Named(), &store.SourceArtifact{
				Provider: store.ProviderAlias, LocalPath: alias, LocalRoot: root, FS: input.FS,
			})
			l := New(st)
			defer l.Close()
			l.SourceRoot, l.Options.Cache = root, owner
			configureSelection(t, l, selection.Request{Changed: true})
			_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			l.ensureScopes()
			mount := graphVisit{root: alias, dir: ".", role: kustomizeinput.Resource}
			assert.Equal(t, l.documents.scopeCoordinates(&mount, root, false, false), true)
			assert.Equal(t, l.documents.read(alias).recipe, tc.recipe)
			_, err = l.Load(t.Context(), alias, source.Named(), nil)
			assert.NoError(t, err)
			assert.Equal(t, l.documents.cache[filepath.Join(alias, file)].loaded, tc.loaded)
			visits := l.scopeWalk(&mount)
			assert.FatalIf(t, len(visits) != tc.visits, "got %d alias visits, want %d", len(visits), tc.visits)
			if tc.reference != file {
				return
			}
			for i, name := range []string{"kustomization.yaml", file} {
				visit := &visits[i]
				assert.Equal(t, visit.file, filepath.Join(alias, name))
				assert.Equal(t, visit.origin, filepath.Join(root, name))
				assert.Equal(t, visit.localFile, filepath.Join(root, name))
				assert.Equal(t, visit.coordinate, filepath.ToSlash(filepath.Join("..", "alias", name)))
			}
			assert.Equal(t, len(l.entryFailureVisits(root, ".")), 2)
			if owner.CanPersistRenders() {
				assert.Equal(t, l.documents.cache[root].body == l.documents.cache[alias].body, true)
				for _, dir := range []string{root, alias} {
					pending, cacheErr := l.cacheSourceInputs(l.inputCaches[dir])
					assert.NoError(t, cacheErr)
					assert.FatalIf(t, pending != nil, "unchanged walk at %s requires publication", dir)
				}
			}
		})
	}
}

func TestEntryFailure_ReusesLoadedResources(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, resource string
		visits         int
		restore        bool
	}{
		{name: "loaded", resource: "files/data.yaml", visits: 2},
		{name: "unloaded", resource: "files/data.yaml", visits: 2, restore: true},
		{name: "directory", resource: "files", visits: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			input := manifesttest.ConfigMap("apps", "data", map[string]string{"key": "unterminated"})
			files := fstest.MapFS{
				"kustomization.yaml":      {Data: []byte(manifesttest.Resources(tc.resource))},
				"files/data.yaml":         {Data: []byte(manifesttest.Truncated(input))},
				"files/nested/other.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "other", nil)),
			}
			l := cachedFixtureLoader(t, root, files, owner)
			defer l.Close()
			l.ensureScopes()
			ordinary := graphVisit{root: root, dir: ".", role: kustomizeinput.Resource}
			assert.Equal(t, len(l.scopeWalk(&ordinary)), tc.visits)
			file := filepath.Join(root, "files", "data.yaml")
			if tc.restore {
				l.documents.parsed = l.ParsedInputs()
				delete(l.documents.cache, file)
			}
			facts := l.sourceFacts(root)
			before := len(facts.walks.values)
			visits := l.entryFailureVisits(root, ".")
			assert.Equal(t, len(visits), 2)
			assert.Equal(t, visits[1].file, file)
			objects := l.documents.cache[file].objects
			assert.FatalIf(t, len(objects) != 1 || objects[0].outcome.Err == nil, "missing malformed input")
			reused := len(facts.walks.values) == before
			assert.Equal(t, reused, owner.CanPersistRenders() && tc.name == "loaded")
		})
	}
}

func TestInputCache_RestoresIndependentWalks(t *testing.T) {
	t.Parallel()
	for _, edit := range []string{"unchanged", "file", "builder", "precedence", "membership", "missing", "transformer"} {
		t.Run(edit, func(t *testing.T) {
			t.Parallel()
			testInputCacheRestoresIndependentWalks(t, edit)
		})
	}
}

func testInputCacheRestoresIndependentWalks(t *testing.T, edit string) {
	t.Helper()
	reason := cache.RenderPersistenceDisabledReason()
	t.Logf("render persistence reason=%q backing=disk", reason)
	persistent := reason == ""
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	files := fstest.MapFS{
		"left/kustomization.yml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						Resources:    []string{"objects", "absent.yaml"},
						Components:   []string{"component", "empty-component"},
						Transformers: []string{"../transformer"},
					},
				),
			),
		},
		"left/objects/object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "left", nil)),
		"left/component/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(types.Kustomization{Kind: types.ComponentKind, Resources: []string{"object.yaml"}}),
			),
		},
		"left/component/object.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("", "component", nil),
		),
		"left/empty-component/kustomization.yaml": {
			Data: []byte(manifesttest.YAML(types.Kustomization{Kind: types.ComponentKind})),
		},
		"right/kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
		"right/object.yaml":        manifesttest.ManifestFile(manifesttest.ConfigMap("", "right", nil)),
		"transformer/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(types.Kustomization{Namespace: "old", Resources: []string{"namespace.yaml"}}),
			),
		},
		"transformer/namespace.yaml": manifesttest.ManifestFile(
			manifesttest.Builtin(
				"namespace",
				&builtins.NamespaceTransformerPlugin{
					FieldSpecs: []types.FieldSpec{
						{
							Group:              "kustomize.toolkit.fluxcd.io",
							Kind:               kustomizev1.KustomizationKind,
							Path:               "spec/targetNamespace",
							CreateIfNotPresent: true,
						},
					},
				},
			),
		),
	}
	key := func(side string) graphContext {
		return graphContext{root: root, dir: side, role: kustomizeinput.Resource}
	}
	first := cachedFixtureLoader(t, root, files, owner)
	first.ensureScopes()
	for _, side := range []string{"left", "right"} {
		first.scopeWalk(&graphVisit{graphContext: key(side)})
	}
	assert.NoError(t, first.PersistInputs(t.Context()))
	first.Close()
	switch edit {
	case "file":
		files["left/objects/object.yaml"].Data = []byte(
			manifesttest.YAML(manifesttest.ConfigMap("", "changed", nil)),
		)
	case "builder":
		files["left/kustomization.yml"].Data = []byte(
			manifesttest.YAML(types.Kustomization{Namespace: "changed", Resources: []string{"objects"}}),
		)
	case "precedence":
		files["left/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
	case "membership":
		files["left/objects/added.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "added", nil))
	case "missing":
		files["left/absent.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "present", nil))
	case "transformer":
		files["transformer/namespace.yaml"].Data = []byte(
			manifesttest.YAML(
				manifesttest.Builtin(
					"namespace",
					&builtins.NamespaceTransformerPlugin{FieldSpecs: []types.FieldSpec{}},
				),
			),
		)
	}
	restored := cachedFixtureLoader(t, root, files, owner)
	defer restored.Close()
	facts := restored.sourceFacts(root)
	_, left := facts.walk(new(key("left")))
	_, right := facts.walk(new(key("right")))
	assert.Equal(t, left, persistent && edit == "unchanged")
	assert.Equal(t, right, persistent)
	cold := cachedFixtureLoader(t, root, files, nil)
	defer cold.Close()
	restored.ensureScopes()
	cold.ensureScopes()
	for _, side := range []string{"left", "right"} {
		visit := graphVisit{graphContext: key(side)}
		got, want := restored.scopeWalk(&visit), cold.scopeWalk(&visit)
		wantUnknownRecipe := side == "left" && edit != "missing" && edit != "builder" && edit != "precedence"
		assert.Equal(t, cold.scopes.walks[visit.graphContext].unknownRecipe, wantUnknownRecipe)
		assert.Equal(t, restored.scopes.walks[visit.graphContext].unknownRecipe, wantUnknownRecipe)
		if diff := cmp.Diff(want, got, cmp.AllowUnexported(graphVisit{}, graphContext{})); diff != "" {
			t.Fatal(diff)
		}
		if side == "left" && edit == "unchanged" {
			input := &store.SourceArtifact{LocalPath: root}
			if persistent {
				assert.Equal(t, facts.walks.values[key(side)].imported, true)
			} else {
				got = roundTripScopeWalk(t, restored, new(key(side)), want)
			}
			for _, visits := range [][]graphVisit{want, got} {
				assert.Equal(t, packageReached(input, visits, filepath.Join(root, "left", "component")), true)
				assert.Equal(t, packageReached(input, visits, filepath.Join(root, "left", "empty-component")), false)
			}
		}
	}
}

func roundTripScopeWalk(t *testing.T, l *Loader, key *graphContext, visits []graphVisit) []graphVisit {
	t.Helper()
	saved, ok := cacheWalk(&inputCache{input: &store.SourceArtifact{LocalPath: key.root}}, key, &physicalWalk{
		visits: visits,
		inputs: []walkInput{{path: filepath.Join(key.root, key.dir)}},
	})
	assert.FatalIf(t, !ok, "scope walk did not fit the input frame")
	frame := &inputFrame{Walks: []cachedWalk{saved}}
	generation := fstest.MapFS{"content": {Data: encodeInputFrame(t, frame)}}
	decoded, err := readInputFrame(t.Context(), generation)
	assert.NoError(t, err)
	restored, ok := l.restoreWalk(&graphVisit{graphContext: *key}, &decoded.Walks[0])
	assert.FatalIf(t, !ok, "scope walk did not restore from the input frame")
	if diff := cmp.Diff(visits, restored.visits, cmp.AllowUnexported(graphVisit{}, graphContext{})); diff != "" {
		t.Fatal(diff)
	}
	return restored.visits
}

func TestInputCache_RejectsFrameWithoutComponentEdges(t *testing.T) {
	t.Parallel()
	if reason := cache.RenderPersistenceDisabledReason(); reason != "" {
		t.Skipf("render persistence disabled: %s", reason)
	}
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, owner.Close()) })
	files := fstest.MapFS{
		"apps/kustomization.yaml": {
			Data: []byte(manifesttest.YAML(types.Kustomization{Components: []string{"empty"}})),
		},
		"apps/empty/kustomization.yaml": {
			Data: []byte(manifesttest.YAML(types.Kustomization{Kind: types.ComponentKind})),
		},
	}
	key := graphContext{root: root, dir: "apps"}
	entry := filepath.Join(root, "apps", "empty")
	first := cachedFixtureLoader(t, root, files, owner)
	t.Cleanup(first.Close)
	first.ensureScopes()
	visits := first.scopeWalk(&graphVisit{graphContext: key})
	state := first.inputCaches[root]
	assert.Equal(t, packageReached(state.input, visits, entry), false)
	for i := range visits {
		visits[i].edge = kustomizeinput.Resource
	}
	assert.Equal(t, packageReached(state.input, visits, entry), true)

	origin, url := state.input.OriginPath(root), state.input.URL
	frame, err := first.cacheSourceInputs(state)
	assert.NoError(t, err)
	assert.FatalIf(t, frame == nil, "expected an input frame for the earlier lookup")
	publishVersionedInputFrame(t, first, frame, 1)
	policy := &cache.Policy{MaxAge: cache.Forever}

	current := cache.InputFrameLookup(origin, url)
	_, _, _, err = owner.Blob(t.Context(), current, policy, nil)
	assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
	restored := cachedFixtureLoader(t, root, files, owner)
	t.Cleanup(restored.Close)
	facts := restored.sourceFacts(root)
	_, hit := facts.walk(&key)
	assert.Equal(t, hit, false)
	restored.ensureScopes()
	got := restored.scopeWalk(&graphVisit{graphContext: key})
	assert.Equal(t, packageReached(state.input, got, entry), false)
}
