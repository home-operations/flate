package loader

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	corev1 "k8s.io/api/core/v1"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_ClaimsDocumentLifetime(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Components: []string{"old"}}),
	)
	st := store.New()
	admitForTest(st, root)
	ks := &manifest.Kustomization{Name: "apps", Path: "./apps"}
	st.AddObject(ks)
	l := New(st)
	l.claims(root)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Components: []string{"new"}}),
	)
	for _, tc := range []struct {
		name, component string
		claims          []manifest.KSClaim
	}{
		{"discovery snapshot", "apps/old/", l.claims(root)},
		{"late reporting", "apps/new/", claimsForTest(st, root, st.ListAs[*manifest.Kustomization](manifest.FluxKustomizeDomain, manifest.KindKustomization))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, claim := range tc.claims {
				if claim.Prefix == tc.component {
					return
				}
			}
			t.Fatalf("missing %s in %v", tc.component, tc.claims)
		})
	}
}

func TestDocumentReader_InputSnapshot(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	defaults := types.Kustomization{
		Namespace:          "apps",
		Bases:              []string{"../base"}, //nolint:staticcheck // Deprecated bases merge into resources.
		ConfigMapGenerator: []types.ConfigMapArgs{{Name: "settings", EnvSource: "../settings.env"}},
	}
	recipe := kyaml.MustParse(
		manifesttest.YAML(types.Kustomization{Resources: []string{"selected.yaml"}, Components: []string{"component"}}),
	)
	recipe.Field("resources").Value.YNode().Anchor = "resources"
	shadow := kyaml.MustParse(manifesttest.Resources("ignored.yaml"))
	shadow.Field("resources").Key.YNode().Value = "Resources"
	recipe.YNode().Content = append(shadow.YNode().Content, recipe.YNode().Content...)
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.MergeDefaults(recipe, defaults))
	r := readerForTest(root)
	body := r.read(root).body
	assert.FatalIf(t, body == nil, "%v", "document was not decoded")
	assert.Equal(t, body.Namespace, "apps")
	assert.Diff(t, body.Resources, []string{"selected.yaml", "../base"})
	assert.Diff(t, body.ConfigMapGenerator[0].EnvSources, []string{"../settings.env"})
	var paths []string
	spec := r.read(root).body
	for ref := range kustomizeinput.Kustomization(spec) {
		paths = append(paths, ref.Path)
	}
	slices.Sort(paths)
	assert.Diff(t, paths, []string{"../base", "../settings.env", "component", "selected.yaml"})
	invalid := kyaml.NewMapRNode(&map[string]string{"invalid": "type"})
	namespace := kyaml.MustParse(manifesttest.YAML(types.Kustomization{Namespace: "apps"}))
	namespace.Field("namespace").Value.SetYNode(invalid.YNode())
	resource := kyaml.MustParse(manifesttest.Resources("app.yaml"))
	resource.Field("resources").Value.YNode().Content[0] = invalid.YNode()
	for _, input := range []string{namespace.MustString(), resource.MustString()} {
		dir := t.TempDir()
		testutil.WriteFile(t, dir, "kustomization.yaml", input)
		invalid := readerForTest(dir)
		{
			invalidBody := invalid.read(dir).body
			assert.FatalIf(t, invalidBody != nil, "invalid typed document was decoded: %s", input)
		}
	}
	componentDir := t.TempDir()
	testutil.WriteFile(
		t,
		componentDir,
		"kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Kind: types.ComponentKind}),
	)
	componentReader := readerForTest(componentDir)
	component := componentReader.read(componentDir).body
	assert.FatalIf(t, !isKustomizeComponent(component), "%v", "component lost its default API version")
	again := r.read(root).body
	assert.FatalIf(t, again != body, "%v", "input classification replaced the cached document")
}

func TestDocumentReader_UnreadableBuilder(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	input := unreadableInputFS{denied: "plain/unreadable/kustomization.yaml", FS: fstest.MapFS{
		"plain/unreadable/kustomization.yaml": {Data: []byte(manifesttest.Resources("ks.yaml"))},
		"plain/unreadable/kustomization.yml":  {Data: []byte(manifesttest.Resources("ks.yaml"))},
		"plain/unreadable/ks.yaml": manifesttest.ManifestFile(
			manifesttest.Kustomization("apps", "raw", "./leaf"),
		),
	}}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	l := New(st)
	l.mountSources()
	dir := filepath.Join(root, "plain", "unreadable")
	builder6 := l.documents.read(dir)
	body, file := builder6.body, builder6.file
	assert.FatalIf(
		t,
		body != nil || file != filepath.Join(dir, "kustomization.yaml"),
		"unreadable builder classified as absent: %v, %q",
		body,
		file,
	)
	{
		absent := l.documents.read(filepath.Join(root, "absent")).file
		assert.FatalIf(t, absent != "", "absent builder classified as present: %q", absent)
	}
	_, err := l.Load(t.Context(), filepath.Join(root, "plain"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		_, ok := l.Index.Lookup(testutil.KustomizationID("apps", "raw"))
		assert.FatalIf(t, ok, "%v", "unreadable builder admitted raw resource")
	}
}

func TestDocumentReader_BuilderReadOrder(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &builderReadFS{FS: fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("wrong.yaml"))},
		"kustomization.yml":  {Data: []byte(manifesttest.Resources("selected.yaml"))},
		"Kustomization":      {Data: []byte(manifesttest.Resources("alternate.yaml"))},
	}}
	reader := documentReader{views: map[string]fs.FS{root: input}, cache: map[string]document{}}

	builder := reader.read(root)
	assert.Equal(t, builder.file, filepath.Join(root, "kustomization.yml"))
	assert.FatalIf(t, builder.body == nil, "%s", "selected builder was not read")
	assert.Diff(t, builder.body.Resources, []string{"selected.yaml"})
	assert.Equal(t, builder.recipe&recipeResourceOnly, 0)
	assert.Diff(t, input.reads, []string{"kustomization.yml"})
}

func TestDocumentReader_ClassifiesBuilderFields(t *testing.T) {
	t.Parallel()
	duplicate := kyaml.MustParse(
		manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "first"}}}),
	)
	generator := duplicate.Field("configMapGenerator").Value.YNode().Content[0]
	generator.Content = append(generator.Content, generator.Content[0], kyaml.NewScalarRNode("second").YNode())
	for _, tc := range []struct {
		name      string
		yaml      string
		want      recipeClass
		resources []string
	}{
		{name: "resources", yaml: manifesttest.Resources("object.yaml"), want: recipeResourceOnly, resources: []string{"object.yaml"}},
		{
			name:      "numeric and boolean resources",
			yaml:      manifesttest.YAML(map[string][]any{"resources": {42, true}}),
			want:      recipeResourceOnly,
			resources: []string{"42", "true"},
		},
		{
			name: "data generators",
			yaml: manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "settings", LiteralSources: []string{"key=value"}}}}),
			want: recipeDataGeneratorsOnly,
		},
		{name: "explicit empty namespace", yaml: manifesttest.Resources("object.yaml") + manifesttest.YAML(map[string]string{"namespace": ""})},
		{name: "duplicate field", yaml: manifesttest.Resources("first.yaml") + manifesttest.Resources("second.yaml")},
		{name: "duplicate nested field", yaml: duplicate.MustString()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "kustomization.yaml", tc.yaml)
			reader := readerForTest(root)
			builder := reader.read(root)
			assert.FatalIf(t, builder.body == nil, "builder did not decode")
			assert.Equal(t, builder.recipe, tc.want)
			if tc.resources != nil {
				assert.Diff(t, builder.body.Resources, tc.resources)
			}
		})
	}
}

func TestDocumentReader_RecipeMount(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		patches        []types.Patch
		local, outside recipeClass
	}{
		{name: "resources", local: recipeResourceOnly},
		{
			name: "patched service",
			patches: []types.Patch{{
				Target: &types.Selector{Kind: "Service"},
				Patch:  manifesttest.YAML(&corev1.Service{Name: "status"}),
			}},
			local:   recipePreservesKinds | recipeOpaquePluginInputs,
			outside: recipeOpaquePluginInputs,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			recipe := manifesttest.YAML(types.Kustomization{Resources: []string{"../object.yaml"}, Patches: tc.patches})
			testutil.WriteFile(t, root, "nested/kustomization.yaml", recipe)
			testutil.WriteFile(t, root, "kustomization.yaml", recipe)
			reader := readerForTest(root)
			reader.recipes = make(map[string]builderDocument)
			assert.Equal(t, reader.read(filepath.Join(root, "nested")).recipe, tc.local)
			assert.Equal(t, reader.read(root).recipe, tc.outside)
		})
	}
}

type builderReadFS struct {
	fs.FS

	reads []string
}

func (f *builderReadFS) Stat(name string) (fs.FileInfo, error) {
	if name == "kustomization.yaml" {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrPermission}
	}
	return fs.Stat(f.FS, name)
}

func (f *builderReadFS) Open(name string) (fs.File, error) {
	f.reads = append(f.reads, name)
	return f.FS.Open(name)
}

func TestDocumentReader_LocalBuilder(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml/README.md", "directory")
	testutil.WriteFile(t, root, "kustomization.yml", manifesttest.YAML(types.Kustomization{Namespace: "from-file"}))

	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	directory, err := gittree.OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, directory.Close()) })
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: root, FS: directory.Artifact().FS,
	})
	l := New(st)
	t.Cleanup(l.Close)
	l.mountSources()
	builder := l.documents.read(root)
	assert.Equal(t, builder.file, filepath.Join(root, "kustomization.yml"))
	assert.FatalIf(t, builder.body == nil, "%s", "regular builder was not read")
	assert.Equal(t, builder.body.Namespace, "from-file")
}

func TestDocumentReader_IndexedSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.YAML(types.Kustomization{Namespace: "host"}))
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "indexed",
	}
	for _, sourceRecord := range []bool{true, false} {
		t.Run(fmt.Sprintf("source_record=%t", sourceRecord), func(t *testing.T) {
			t.Parallel()
			st := store.New()
			st.SetArtifact(id, &store.SourceArtifact{LocalPath: root})
			index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}}
			if sourceRecord {
				index.Records[id] = manifest.DiscoveryRecord{File: "source.yaml"}
			} else {
				index.Records[testutil.KustomizationID("apps", "consumer")] = manifest.DiscoveryRecord{
					File: "consumer.yaml", Refs: []manifest.NamedResource{id},
				}
			}
			reader := documentReader{cache: map[string]document{}}
			reader.mountSources(st, nil, index)
			assert.Equal(t, reader.read(root).body == nil, true)
			probe := new(reader).input(filepath.Join(root, ".krmignore"))
			_, err := fs.ReadFile(probe.fs, probe.name)
			assert.Equal(t, errors.Is(err, errSourceUnavailable), true)
			artifact := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"kustomization.yaml": {
					Data: []byte(manifesttest.YAML(types.Kustomization{Namespace: "authoritative"})),
				},
				".krmignore": {Data: []byte("ignored.yaml\n")},
			}}
			st.SetArtifact(id, artifact)
			reader.mountSources(st, nil, index)
			probe = new(reader).input(filepath.Join(root, ".krmignore"))
			data, err := fs.ReadFile(probe.fs, probe.name)
			assert.NoError(t, err)
			assert.Equal(t, string(data), "ignored.yaml\n")
			body := reader.read(root).body
			assert.FatalIf(
				t,
				body == nil || body.Namespace != "authoritative" || st.GetObject(id) != nil,
				"indexed-only source mount = %v",
				body,
			)
			st.SetArtifact(id, artifact.WithReads(nil))
			assert.Equal(t, len(reader.mountSources(st, nil, index)), 0)
			assert.Equal(t, reader.read(root).body == body, true)
		})
	}
}

func TestLoader_ReplacedProjectedEvidence(t *testing.T) {
	t.Parallel()
	t.Run("membership replacement", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		l := New(store.New())
		l.SourceRoot = root
		for _, included := range []bool{true, false, true} {
			resources := manifesttest.Resources() + manifesttest.YAML(types.Kustomization{Namespace: "apps"})
			if included {
				resources = manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"owner.yaml"}})
			}
			l.Store.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
					"app/kustomization.yaml": {Data: []byte(resources)},
					"app/owner.yaml": manifesttest.ManifestFile(
						manifesttest.Kustomization("apps", "owner", "./target"),
					),
					"target/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
					"target/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("", "target", nil)),
				}},
			)
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
			id := testutil.KustomizationID("apps", "owner")
			assert.FatalIf(
				t,
				selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, filepath.Join(root, "app", "owner.yaml"))).Admitted != included ||
					(l.Store.GetObject(id) != nil) != included,
				"replacement membership retained another view: included=%t",
				included,
			)
		}
	})

	root := t.TempDir()
	l := New(store.New())
	l.SourceRoot = root
	previousCandidates := map[manifest.NamedResource]manifest.BaseManifest{}
	previousPublished := map[manifest.NamedResource]manifest.BaseManifest{}
	for _, version := range []string{"first", "second"} {
		l.Store.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"objects.yaml"}}),
					),
				},
				"objects.yaml": {
					Data: []byte(
						manifesttest.Manifests(
							manifesttest.Kustomization("", "child", "./"+version),
							manifesttest.GitRepository("", "source", "https://fixture.invalid/"+version),
						),
					),
				},
			}},
		)
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.Admit(t.Context(), root))
		owners := l.Kustomizations()
		assert.FatalIf(t, len(owners) != 1 || owners[0].Namespace != "apps" ||
			owners[0].Path != "./"+version, "replacement kept stale owner: %+v", owners)
		sources := 0
		for source := range l.Sources(t.Context()) {
			sources++
			repo := source.Obj.(*manifest.GitRepository)
			assert.FatalIf(
				t,
				repo.Namespace != "apps" || repo.URL != "https://fixture.invalid/"+version,
				"replacement kept stale source: %+v",
				repo,
			)
		}
		assert.Equal(t, sources, 1)
		for _, id := range []manifest.NamedResource{
			testutil.KustomizationID("apps", "child"),
			{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "source"},
		} {
			candidate, published := l.candidates[id].Obj, l.Store.GetObject(id)
			assert.FatalIf(t, candidate == nil || published != candidate || candidate == previousCandidates[id] ||
				published == previousPublished[id], "source replacement did not refresh %s: candidate=%p, published=%p", id, candidate, published)
			previousCandidates[id], previousPublished[id] = candidate, published
		}
		{
			err := l.FinalizeIndex(t.Context(), root, true)
			assert.FatalIf(t, err != nil, "%v", err)
		}
	}
}

func TestDocumentReader_CopiedSourceViews(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	l := New(store.New())
	reader := l.documents
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS:        fstest.MapFS{"probe": {Data: []byte("shared")}},
	}
	reader.setSources(map[string]*store.SourceArtifact{root: input})
	inputFile := new(l.documents).input(filepath.Join(root, "probe"))
	view, name := inputFile.fs, inputFile.name
	data, err := fs.ReadFile(view, name)
	assert.FatalIf(
		t,
		err != nil || string(data) != "shared",
		"copied reader lost its mounted source view: %q, %v",
		data,
		err,
	)
	for _, tc := range []struct {
		name, origin, content, want string
		provider                    store.SourceProvider
		extent                      store.SourceExtent
	}{
		{name: "mutable", origin: root, want: "..", provider: store.ProviderInput},
		{name: "alias", origin: root, content: "complete", want: "..", provider: store.ProviderAlias},
		{name: "copied_content", origin: root, content: "complete", want: "."},
		{name: "completed_source", origin: filepath.Join(root, "copied"), content: "complete", want: "../copied", extent: store.ExtentComposed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			artifact := &store.SourceArtifact{
				LocalPath: filepath.Join(root, "copied"), LocalRoot: tc.origin,
				Content: tc.content, Provider: tc.provider, Extent: tc.extent, FS: input.FS,
			}
			copied := documentReader{}
			copied.setSources(map[string]*store.SourceArtifact{artifact.LocalPath: artifact})
			assert.Equal(t, copied.localBase(artifact.LocalPath, filepath.Join(root, "selected")), tc.want)
			probe := new(copied).input(filepath.Join(artifact.LocalPath, "probe"))
			data, err := fs.ReadFile(probe.fs, probe.name)
			assert.NoError(t, err)
			assert.Equal(t, string(data), "shared")
		})
	}
}
