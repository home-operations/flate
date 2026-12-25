package loader

import (
	"maps"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/google/go-cmp/cmp"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/core/referencerole"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/source/gittree"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestInputCache_PublicationOrderPreservesAdmission(t *testing.T) {
	t.Parallel()
	if reason := cache.RenderPersistenceDisabledReason(); reason != "" {
		t.Skipf("render persistence disabled: %s", reason)
	}
	for _, tc := range []struct {
		name         string
		publishFirst bool
	}{
		{name: "lookup_before_publication"},
		{name: "publication_before_lookup", publishFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testInputCacheAdmission(t, tc.publishFirst)
		})
	}
}

func testInputCacheAdmission(t *testing.T, publishFirst bool) {
	t.Helper()
	root := t.TempDir()
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	files := fstest.MapFS{}
	for _, name := range []string{"sibling", "reached"} {
		files[name+".yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.YAML(
					&helmv2.HelmRelease{
						Name:      name,
						Namespace: "apps",
						Spec: helmv2.HelmReleaseSpec{
							Chart: &helmv2.HelmChartTemplate{
								Spec: helmv2.HelmChartTemplateSpec{
									Chart: "charts/" + name,
									SourceRef: &helmv2.CrossNamespaceObjectReference{
										Kind: sourcev1.GitRepositoryKind,
										Name: "checkout",
									},
								},
							},
						},
					},
				),
			),
		}
	}
	base := cachedFixtureLoader(t, root, files, owner)
	defer base.Close()
	if publishFirst {
		assert.NoError(t, base.PersistInputs(t.Context()))
	}
	headFiles := maps.Clone(files)
	headFiles["charts/reached/values.yaml"] = &fstest.MapFile{
		Data: []byte(manifesttest.YAML(map[string]int{"replicas": 2})),
	}
	head := cachedFixtureLoader(t, root, headFiles, owner)
	defer head.Close()
	if !publishFirst {
		assert.NoError(t, base.PersistInputs(t.Context()))
	}
	_, restored := head.inputCaches[root].files[inputCoordinate{name: "sibling.yaml"}]
	assert.Equal(t, restored, publishFirst)
	assertInputCacheAdmission(t, base, head)
}

func assertInputCacheAdmission(t *testing.T, base, head *Loader) {
	t.Helper()
	source := &manifest.GitRepository{Name: "checkout", Namespace: "apps"}
	sourceID := source.Named()
	releaseKind := manifest.NamedResource{Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease}
	reached, sibling := releaseKind, releaseKind
	reached.Name, reached.Namespace = "reached", "apps"
	sibling.Name, sibling.Namespace = "sibling", "apps"
	for _, loader := range []*Loader{base, head} {
		loader.Store.AddObject(source)
		input, _ := loader.Store.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
		loader.Store.SetArtifact(sourceID, input)
		loader.Index.Records[sourceID] = manifest.DiscoveryRecord{Inputs: []string{"charts/reached/values.yaml"}}
	}
	changes, err := change.Qualify(t.Context(), nil, change.SourcePair{
		Stores: [2]*store.Store{base.Store, head.Store},
	}, manifest.WorkScope{})
	assert.NoError(t, err)
	head.Options.Changes = changes
	assert.NoError(t, head.FinalizeIndex(t.Context(), head.SourceRoot, false))
	configureSelection(t, head, selection.Request{Changed: true, Roots: []manifest.NamedResource{releaseKind}})
	result, committed, err := head.Options.Session.Admit(t.Context(), selection.AdmissionOptions{
		Request: selection.PrepareRequest{Invocation: true, Changes: changes, Missing: head.Options.Missing},
		Stage:   selection.Execution,
	})
	assert.NoError(t, err)
	assert.Equal(t, committed, true)
	assert.Diff(t, result.Selected, []manifest.NamedResource{reached})
	assert.Equal(t, slices.Contains(result.Needed, sourceID), true)
	assert.Equal(t, slices.Contains(result.Ordinary, reached), true)
	assert.Equal(t, slices.Contains(result.Ordinary, sibling), false)
	assert.Equal(t, head.Options.Session.Snapshot().Assess(sibling), false)
	occurrence, known := head.Occurrence(sibling)
	assert.Equal(t, known, true)
	assert.Equal(t, slices.ContainsFunc(occurrence.Refs, func(ref manifest.Reference) bool {
		return ref.NamedResource == sourceID && ref.BindsSource() && ref.ReadsSourceTree()
	}), true)
}

type mountedInputCase struct {
	name, resource, childPath string
	builder                   bool
}

func TestInputCache_NewMountMatchesCold(t *testing.T) {
	t.Parallel()
	for _, testCase := range []mountedInputCase{
		{name: "directory", resource: "nested", childPath: "object.yaml"},
		{name: "document", resource: "nested/object.yaml", childPath: "object.yaml"},
		{name: "ancestor", resource: "nested/absent", childPath: "absent/object.yaml"},
		{name: "builder", resource: "nested", childPath: "object.yaml", builder: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			testInputCacheNewMountMatchesCold(t, testCase)
		})
	}
}

func testInputCacheNewMountMatchesCold(t *testing.T, testCase mountedInputCase) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	nested := filepath.Join(root, "nested")
	owner, err := cache.New(t.Context(), t.TempDir())
	assert.NoError(t, err)
	defer func() { assert.NoError(t, owner.Close()) }()
	assert.Equal(t, owner.CanPersistRenders(), persistent)
	files := fstest.MapFS{
		"kustomization.yaml":       {Data: []byte(manifesttest.Resources(testCase.resource))},
		"right/kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
		"right/object.yaml":        manifesttest.ManifestFile(manifesttest.ConfigMap("", "right", nil)),
	}
	key := func(dir string) physicalContext {
		return physicalContext{root: root, dir: dir, role: kustomizeinput.Resource, sourceRoot: root}
	}
	first := cachedFixtureLoader(t, root, files, owner)
	first.ensureScopes()
	for _, dir := range []string{".", "right"} {
		first.scopeWalk(&graphVisit{graphContext: key(dir).graphContext})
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
		childFiles := fstest.MapFS{
			testCase.childPath: manifesttest.ManifestFile(manifesttest.ConfigMap("", "child", nil)),
		}
		if testCase.builder {
			childFiles["kustomization.yaml"] = &fstest.MapFile{
				Data: []byte(
					manifesttest.YAML(types.Kustomization{Resources: []string{"object.yaml"}, Namespace: "child"}),
				),
			}
		}
		child, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: childFiles},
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
			_, restored := facts.walk(new(key(".")))
			assert.Equal(t, restored, false)
			_, restored = facts.walk(new(key("right")))
			assert.Equal(t, restored, persistent)
			_, restored = facts.load(loadContext{path: root})
			assert.Equal(t, restored, false)
			assert.Equal(t, l.documents.cache[nested].sourceRoot, "")
		}
		_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		return l
	}
	cold := load(false)
	defer cold.Close()
	warm := load(true)
	defer warm.Close()
	assert.Diff(t, warm.Index, cold.Index)
	for _, l := range []*Loader{cold, warm} {
		l.ensureScopes()
	}
	visit := graphVisit{graphContext: key(".").graphContext}
	got, want := warm.scopeWalk(&visit), cold.scopeWalk(&visit)
	if diff := cmp.Diff(want, got, cmp.AllowUnexported(graphVisit{}, graphContext{})); diff != "" {
		t.Fatal(diff)
	}
	file := filepath.Join(nested, filepath.FromSlash(testCase.childPath))
	assert.Equal(t, warm.documents.cache[file].sourceRoot, nested)
	if testCase.resource == "nested" {
		assert.Equal(t, warm.documents.cache[nested].pathState, pathDirectory)
		assert.Equal(t, warm.documents.cache[nested].sourceRoot, nested)
	}
}

func TestInputCache_DeferredPublicationPreservesOffsets(t *testing.T) {
	t.Parallel()
	body, err := manifest.EncodeRender([]manifest.DocOccurrence{{Document: map[string]any{"kind": "ConfigMap"}}})
	assert.NoError(t, err)
	refs := []manifest.Reference{{Use: "source"}}
	referencerole.Restore(&refs[0], referencerole.BindSource|referencerole.ReadSourceTree)
	original := &cachedInput{
		Name: "object.yaml", Digest: "observed",
		Objects: []cachedOccurrence{{
			Offset: 23, Size: len(body), payload: &inputPayload{data: body},
			Facts: cachedOccurrenceFacts{Refs: refs},
		}},
		Projection: &cachedProjection{Offset: 17, Size: 2, payload: &inputPayload{data: []byte("{}")}},
	}
	saved, known, err := cacheInput(original.Name, original.Digest, &document{deferred: original})
	assert.NoError(t, err)
	assert.Equal(t, known, true)
	frame := inputFrame{Files: []cachedInput{saved}}
	encoded := encodeInputFrame(t, &frame)
	assert.Equal(t, frame.Files[0].Projection.Offset, int64(0))
	assert.Equal(t, frame.Files[0].Objects[0].Offset, int64(2))
	assert.Equal(t, original.Projection.Offset, int64(17))
	assert.Equal(t, original.Objects[0].Offset, int64(23))
	restored, err := readInputFrame(t.Context(), fstest.MapFS{"content": {Data: encoded}})
	assert.NoError(t, err)
	facts := &restored.Files[0].Objects[0].Facts
	assert.Equal(t, facts.SourceRoles == nil, true)
	assert.Equal(t, facts.Refs[0].BindsSource(), true)
	assert.Equal(t, facts.Refs[0].ReadsSourceTree(), true)
}
