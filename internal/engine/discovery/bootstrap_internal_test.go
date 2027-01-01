package discovery

import (
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil/assert"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEntrySourceView_FilteredCheckoutDeclaration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, declaration        string
		ignore, sourceIgnore     string
		entry, visible, checkout bool
	}{
		{
			name: "declaration visible", declaration: "flux/source.yaml",
			ignore: "/excluded.txt", entry: true, visible: true, checkout: true,
		},
		{
			name: "spec ignore excludes declaration", declaration: "flux/source.yaml",
			ignore: "/flux/source.yaml", entry: true,
		},
		{
			name: "repository ignore excludes declaration", declaration: "flux/source.yaml",
			sourceIgnore: "/flux/source.yaml", entry: true,
		},
		{
			name: "repository ignore excludes entry", declaration: "sources/source.yaml",
			sourceIgnore: "/flux/", visible: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{
				tc.declaration:    {Data: []byte("source")},
				"flux/other.yaml": {Data: []byte("entry")},
				"excluded.txt":    {Data: []byte("other")},
			}
			if tc.sourceIgnore != "" {
				files[".sourceignore"] = &fstest.MapFile{Data: []byte(tc.sourceIgnore + "\n")}
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
			id := manifest.BootstrapSourceID
			source := &manifest.GitRepository{Name: id.Name, Namespace: id.Namespace}
			if tc.ignore != "" {
				source.Ignore = &tc.ignore
			}
			l := loader.New(store.New())
			l.Index.Records = map[manifest.NamedResource]manifest.DiscoveryRecord{id: {File: tc.declaration}}
			a := Admission{input: input, path: filepath.Join(root, "flux"), loader: l}
			candidate := entryResolution{object: source, input: input, git: source, provider: store.ProviderAlias}
			view, key, err := a.entrySourceView(t.Context(), &candidate)
			assert.NoError(t, err)
			assert.Equal(t, view.LocalPath == root, tc.checkout)
			assert.Equal(t, view.OriginPath(view.LocalPath), root)
			assert.Equal(t, view.Extent, store.ExtentFiltered)
			_, err = fs.Stat(view.FS, tc.declaration)
			assert.Equal(t, err == nil, tc.visible)
			_, err = fs.Stat(view.FS, "flux")
			assert.Equal(t, err == nil, tc.entry)

			a.aliasViews = sourceViews{}
			a.aliasViews.remember(key, view)
			cached, _, err := a.entrySourceView(t.Context(), &candidate)
			assert.NoError(t, err)
			assert.Equal(t, cached, view)
		})
	}
}

func TestBegin_RepositoryIgnoreExcludesBootstrapDeclaration(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const declaration = "flux/source.yaml"
	const url = "https://example.test/cluster"
	source := manifesttest.YAML(
		&sourcev1.GitRepository{
			Name:      "flux-system",
			Namespace: "flux-system",
			Spec: sourcev1.GitRepositorySpec{
				URL:       "https://example.test/cluster",
				Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
			},
		},
	)
	testutil.WriteFile(t, root, declaration, source)
	testutil.WriteFile(t, root, "flux/kustomization.yaml", manifesttest.Resources("source.yaml"))
	testutil.WriteFile(t, root, ".sourceignore", "/flux/source.yaml\n")
	d, err := Begin(t.Context(), Config{
		Path: filepath.Join(root, "flux"), RepoRoot: root, Store: store.New(), SelfURLs: []string{url},
	})
	assert.NoError(t, err)
	t.Cleanup(d.Close)

	raw, err := fs.ReadFile(d.admission().Input().FS, declaration)
	assert.NoError(t, err)
	assert.Equal(t, string(raw), source)
	view := d.resolvedSources.snapshot()[manifest.BootstrapSourceID].artifact
	_, err = fs.Stat(view.FS, declaration)
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
}

func TestResolveEntrySources_EvidenceAfterRemoval(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("source.yaml", "child.yaml"))
	testutil.WriteFile(
		t,
		root,
		"entry/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "cluster",
				Namespace: "apps",
				UID:       "source-evidence",
				Spec:      sourcev1.GitRepositorySpec{URL: "https://example.test/cluster"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/child.yaml",
		manifesttest.KustomizationFrom("apps", "child", "./leaf", manifesttest.GitSource("", "cluster")),
	)
	st := store.New()
	l := loader.New(st)
	l.SourceRoot = root
	d := Session{
		cfg: Config{
			Path:     filepath.Join(root, "entry"),
			RepoRoot: root,
			Store:    st,
			SelfURLs: []string{"https://example.test/cluster"},
		},
		loader: l,
	}

	{
		_, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		_, err := l.Load(t.Context(), d.cfg.Path, manifest.NamedResource{}, nil)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	assert.NoError(t, l.Admit(t.Context(), root))
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "cluster",
	}

	{
		count, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil || count != 1, "initial evidence resolution = %d, %v", count, err)
	}

	before := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	child, childDoc, emission := st.GetEmission(testutil.KustomizationID("apps", "child"))
	emission.Finish()

	assert.FatalIf(t, !st.DeleteObject(id), "%v", "source was not admitted before removal")

	st.DeleteObject(testutil.KustomizationID("apps", "child"))

	assert.FatalIf(t, st.GetObject(id) != nil || st.GetArtifact(id, store.ArtifactContent) != nil ||
		st.GetObject(
			testutil.KustomizationID("apps", "child"),
		) != nil, "%v", "source removal retained published evidence")

	{
		count, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil || count != 1, "removed evidence resolution = %d, %v", count, err)
	}

	after, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)

	assert.FatalIf(
		t,
		!ok || (after.Provider != store.ProviderAlias) || after.LocalRoot != before.LocalRoot || after.LocalPath != before.LocalPath ||
			st.GetObject(id) != nil,
		"loader evidence lost source identity: %+v",
		after,
	)

	{
		count, err := d.resolveTestSources(t.Context(),
			true,
		)
		assert.FatalIf(t, err != nil || count != 0 ||
			st.GetArtifact(
				id,
				store.ArtifactContent,
			) != after, "unchanged evidence resolution = %d, %v", count, err)
	}

	st.AddObject(child, childDoc)

	{
		count, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil || count != 1, "source republication = %d, %v", count, err)
		current, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
		assert.FatalIf(t, !ok, "republished source artifact has type %T", st.GetArtifact(id, store.ArtifactContent))
		assert.FatalIf(
			t,
			current == after ||
				!current.SameMaterial(after, store.ArtifactContent|store.ArtifactRevision|store.ArtifactOrigin),
			"source republication did not retain material in a new wrapper: %+v",
			current,
		)
		assert.FatalIf(t, current.Reads == nil || !current.Reads.Valid() || after.Reads.Valid(),
			"source republication did not renew acquisition evidence: %+v", current)
	}

	_, doc, attempt := st.GetEmission(id)
	attempt.Finish()

	assert.FatalIf(
		t,
		doc == nil || doc["metadata"].(map[string]any)["uid"] != "source-evidence",
		"republished source lost its document: %v",
		doc,
	)
}

func TestResolveEntrySources_IndexedRoots(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind, role string
		want             bool
	}{
		{name: "git", kind: manifest.KindGitRepository, want: true},
		{name: "bucket", kind: manifest.KindBucket, want: true},
		{name: "helm repository", kind: manifest.KindHelmRepository},
		{name: "oci", kind: manifest.KindOCIRepository},
		{name: "covered", kind: manifest.KindGitRepository, role: "covered"},
		{name: "terminal", kind: manifest.KindGitRepository, role: "terminal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testResolveEntrySourcesIndexedRootsCase(t, &tc)
		},
		)
	}
}

func TestRun_IndexedRootPreparedProjection(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "projected", Resources: []string{"release.yaml"}}),
	)
	orphan := testutil.HelmRelease(
		"orphan",
		"authored",
		"charts/demo",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "source"},
	)
	orphan.Spec.Interval.Duration = 0
	testutil.WriteManifests(t, root, "entry/release.yaml", orphan)
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
	testutil.WriteManifests(t, root, "charts/demo/templates/cm.yaml", manifesttest.ConfigMap("", "rendered", nil))
	entries, err := Plan(t.Context(), Config{Path: filepath.Join(root, "entry"), RepoRoot: root})

	assert.FatalIf(t, err != nil, "%v", err)

	assert.FatalIf(
		t,
		len(entries) != 1 || len(entries[0].prepared.aliasViews) == 0,
		"plan did not prepare the indexed source: %+v",
		entries,
	)

	id := testutil.HelmReleaseID("projected", "orphan")
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "projected",
		Name:      "source",
	}
	t.Run("native", func(t *testing.T) {
		t.Parallel()
		testRunIndexedRootPreparedProjectionNative(
			t,
			testRunIndexedRootPreparedProjectionNativeInputs{root: &root, entries: &entries, id: &id, source: &source},
		)
	},
	)
	for _, prepared := range []bool{false, true} {
		t.Run(strconv.FormatBool(prepared), func(t *testing.T) {
			t.Parallel()
			testRunIndexedRootPreparedProjectionCase(
				t,
				testRunIndexedRootPreparedProjectionCaseInputs{
					entries:  &entries,
					id:       &id,
					source:   &source,
					prepared: &prepared,
				},
			)
		},
		)
	}
}

func testResolveEntrySourcesIndexedRootsCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		kind string
		role string
		want bool
	},
) {
	t.Helper()

	root := testutil.TempDir(t)
	id := testutil.HelmReleaseID("apps", "orphan")
	declaration := manifesttest.YAML(
		&helmv2.HelmRelease{
			Name:      "orphan",
			Namespace: "apps",
			Spec: helmv2.HelmReleaseSpec{
				Chart: &helmv2.HelmChartTemplate{
					Spec: helmv2.HelmChartTemplateSpec{
						Chart:     "charts/demo",
						SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: testCaseInput.kind, Name: "source"},
					},
				},
			},
		},
	)

	if testCaseInput.kind == manifest.KindOCIRepository {
		declaration = manifesttest.YAML(
			&helmv2.HelmRelease{
				Name:      "orphan",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "source"},
				},
			},
		)
	}
	testutil.WriteFile(t, root, "entry/release.yaml", declaration)
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
	testutil.WriteManifests(t, root, "charts/demo/templates/cm.yaml", manifesttest.ConfigMap("", "rendered", nil))
	st := store.New()
	switch testCaseInput.role {
	case "covered":
		st.AddObject(&manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./entry"})
	case "terminal":
		testutil.WriteFile(
			t,
			root,
			"entry/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					ConfigMapGenerator: []types.ConfigMapArgs{{Name: "held", FileSources: []string{"release.yaml"}}},
				},
			),
		)
	}
	l := loader.New(st)
	l.SourceRoot = root
	d := Session{cfg: Config{Path: filepath.Join(root, "entry"), RepoRoot: root, Store: st}, loader: l}

	{
		_, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		_, err := l.Load(t.Context(), d.cfg.Path, manifest.NamedResource{}, nil)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      testCaseInput.kind,
		Namespace: "apps",
		Name:      "source",
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	if testCaseInput.role == "terminal" {
		l.Index.Records[id] = manifest.DiscoveryRecord{
			Authored: id,
			Path:     filepath.Join(root, "entry", "release.yaml"),
			File:     "entry/release.yaml",
			Refs:     []manifest.NamedResource{source},
		}
	}

	assert.FatalIf(
		t,
		st.GetObject(id) != nil,
		"%v",
		"indexed release was published before orphan promotion",
	)

	record, ok := l.Index.Lookup(id)
	if !ok ||
		selection.Root(
			rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, record.Path),
		).Admitted != (testCaseInput.role == "") {
		t.Fatalf(
			"indexed root admission = %t, record = %+v",
			selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, record.Path)).Admitted,
			record,
		)
	}
	count, err := d.resolveTestSources(t.Context(), true)

	assert.FatalIf(
		t,
		err != nil || (count == 1) != testCaseInput.want,
		"indexed source resolution = %d, %v; want alias %t",
		count,
		err,
		testCaseInput.want,
	)

	artifact, ok := st.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact)

	assert.FatalIf(
		t, testCaseInput.
			want && (!ok || (artifact.Provider != store.ProviderAlias) || st.GetObject(source).Named() != source) ||
			!testCaseInput.want && (ok || st.GetObject(source) != nil), "indexed alias = %+v",
		artifact,
	)

	assert.FatalIf(t, st.GetObject(id) != nil, "%v", "source census published an orphan release")

	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	if testCaseInput.kind == manifest.KindGitRepository && testCaseInput.want &&
		!slices.Contains(
			l.Index.Readers["charts/demo/templates/cm.yaml"],
			manifest.FileReader{Reader: id, Source: source, Exact: true},
		) {
		t.Fatalf("source was unavailable when chart readers froze: %+v", l.Index.Readers)
	}
}

type testRunIndexedRootPreparedProjectionNativeInputs struct {
	root    *string
	entries *[]Entry
	id      *manifest.NamedResource
	source  *manifest.NamedResource
}

func testRunIndexedRootPreparedProjectionNative(
	t *testing.T,
	testCaseInput testRunIndexedRootPreparedProjectionNativeInputs,
) {
	t.Helper()

	st := store.New()
	d := newDiscoverer(
		&Config{
			Input: (*testCaseInput.entries)[0].Input,
			Entry: &(*testCaseInput.entries)[0],
			Path:  (*testCaseInput.entries)[0].Path,
			Store: st,
		},
	)

	{
		_, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		err := d.loadManifestsTest(t.Context(), (*testCaseInput.root), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	if st.GetArtifact((*testCaseInput.source), store.ArtifactContent) == nil ||
		st.GetObject((*testCaseInput.id)) != nil {
		t.Fatalf(
			"native admission lost projected source or published the release: source=%v release=%v",
			st.GetArtifact((*testCaseInput.source), store.ArtifactContent),
			st.GetObject((*testCaseInput.id)),
		)
	}
}

type testRunIndexedRootPreparedProjectionCaseInputs struct {
	entries  *[]Entry
	id       *manifest.NamedResource
	source   *manifest.NamedResource
	prepared *bool
}

func testRunIndexedRootPreparedProjectionCase(
	t *testing.T,
	testCaseInput testRunIndexedRootPreparedProjectionCaseInputs,
) {
	t.Helper()

	st := store.New()
	cfg := testConfig(t, Config{
		Input: (*testCaseInput.entries)[0].Input,
		Path:  (*testCaseInput.entries)[0].Path,
		Store: st,
	})
	if *testCaseInput.prepared {
		cfg.Entry = &(*testCaseInput.entries)[0]

		assert.FatalIf(
			t,
			newDiscoverer(&cfg).loader.Options.ParsedInputs == nil,
			"%v",
			"matching prepared input was not reused",
		)
	}
	result, err := Run(t.Context(), cfg)

	assert.FatalIf(t, err != nil, "%v", err)

	record, indexed := result.Index.Lookup((*testCaseInput.id))
	if !indexed || record.Parent != result.Binding.Producer || st.GetObject((*testCaseInput.id)) != nil ||
		st.GetArtifact((*testCaseInput.source), store.ArtifactContent) == nil ||
		st.GetObject((*testCaseInput.source)) == nil {
		t.Fatalf(
			"projected release ownership or source missing: record=%+v release=%v source=%v",
			record,
			st.GetObject((*testCaseInput.id)),
			st.GetObject((*testCaseInput.source)),
		)
	}
	if !slices.Contains(
		result.Index.Readers["charts/demo/templates/cm.yaml"],
		manifest.FileReader{Reader: (*testCaseInput.id), Source: (*testCaseInput.source), Exact: true},
	) {
		t.Fatalf(
			"projected chart reader missing after prepared=%t: %+v",
			(*testCaseInput.prepared),
			result.Index.Readers,
		)
	}
}
