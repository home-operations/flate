package loader

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	corev1 "k8s.io/api/core/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_MalformedManifestFails(t *testing.T) {
	t.Parallel()
	broken := manifesttest.Truncated(
		manifesttest.Kustomization("flux-system", "blackbox-exporter", "./apps/blackbox-exporter"),
	)
	dependency := func(version string) string {
		set := &fluxopv1.ResourceSet{Name: "invalid"}
		set.Spec.DependsOn = []fluxopv1.Dependency{
			{APIVersion: version, Kind: kustomizev1.KustomizationKind, Name: "target"},
		}
		doc := manifesttest.Document(set)
		if version == "" {
			delete(doc["spec"].(map[string]any)["dependsOn"].([]any)[0].(map[string]any), "apiVersion")
		}
		return manifesttest.YAML(doc)
	}
	provider := func(version string) string {
		set := &fluxopv1.ResourceSet{Name: "invalid"}
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{{Name: "target"}}
		doc := manifesttest.Document(set)
		doc["spec"].(map[string]any)["inputsFrom"].([]any)[0].(map[string]any)["apiVersion"] = version
		return manifesttest.YAML(doc)
	}
	cases := []struct {
		name, body string
		tolerated  bool
	}{
		{name: "invalid YAML", body: broken},
		{name: "missing required version", body: dependency("")},
		{name: "slash", body: dependency("/")},
		{name: "empty version", body: dependency("example.test/")},
		{name: "multi slash", body: dependency("example.test/v1/extra")},
		{name: "optional empty version", body: provider("")},
		{name: "optional multi slash", body: provider("example.test/v1/extra")},
		{
			name: "typed empty version",
			body: manifesttest.YAML(
				&helmv2.HelmRelease{
					Kind:       helmv2.HelmReleaseKind,
					APIVersion: helmv2.GroupVersion.Group + "/",
					Name:       "invalid",
				},
			),
		},
		{
			name: "raw empty version",
			body: manifesttest.Manifests(
				&metav1.PartialObjectMetadata{APIVersion: "example.test/", Kind: "Foreign", Name: "invalid"},
			),
		},
		{
			name: "raw parse error",
			body: manifesttest.Manifests(
				&metav1.PartialObjectMetadata{APIVersion: "example.test/v1/extra", Kind: "Foreign", Name: "invalid"},
			),
		},
		{
			name: "unrelated configuration",
			body: manifesttest.YAML(
				map[string]any{"kind": "Configuration", "settings": map[string]bool{"enabled": true}},
			),
			tolerated: true,
		},
		{
			name: "unrelated HelmRelease",
			body: manifesttest.YAML(
				&helmv2.HelmRelease{
					Name: "invalid",
					Spec: helmv2.HelmReleaseSpec{
						Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{}},
					},
				},
			),
			tolerated: true,
		},
		{
			name:      "unrelated ResourceSet",
			body:      manifesttest.YAML(&fluxopv1.ResourceSet{Spec: fluxopv1.ResourceSetSpec{}}),
			tolerated: true,
		},
	}
	for _, tc := range cases {
		for _, graph := range []bool{false, true} {
			t.Run(tc.name+"/graph="+strconv.FormatBool(graph), func(t *testing.T) {
				t.Parallel()
				testLoaderMalformedManifestFailsCase(
					t,
					&testLoaderMalformedManifestFailsCaseInputs{tc: &tc, graph: &graph},
				)
			},
			)
		}
	}
}

type unreadableListingFS struct{ fs.FS }

type unreadableInputFS struct {
	fs.FS

	denied string
}

func (f unreadableInputFS) Open(name string) (fs.File, error) {
	if name == f.denied {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrPermission}
	}
	return f.FS.Open(name)
}

func (f unreadableInputFS) Stat(name string) (fs.FileInfo, error) {
	return fs.Stat(f.FS, name)
}

func (unreadableListingFS) ReadDir(name string) ([]fs.DirEntry, error) {
	return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrPermission}
}

func TestLoader_FixturePermissionError(t *testing.T) {
	t.Parallel()
	const resource = "second/extra.yaml"
	root := testutil.WriteTree(t, map[string]string{
		resource:                    manifesttest.YAML(manifesttest.ConfigMap("", "extra", nil)),
		"second/kustomization.yaml": manifesttest.Resources("extra.yaml"),
	})
	input := unreadableInputFS{FS: os.DirFS(root), denied: resource}
	st := store.New()
	obj := &manifest.GitRepository{Name: "second", Namespace: "flux-system"}
	st.AddObject(obj)
	st.SetArtifact(obj.Named(), &store.SourceArtifact{LocalPath: root, FS: input})
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), filepath.Join(root, "second"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	err = l.EntryFailure(t.Context(), root)
	pathErr, ok := errors.AsType[*fs.PathError](err)
	assert.FatalIf(
		t,
		!ok || pathErr.Path != resource || !errors.Is(err, fs.ErrPermission) || !errors.Is(err, manifest.ErrInput),
		"expected retained permission failure for %s, got %v",
		resource,
		err,
	)
}

func TestLoader_ComponentParseFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		selection selection.Request
	}{
		{name: "full"},
		{name: "named", selection: selection.Request{Roots: []manifest.NamedResource{{Kind: manifest.KindKustomization, Name: "selected"}}}},
		{name: "changed", selection: selection.Request{Changed: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"component/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						APIVersion: types.ComponentVersion,
						Kind:       types.ComponentKind,
						Resources:  []string{"bad.yaml"},
					},
				),
			)
			testutil.WriteManifests(
				t,
				root,
				"component/bad.yaml",
				manifesttest.ConfigMap("", "", map[string]string{"value": "invalid"}),
			)
			st := store.New()
			admitForTest(st, root)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, tc.selection)

			count, err := l.Load(t.Context(), filepath.Join(root, "component"), manifest.NamedResource{}, nil)
			assert.FatalIf(t, err != nil || count != 0, "Load = (%d, %v), want retained parse failure", count, err)

			failed := l.documents.cache[filepath.Join(root, "component", "bad.yaml")].objects

			assert.FatalIf(
				t,
				len(failed) != 1 || failed[0].outcome.Err == nil || failed[0].fact != nil,
				"component parse failure not retained: %+v",
				failed,
			)

			assert.FatalIf(
				t,
				len(st.ListObjects("", manifest.KindConfigMap)) != 0 || len(st.Warnings()) != 0,
				"%s",
				"failed component document escaped census",
			)
		})
	}
}

func TestLoader_WarningConditions(t *testing.T) {
	t.Parallel()
	for _, site := range []string{"kustomization", "sibling", "component", "readdir"} {
		t.Run(site, func(t *testing.T) {
			t.Parallel()
			testLoaderWarningConditionsCase(t, &site)
		},
		)
	}
	t.Run("failed nested resource preserves parent count", func(t *testing.T) {
		t.Parallel()
		testLoaderWarningConditionsFailedNestedResourcePreservesParentCount(t)
	},
	)
}

func TestLoader_InvalidBuilderStopsRawDescent(t *testing.T) {
	t.Parallel()
	for _, entry := range []string{"graph", "plain"} {
		t.Run(entry, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			if entry == "graph" {
				testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("invalid"))
			}
			testutil.WriteFile(t, root, "invalid/kustomization.yaml", "resources: [\n")
			testutil.WriteManifests(t, root, "invalid/ks.yaml", manifesttest.Kustomization("apps", "raw", "./leaf"))
			l := New(store.New())
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			{
				_, ok := l.Index.Lookup(testutil.KustomizationID("apps", "raw"))
				assert.FatalIf(t, ok, "%s", "invalid builder admitted raw resource")
			}
		})
	}
}

type testLoaderMalformedManifestFailsCaseInputs struct {
	tc *struct {
		name      string
		body      string
		tolerated bool
	}
	graph *bool
}

func testLoaderMalformedManifestFailsCase(t *testing.T, testCaseInput *testLoaderMalformedManifestFailsCaseInputs) {
	t.Helper()

	dir := filepath.Join(t.TempDir(), "app")
	body := testCaseInput.tc.body
	if testCaseInput.tc.tolerated {
		body += "---\n" + manifesttest.YAML(manifesttest.ConfigMap("", "healthy", nil))
	}
	testutil.WriteFile(t, dir, "blackbox-exporter.yaml", body)
	if *testCaseInput.graph {
		testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("blackbox-exporter.yaml"))
	}
	l := New(store.New())
	l.SourceRoot = filepath.Dir(dir)
	{
		_, err := loadForTest(t.Context(), t, l, dir)
		assert.FatalIf(t, err != nil, "indexed discovery aborted before ownership was known: %v", err)
	}
	first := retainedErrorsForTest(l)["app/blackbox-exporter.yaml"]
	if testCaseInput.tc.tolerated {
		{
			_, indexed := l.Index.Lookup(
				manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "healthy"},
			)
			assert.FatalIf(t, !indexed, "unrelated document poisoned its healthy sibling: error=%v", first)
		}
	} else {
		assert.FatalIf(
			t,
			!errors.Is(first, manifest.ErrInput),
			"source-qualified decode error = %v, want manifest.ErrInput",
			first,
		)
	}
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Dir(dir))
		assert.NoError(t, err)
	}
	{
		got := retainedErrorsForTest(l)["app/blackbox-exporter.yaml"]
		assert.FatalIf(
			t,
			!errors.Is(got, first),
			"second walk replaced the first decode failure: first=%+v got=%+v",
			first,
			got,
		)
	}
}

func testLoaderWarningConditionsCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources())
	bad := manifesttest.Truncated(&corev1.ConfigMap{})
	switch *testCaseInput {
	case "sibling":
		testutil.WriteFile(t, root, "bad.yaml", bad)
	case "component":
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.ComponentVersion,
					Kind:       types.ComponentKind,
					Resources:  []string{"bad.yaml"},
				},
			),
		)
		testutil.WriteFile(t, root, "bad.yaml", bad)
	}
	st := store.New()
	l := New(st)
	l.documents = readerForTest(root)
	if (*testCaseInput) == "kustomization" {
		l.documents.read(root)
		l.documents.views[root] = unreadableInputFS{FS: os.DirFS(root), denied: "kustomization.yaml"}
	}
	if (*testCaseInput) == "readdir" {
		l.documents.views[root] = unreadableListingFS{FS: os.DirFS(root)}
	}
	w := traversal{
		documents:   l.documents,
		policy:      traversalAdmission,
		loader:      l,
		directories: map[string]struct{}{},
	}
	w.walk(t.Context(), graphVisit{root: root, file: root}, nil)
	assert.NoError(t, w.err)
	warnings := st.Warnings()
	if (*testCaseInput) == "sibling" || (*testCaseInput) == "component" ||
		(*testCaseInput) == "kustomization" {
		assert.FatalIf(t, len(warnings) != 0, "census failure produced warnings: %v", warnings)

		file := "bad.yaml"
		if (*testCaseInput) == "kustomization" {
			file = "kustomization.yaml"
		}
		{
			doc := l.documents.cache[filepath.Join(root, file)]
			assert.FatalIf(t, len(doc.objects) != 1 ||
				doc.objects[0].outcome.Err == nil, "%s", "census failure was not retained")
		}
		return
	}

	assert.FatalIf(
		t,
		len(warnings) != 1 || warnings[0].Category != manifest.WarnInputReadFailed || warnings[0].Count != 1 ||
			warnings[0].Resource != (manifest.NamedResource{}) ||
			!strings.HasPrefix(warnings[0].Detail[0], root) ||
			len(warnings[0].Detail) != 2,
		"%s warning = %+v", (*testCaseInput), warnings,
	)
}

func testLoaderWarningConditionsFailedNestedResourcePreservesParentCount(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("nested"))
	testutil.WriteFile(t, root, "nested/kustomization.yaml", manifesttest.Resources("first.yaml", "blocked.yaml"))
	testutil.WriteManifests(t, root, "nested/first.yaml", manifesttest.Kustomization("apps", "first", "./workload"))
	testutil.WriteManifests(t, root, "nested/blocked.yaml", manifesttest.ConfigMap("", "blocked", nil))
	l := New(store.New())
	l.SourceRoot = root
	l.documents = readerForTest(root)
	l.documents.views[root] = unreadableInputFS{FS: os.DirFS(root), denied: "nested/blocked.yaml"}
	count, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.FatalIf(
		t,
		count != 1 || err != nil,
		"Load = (%d, %v), want preserved predecessor and completed census",
		count,
		err,
	)

	failed := l.documents.cache[filepath.Join(root, "nested", "blocked.yaml")].objects

	assert.FatalIf(
		t,
		len(failed) != 1 || !errors.Is(failed[0].outcome.Err, fs.ErrPermission),
		"nested failure not retained: %+v",
		failed,
	)

	{
		_, found := l.Index.Lookup(testutil.KustomizationID("apps", "first"))
		assert.FatalIf(t, !found, "%s", "failed successor removed previously read evidence")
	}
	{
		_, scanned := l.scopes.scanned[root]
		assert.FatalIf(t, !scanned, "%s", "completed census was not marked scanned")
	}
}
