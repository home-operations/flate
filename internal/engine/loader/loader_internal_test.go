package loader

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_ExcludesWorkingTreeGeneratorsUnderPinnedClaim(t *testing.T) {
	t.Parallel()
	root, artifactDir := t.TempDir(), t.TempDir()
	s := store.New()
	sourceID := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "cluster",
	}
	s.AddObject(&manifest.Kustomization{
		Name:            "pinned",
		Namespace:       "flux-system",
		TargetNamespace: "apps",
		Path:            "./apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{
			Kind:      sourceID.Kind,
			Name:      sourceID.Name,
			Namespace: sourceID.Namespace,
		},
	})
	s.SetArtifact(
		sourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderCommit,
			LocalRoot: root,
			LocalPath: artifactDir,
			Key:       "pinned",
			Content:   "pinned",
			FS:        os.DirFS(artifactDir),
		},
	)
	l := loaderFixture(s, nil)
	l.SourceRoot = root
	l.documents = readerForTest(root)
	l.documents.views[artifactDir] = os.DirFS(artifactDir)
	admitForTest(s, root)
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "dirty", LiteralSources: []string{"value=dirty"}}},
			},
		),
	)
	testutil.WriteFile(
		t,
		artifactDir,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "pinned", LiteralSources: []string{"value=pinned"}}},
			},
		),
	)
	l.documents.read(filepath.Join(root, "apps"))
	l.documents.read(filepath.Join(artifactDir, "apps"))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "pinned"}
	object, ok := lookupDataForTest[*manifest.ConfigMap](t, s, id)
	if !ok || object.Data["value"] != "pinned" || len(s.ListObjects("", manifest.KindConfigMap)) != 0 {
		t.Fatalf("artifact lookup data=%+v, canonical maps=%v", object, s.ListObjects("", manifest.KindConfigMap))
	}
	want, err := filepath.Rel(root, filepath.Join(artifactDir, "apps", "kustomization.yaml"))
	{
		got := filesForTest(l.Index)[id]
		assert.FatalIf(
			t,
			err != nil || got != filepath.ToSlash(want),
			"artifact generator source=%q, want %q: %v",
			got,
			want,
			err,
		)
	}
}

func TestLoader_DiscoveryBootstrapScanSkipsCoveredDir(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                    string
		alias, listed, external bool
	}{
		{name: "same root"},
		{name: "external omitted", external: true},
		{name: "alias omitted", alias: true},
		{name: "alias listed", alias: true, listed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testLoaderDiscoveryBootstrapScanSkipsCoveredDirCase(
				t,
				&tc,
			)
		},
		)
	}
}

func TestLoader_DiscoveryBootstrapScanSkipsPatchFragment(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"./cm.yaml", "./entry.yaml"},
				Patches:    []types.Patch{{Path: "./patch.yaml"}},
			},
		),
	)
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("apps", "cm", nil))
	testutil.WriteManifests(
		t,
		dir,
		"apps/entry.yaml",
		manifesttest.KustomizationFrom("flux-system", "entry", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	patch := manifesttest.Kustomization("", "patch", "")
	patch.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind},
			Patch:  manifesttest.MergePatch(&helmv2.HelmRelease{Name: "not-used"}),
		},
	}
	testutil.WriteManifests(t, dir, "apps/patch.yaml", patch)

	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = dir
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}

	assert.ErrorIf(
		t,
		s.GetObject(testutil.KustomizationID("flux-system", "entry")) == nil,
		"real bootstrap-entry KS (has spec.path) must surface",
	)
	{
		got := s.GetObject(testutil.KustomizationID("", "patch"))
		assert.ErrorIf(
			t,
			got != nil,
			"path-less/source-less patch-fragment Kustomization must NOT be surfaced; got %v",
			got,
		)
	}
}

func TestLoader_Load(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteManifests(
		t,
		dir,
		"ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteManifests(t, dir, "cm.yaml", manifesttest.ConfigMap("ns", "cm", map[string]string{"k": "v"}))
	testutil.WriteFile(t, dir, "README.md", "ignored")

	s := store.New()
	l := New(s)
	n, err := loadForTest(t.Context(), t, l, dir)
	assert.FatalIf(t, err != nil, "Load: %v", err)
	if n != 1 || len(l.Index.Records) != 2 {
		t.Errorf("admitted %d objects with %d records, want 1 and 2", n, len(l.Index.Records))
	}
	{
		got := len(s.ListObjects(manifest.FluxKustomizeDomain, manifest.KindKustomization))
		assert.ErrorIf(t, got != 1, "expected 1 Kustomization, got %d", got)
	}
}

// TestLoader_FollowsEscapingDirResource pins the Biohazard healthcheck
// fix: a directory listed under `resources:` via a parent-escaping
// path is descended into, so a Flux Kustomization defined there reaches
// the store even though nothing points spec.path at it and a tree walk
// would never reach it (it's only a kustomize resources: include).
func TestLoader_FollowsEscapingDirResource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"../gate/"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"gate/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"ks.yaml"},
			},
		),
	)
	testutil.WriteManifests(t, root, "gate/ks.yaml", manifesttest.Kustomization("flux-system", "crds", "./blank"))

	s := store.New()
	l := loaderFixture(s, nil)
	l.SourceRoot = root
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "entry"))
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	assert.FatalIf(
		t,
		s.GetObject(testutil.KustomizationID("flux-system", "crds")) == nil,
		"%s",
		"escaping dir resource not followed: Kustomization flux-system/crds missing from store",
	)
}

// TestLoader_EscapingFileResourceStillRejected guards the asymmetry at
// the heart of the fix: directory resources may escape (descend-only),
// but a parent-escaping FILE resource gets opened, so the file policy's
// TOCTOU/path-traversal rejection must still apply.
func TestLoader_EscapingFileResourceStillRejected(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Resources:  []string{"../escape.yaml"},
			},
		),
	)
	testutil.WriteManifests(t, root, "escape.yaml", manifesttest.Kustomization("flux-system", "escaped", "./x"))

	s := store.New()
	l := loaderFixture(s, nil)
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "entry"))
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	assert.FatalIf(
		t,
		s.GetObject(testutil.KustomizationID("flux-system", "escaped")) != nil,
		"%s",
		"escaping FILE resource was loaded; the opened-path escape guard regressed",
	)
}

func TestLoader_SkipsChartTemplates(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, marker string
		chart        bool
	}{
		{name: "chart", marker: manifesttest.ChartMetadata("chart", "1.0.0"), chart: true},
		{name: "no marker"},
		{name: "manifest marker", marker: manifesttest.YAML(manifesttest.ConfigMap("ns", "marker", nil))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if tc.marker != "" {
				testutil.WriteFile(t, dir, "app/Chart.yaml", tc.marker)
			}
			for _, name := range []string{"templates", "crds"} {
				testutil.WriteManifests(
					t,
					dir,
					filepath.Join("app", name, "dependency.yaml"),
					manifesttest.KustomizationFrom("ns", name, "./app", manifesttest.GitSource("", "flux-system")),
				)
			}
			if tc.chart {
				testutil.WriteFile(t, dir, "app/templates/cm.yaml", `{{ if .Values.x }}foo: bar{{ end }}`)
			}
			testutil.WriteManifests(t, dir, "cm.yaml", manifesttest.ConfigMap("ns", "a", nil))
			l := New(store.New())
			t.Cleanup(l.Close)
			n, err := loadForTest(t.Context(), t, l, dir)
			assert.NoError(t, err)
			assert.Equal(t, l.IsFileIndexed(testutil.KustomizationID("ns", "templates")), !tc.chart)
			assert.Equal(t, l.IsFileIndexed(testutil.KustomizationID("ns", "crds")), !tc.chart)
			assert.Equal(t, len(retainedErrorsForTest(l)), 0)
			if tc.chart {
				assert.Equal(t, n, 0)
				assert.Equal(t, len(l.Index.Records), 1)
			}
		})
	}
}

func TestLoader_AdmitsDotDirs(t *testing.T) {
	t.Parallel()
	for _, name := range []string{".git", ".cache", ".hidden"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			testutil.WriteManifests(
				t,
				dir,
				filepath.Join(name, "hidden.yaml"),
				manifesttest.KustomizationFrom("ns", "hidden", "./hidden", manifesttest.GitSource("", "flux-system")),
			)
			testutil.WriteManifests(
				t,
				dir,
				"visible.yaml",
				manifesttest.KustomizationFrom("ns", "visible", "./visible", manifesttest.GitSource("", "flux-system")),
			)
			s := store.New()
			l := New(s)
			{
				_, err := loadForTest(t.Context(), t, l, dir)
				assert.FatalIf(t, err != nil, "Load: %v", err)
			}
			assert.ErrorIf(
				t,
				(s.GetObject(testutil.KustomizationID("ns", "hidden")) != nil) != (name != ".git"),
				"unexpected admission for %s/hidden.yaml", name,
			)
			assert.ErrorIf(
				t,
				s.GetObject(testutil.KustomizationID("ns", "visible")) == nil,
				"%s",
				"root manifest was skipped",
			)
		})
	}
}

// A directory whose kustomization.yaml declares `kind: Component` is
// a template fragment — parents reference it via spec.components and
// kustomize materializes it at parent-render time. flate's standalone
// loader must skip such subtrees, otherwise unresolved template names
// (e.g. `${APP}-db`) land in the store as bogus standalone resources.
func TestLoader_SkipsKustomizeComponentSubtree(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "components/db/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}))
	owner := manifesttest.KustomizationFrom(
		"ns",
		"${APP}-db",
		"./does/not/matter",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "components/db/template.yaml", owner)
	testutil.WriteManifests(t, dir, "apps/cm.yaml", manifesttest.ConfigMap("ns", "real", nil))
	s := store.New()
	l := New(s)
	n, err := loadForTest(t.Context(), t, l, dir)
	assert.FatalIf(t, err != nil, "Load: %v", err)
	if n != 0 || len(l.Index.Records) != 1 {
		t.Errorf("admitted %d objects with records %v, want only the real ConfigMap indexed", n, l.Index.Records)
	}
	{
		got := s.GetObject(testutil.KustomizationID("ns", "${APP}-db"))
		assert.ErrorIf(t, got != nil, "Component-subtree resource should not be loaded; got %v", got)
	}
}

func TestLoader_SkipsKustomizeComponent_JSONForm(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "components/foo/Kustomization",
		manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}))
	owner := manifesttest.KustomizationFrom(
		"ns",
		"${APP}-leak",
		"./irrelevant",
		manifesttest.GitSource("", "flux-system"),
	)
	owner.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "components/foo/leak.yaml", owner)
	s := store.New()
	l := loaderFixture(s, nil)
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	got := s.GetObject(testutil.KustomizationID("ns", "${APP}-leak"))
	assert.ErrorIf(t, got != nil, "Component subtree leaked a templated KS: %v", got)
}

// TestLoader_ForeignComponentKindIsNotSkipped pins the apiVersion
// gate on the Component detection: a CR with `kind: Component` but a
// non-kustomize apiVersion (e.g. someone's operator's custom CR) MUST
// NOT be treated as a kustomize Component fragment — the subtree
// would silently be skipped and any Flux resources inside vanish from
// the load. Use a kustomization.yaml as the carrier so descend's
// readKustomization picks it up.
func TestLoader_ForeignComponentKindIsNotSkipped(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Foreign Component CR shaped exactly like the kustomize one
	// except for apiVersion. With the kind-only check, descend would
	// short-circuit and the sibling KS would never load.
	testutil.WriteFile(
		t,
		dir,
		"addons/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: "example.com/v1alpha1",
				Kind:       types.ComponentKind,
				Resources:  []string{"./ks.yaml"},
			},
		),
	)
	addons := manifesttest.KustomizationFrom(
		"flux-system",
		"addons",
		"./addons",
		manifesttest.GitSource("", "flux-system"),
	)
	addons.Spec.Interval.Duration = time.Hour
	testutil.WriteManifests(t, dir, "addons/ks.yaml", addons)
	s := store.New()
	l := loaderFixture(s, nil)
	{
		_, err := loadForTest(context.Background(), t, l, dir)
		assert.FatalIf(t, err != nil, "Load: %v", err)
	}
	got := s.GetObject(testutil.KustomizationID("flux-system", "addons"))
	assert.ErrorIf(
		t,
		got == nil,
		"%s",
		"foreign 'kind: Component' (non-kustomize apiVersion) silently skipped sibling KS — Component gate fired without apiVersion check",
	)
}

func TestLoader_GeneratorDataFiles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  []manifest.NamedResource
	}{
		{
			name: "SkipsConfigMapGeneratorDataFile",
			files: map[string]string{
				"kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind, Resources: []string{"./helmrelease.yaml"}, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "notifier-configmap", FileSources: []string{"hooks.yaml=./resources/hooks.yaml"}}}}),
				"helmrelease.yaml":   manifesttest.YAML(&helmv2.HelmRelease{Name: "notifier", Namespace: "default", Spec: helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "foo", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "r", Namespace: "ns"}}}}}),
				"resources/hooks.yaml": `---
- id: radarr-pushover
  execute-command: /config/radarr-pushover.sh
- id: seerr-pushover
  execute-command: /config/seerr-pushover.sh
`,
			},
			want: []manifest.NamedResource{testutil.HelmReleaseID("default", "notifier")},
		},
		{
			name: "SkipsSecretGeneratorDataFile",
			files: map[string]string{
				"kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind, SecretGenerator: []types.SecretArgs{{Name: "tls-bundle", FileSources: []string{"raw.yaml=./data/raw.yaml"}}}}),
				"data/raw.yaml":      "this: is: not: valid: yaml: ::\n",
			},
			want: nil,
		},
		{
			name: "GeneratorFilesKeyParsing",
			files: map[string]string{
				"kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "with-keys", FileSources: []string{"keyed=./data/keyed.yaml", "./data/unkeyed.yaml"}}}}),
				"data/keyed.yaml":    manifesttest.YAML([]map[string]string{{"top": "level"}, {"seq": "here"}}),
				"data/unkeyed.yaml":  manifesttest.YAML([]map[string]string{{"another": "top"}, {"level": "seq"}}),
			},
			want: nil,
		},
		{
			name: "ResourceWinsOverGenerator",
			files: map[string]string{
				"kustomization.yaml": manifesttest.YAML(types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind, Resources: []string{"./shared.yaml"}, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "also-used-as-data", FileSources: []string{"./shared.yaml"}}}}),
				"shared.yaml":        manifesttest.YAML(manifesttest.ConfigMap("ns", "shared", nil)),
			},
			want: []manifest.NamedResource{{Kind: manifest.KindConfigMap, Namespace: "ns", Name: "shared"}},
		},
		{
			name: "NestedKustomizationDataFile",
			files: map[string]string{
				"apps/notifier/kustomization.yaml":   manifesttest.YAML(types.Kustomization{APIVersion: types.KustomizationVersion, Kind: types.KustomizationKind, Resources: []string{"./manifest.yaml"}, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "cm", FileSources: []string{"hooks.yaml=./resources/hooks.yaml"}}}}),
				"apps/notifier/resources/hooks.yaml": `- id: a\n- id: b\n`,
				"apps/notifier/manifest.yaml":        manifesttest.YAML(manifesttest.ConfigMap("ns", "real", nil)),
			},
			want: []manifest.NamedResource{{Kind: manifest.KindConfigMap, Namespace: "ns", Name: "real"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			for path, content := range tc.files {
				testutil.WriteFile(t, dir, path, content)
			}
			l := New(store.New())
			n, err := loadForTest(t.Context(), t, l, dir)
			assert.FatalIf(t, err != nil, "Load: %v", err)
			if n != 0 || len(l.Index.Records) != len(tc.want) || len(retainedErrorsForTest(l)) != 0 {
				t.Fatalf(
					"generator scan: admitted=%d records=%v errors=%v, want %v",
					n,
					l.Index.Records,
					retainedErrorsForTest(l),
					tc.want,
				)
			}
			for _, id := range tc.want {
				{
					_, ok := l.Index.Lookup(id)
					assert.ErrorIf(t, !ok, "resource %v must still be indexed", id)
				}
			}
		})
	}
}

func testLoaderDiscoveryBootstrapScanSkipsCoveredDirCase(
	t *testing.T,
	testCaseInput *struct {
		name     string
		alias    bool
		listed   bool
		external bool
	},
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "apps/test/kustomization.yaml", manifesttest.Resources("network"))
	resources := manifesttest.Resources("ns.yaml", "echo.yaml") + "# - ks.yaml\n"
	if testCaseInput.listed {
		resources = manifesttest.Resources("ns.yaml", "echo.yaml", "ks.yaml")
	}
	testutil.WriteFile(t, root, "apps/test/network/kustomization.yaml", resources)
	testutil.WriteManifests(t, root, "apps/test/network/ns.yaml", &corev1.Namespace{Name: "network"})
	testutil.WriteManifests(
		t,
		root,
		"apps/test/network/echo.yaml",
		manifesttest.KustomizationFrom(
			"network",
			"echo",
			"./apps/base/echo",
			manifesttest.GitSource("flux-system", "cluster"),
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/test/network/ks.yaml",
		manifesttest.KustomizationFrom(
			"network",
			"tunnel",
			"./apps/base/tunnel",
			manifesttest.GitSource("flux-system", "cluster"),
		),
	)
	st := store.New()
	l := loaderFixture(st, nil)
	l.SourceRoot = root
	parent := &manifest.Kustomization{Name: "cluster-apps", Namespace: "flux-system", Path: "apps/test"}
	if testCaseInput.alias {
		testutil.WriteManifests(
			t,
			root,
			"flux/parent.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"cluster-apps",
				"./apps/test",
				manifesttest.GitSource("", "cluster"),
			),
		)
		location, err := gitrepo.Locate(t.Context(), root, root)
		assert.NoError(t, err)
		inputDirectory, err := gittree.OpenDirectory(t.Context(), location)
		assert.NoError(t, err)
		input := inputDirectory.Artifact()
		assert.NoError(t, inputDirectory.Close())
		st.SetArtifact(manifest.BootstrapSourceID, input)
		view, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Source, Current: input.FS},
		)
		assert.NoError(t, err)
		source := &manifest.GitRepository{Name: "cluster", Namespace: "flux-system", URL: "file://" + root}
		st.AddObject(source)
		st.SetArtifact(
			source.Named(),
			&store.SourceArtifact{
				LocalRoot: root,
				LocalPath: filepath.Join(t.TempDir(), "alias"),
				Provider:  store.ProviderAlias,
				FS:        view,
			},
		)
		_, err = loadForTest(t.Context(), t, l, filepath.Join(root, "flux"))
		assert.NoError(t, err)
		parent, _ = st.Get[*manifest.Kustomization](parent.Named())
		assert.FatalIf(t, parent == nil, "%s", "bootstrap parent was not loaded")
	} else {
		if testCaseInput.external {
			source := &manifest.GitRepository{
				Name:      "cluster",
				Namespace: "flux-system",
				URL:       "https://github.com/example/other",
			}
			st.AddObject(source)
			parent.SourceRef = kustomizev1.CrossNamespaceSourceReference{
				Kind:      manifest.KindGitRepository,
				Name:      source.Name,
				Namespace: source.Namespace,
			}
		}
		st.AddObject(parent)
	}
	sourceRoot := SourceView(st, parent.SourceID(), root).Path
	if sourceRoot != "" {
		_, err := loadForTest(t.Context(), t, l, filepath.Join(sourceRoot, parent.Path))
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	for _, child := range []struct {
		name string
		want bool
	}{{"echo", true}, {"tunnel", testCaseInput.listed}} {
		id := testutil.KustomizationID("network", child.name)
		{
			got := st.GetObject(
				id,
			) != nil
			assert.ErrorIf(
				t,
				got != (child.want && testCaseInput.alias),
				"Store admission for %s = %v, want %v",
				child.name,
				got,
				child.want,
			)
		}
		{
			_, got := l.Index.Lookup(id)
			want := child.want && !testCaseInput.external
			assert.ErrorIf(t, got != want, "Index admission for %s = %v, want %v", child.name, got, want)
		}
	}
}
