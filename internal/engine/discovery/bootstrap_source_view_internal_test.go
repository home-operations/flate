package discovery

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/testutil"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEntrySourceView_BucketIgnore(t *testing.T) {
	t.Parallel()
	input := &store.SourceArtifact{
		LocalPath: t.TempDir(),
		FS: fstest.MapFS{
			"apps/first.yaml":  {},
			"apps/second.yaml": {},
		},
	}
	bucket := &manifest.Bucket{Name: "bucket", Namespace: "sources"}
	bucket.Ignore = new("/apps/first.yaml")
	a := Admission{aliasViews: sourceViews{}}
	candidate := entryResolution{object: bucket, input: input, provider: store.ProviderAlias}
	first, firstKey, err := a.entrySourceView(t.Context(), &candidate)
	assert.NoError(t, err)
	assert.Equal(t, first.Extent, store.ExtentFiltered)
	_, err = fs.Stat(first.FS, "apps/first.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	_, err = fs.Stat(first.FS, "apps/second.yaml")
	assert.NoError(t, err)

	a.aliasViews.remember(firstKey, first)
	changed := *bucket
	changed.Ignore = new("/apps/second.yaml")
	candidate.object = &changed
	second, secondKey, err := a.entrySourceView(t.Context(), &candidate)
	assert.NoError(t, err)
	assert.Equal(t, secondKey.mount == firstKey.mount, false)
	assert.Equal(t, second.FS == first.FS, false)
	_, err = fs.Stat(second.FS, "apps/first.yaml")
	assert.NoError(t, err)
	_, err = fs.Stat(second.FS, "apps/second.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
}

func TestEntrySourceView_CacheCompatibility(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		provider      store.SourceProvider
		differentMode bool
	}{
		{"same provider with include", store.ProviderAlias, true},
		{"other provider with include", store.ProviderInput, true},
		{"other provider with new input", store.ProviderInput, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &store.SourceArtifact{
				LocalPath: t.TempDir(),
				FS: fstest.MapFS{
					".sourceignore":      {Data: []byte("/apps/excluded.yaml\n")},
					"apps/excluded.yaml": {},
					"apps/control.yaml":  {},
				},
			}
			repo := &manifest.GitRepository{Name: "git", Namespace: "sources"}
			a := Admission{aliasViews: sourceViews{}}
			candidate := entryResolution{object: repo, git: repo, input: input, provider: store.ProviderAlias}
			first, firstKey, err := a.entrySourceView(t.Context(), &candidate)
			assert.NoError(t, err)
			_, err = fs.Stat(first.FS, "apps/excluded.yaml")
			assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
			a.aliasViews.remember(firstKey, first)

			candidate.provider = tc.provider
			if tc.differentMode {
				including := *repo
				including.Include = []sourcev1.GitRepositoryInclude{
					{GitRepositoryRef: manifest.LocalObjectReference{Name: "included"}},
				}
				candidate.object, candidate.git = &including, &including
			} else {
				candidate.input = &store.SourceArtifact{
					LocalPath: input.LocalPath,
					FS:        fstest.MapFS{"apps/excluded.yaml": {}, "apps/control.yaml": {}},
				}
			}
			second, secondKey, err := a.entrySourceView(t.Context(), &candidate)
			assert.NoError(t, err)
			assert.Equal(t, second.FS == first.FS, false)
			assert.Equal(t, secondKey.mount == firstKey.mount, tc.provider == store.ProviderAlias)
			assert.Equal(t, secondKey.input, candidate.input)
			assert.Equal(t, secondKey.mode == firstKey.mode, !tc.differentMode)
			_, err = fs.Stat(second.FS, "apps/excluded.yaml")
			assert.NoError(t, err)
			_, err = fs.Stat(second.FS, "apps/control.yaml")
			assert.NoError(t, err)
		})
	}
}

func TestResolveEntrySources_Identity(t *testing.T) {
	t.Parallel()
	t.Run("real supplied source", func(t *testing.T) {
		t.Parallel()
		const root = "/virtual/supplied-source"
		st := store.New()
		st.SetArtifact(manifest.BootstrapSourceID,
			&store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				FS:        fstest.MapFS{"apps/file": {Data: []byte("input")}},
			})
		l := loader.New(st)
		src := &manifest.GitRepository{Name: "external", Namespace: "apps", URL: "https://fixture.invalid/external"}
		l.AdmitDeclarations([]store.Declaration{{Obj: src, Role: store.SuppliedDeclaration}})
		for _, name := range []string{"first", "second"} {
			st.AddObject(&manifest.Kustomization{
				Name:      name,
				Namespace: "apps",
				Path:      "./apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository,
					Name: src.Name,
				},
			})
		}
		d := Session{cfg: Config{Path: root, Store: st}, loader: l}
		count, err := d.resolveTestSources(t.Context(), true)
		if err != nil || count != 0 || st.GetObject(src.Named()) != src ||
			st.GetArtifact(src.Named(), store.ArtifactContent) != nil {
			t.Fatalf("real source became an alias: count=%d err=%v", count, err)
		}
	})

	for _, tc := range []struct {
		kind, group, namespace, name, path string
		want                               bool
	}{
		{manifest.KindGitRepository, manifest.SourceDomain, "flux-system", "source", "", true},
		{manifest.KindOCIRepository, manifest.SourceDomain, "other", "source", "", true},
		{manifest.KindBucket, manifest.SourceDomain, "other", "source", "", true},
		{manifest.KindHelmRepository, manifest.SourceDomain, "other", "source", "", false},
		{manifest.KindExternalArtifact, manifest.SourceDomain, "other", "source", "", false},
		{manifest.KindGitRepository, "wrong.group", "other", "source", "", false},
		{manifest.KindGitRepository, manifest.SourceDomain, "", "source", "", false},
		{manifest.KindGitRepository, manifest.SourceDomain, "other", "", "", false},
		{"", "", "other", "", "./apps", false},
		{manifest.KindOCIRepository, manifest.SourceDomain, "other", "", "./apps", false},
	} {
		t.Run(tc.kind+"/"+tc.group+"/"+tc.namespace+"/"+tc.name+"/"+tc.path, func(t *testing.T) {
			t.Parallel()
			testResolveEntrySourcesIdentityCase(t, &tc)
		},
		)
	}
	for _, tc := range []struct {
		name string
		obj  manifest.BaseManifest
		want bool
	}{
		{
			name: "chart reference without path fact",
			obj: &manifest.HelmRelease{
				Name: "release", Namespace: "apps",
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "source"},
			},
		},
		{
			name: "artifact reference without path fact",
			want: true,
			obj: &manifest.RawObject{
				APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Name: "generator", Namespace: "apps",
				Spec: map[string]any{"sources": []any{map[string]any{"kind": manifest.KindOCIRepository, "name": "source"}}},
			},
		},
		{
			name: "loader witness without path fact",
			obj: &manifest.RawObject{
				APIVersion: manifest.FluxKustomizeDomain + "/v1", Kind: manifest.KindKustomization, Name: "lookalike", Namespace: "apps",
				Spec: map[string]any{"path": ".", "sourceRef": map[string]any{"kind": manifest.KindOCIRepository, "name": "source"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testResolveEntrySourcesIdentityCase2(t, &tc)
		},
		)
	}
	for _, scenario := range []string{"supplied", "preseeded", "disk"} {
		t.Run("input precedence/"+scenario, func(t *testing.T) {
			t.Parallel()
			testResolveEntrySourcesIdentityCase3(t, &scenario)
		},
		)
	}
	t.Run(
		"separate identities",
		func(t *testing.T) { t.Parallel(); testResolveEntrySourcesIdentitySeparateIdentities(t) },
	)
}

func testResolveEntrySourcesIdentityCase(t *testing.T, testCaseInput *struct {
	kind string

	group     string
	namespace string
	name      string
	path      string
	want      bool
},
) {
	t.Helper()

	root := filepath.Join(t.TempDir(), ".flate-base", "missing")
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			LocalRoot: root,
			FS:        fstest.MapFS{"apps/file": {Data: []byte("input")}},
		},
	)
	ref := kustomizev1.CrossNamespaceSourceReference{Kind: testCaseInput.kind, Name: testCaseInput.name}
	if testCaseInput.group != "" {
		ref.APIVersion = testCaseInput.group + "/v1"
	}
	ks := &manifest.Kustomization{
		Name:      "apps",
		Namespace: testCaseInput.namespace,
		Path:      testCaseInput.path,
		SourceRef: ref,
	}
	st.AddObject(ks)
	d := Session{cfg: Config{Path: root, Store: st}}
	count, err := d.resolveTestSources(t.Context(), true)

	assert.FatalIf(t, err != nil || (count == 1) != testCaseInput.want, "resolution = %d, %v", count, err)

	obj := st.GetObject(ks.SourceID())

	assert.FatalIf(t, testCaseInput.want && (obj == nil || obj.Named() != ks.SourceID()) ||
		!testCaseInput.want &&
			(obj != nil || st.GetArtifact(ks.SourceID(), store.ArtifactContent) != nil), "identity = %v", obj)
}

func testResolveEntrySourcesIdentityCase2(t *testing.T, testCaseInput *struct {
	name string

	obj  manifest.BaseManifest
	want bool
},
) {
	t.Helper()

	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			LocalRoot: root,
			FS:        fstest.MapFS{"file": {}},
		},
	)
	st.AddObject(testCaseInput.obj)
	d := Session{cfg: Config{Path: root, Store: st}, loader: loader.New(st)}
	count, err := d.resolveTestSources(t.Context(), true)

	assert.FatalIf(
		t,
		err != nil || (count == 1) != testCaseInput.want,
		"generic reference resolution = %d, %v",
		count,
		err,
	)

	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "source",
	}
	artifact, ok := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)

	assert.FatalIf(
		t, testCaseInput.
			want && (!ok || artifact.LocalRoot != root || st.GetObject(id).Named() != id) ||
			!testCaseInput.want &&
				(ok || st.GetObject(id) != nil), "generic reference identity or root changed: %+v",
		artifact,
	)
}

func testResolveEntrySourcesIdentityCase3(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	root := filepath.Join(t.TempDir(), ".flate-base", "missing")
	seedRoot := filepath.Join(t.TempDir(), "preseeded")
	st := store.New()
	supplied := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		LocalRoot: root,
		FS:        fstest.MapFS{"file": {Data: []byte("supplied")}},
	}
	preseeded := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: seedRoot,
		LocalRoot: seedRoot,
		FS:        fstest.MapFS{"file": {Data: []byte("preseeded")}},
	}
	cfg := Config{Store: st, SelfURLs: []string{"https://example.test/cluster"}}
	want := supplied
	switch *testCaseInput {
	case "supplied":
		cfg.Input = supplied
		st.SetArtifact(manifest.BootstrapSourceID, preseeded)
	case "preseeded":
		st.SetArtifact(manifest.BootstrapSourceID, preseeded)
		want = preseeded
	case "disk":
		cfg.Path = t.TempDir()
		testutil.WriteFile(t, cfg.Path, "file", "disk")
		want = nil
	}
	source := &manifest.GitRepository{Name: "cluster", Namespace: "flux-system", URL: cfg.SelfURLs[0]}
	st.AddObject(source)
	d := Session{cfg: cfg}

	{
		_, err := d.resolveTestSources(t.Context(), true)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	got := st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact)
	if d.cfg.Path != got.LocalPath {
		t.Fatalf("scan coordinate = %q, want admitted root %q", d.cfg.Path, got.LocalPath)
	}

	assert.FatalIf(t, want != nil && got != want, "bootstrap = %+v, want authoritative %+v", got, want)

	body, err := fs.ReadFile(got.FS, "file")

	assert.FatalIf(
		t,
		err != nil || string(body) != (*testCaseInput),
		"bootstrap bytes = %q, %v, want %s",
		body,
		err, (*testCaseInput),
	)

	assert.FatalIf(t, st.GetObject(source.Named()) != source, "%v", "authored source replaced")

	alias := st.GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)

	assert.FatalIf(t, alias.ContentFingerprint == nil, "%v", "alias content fingerprint is absent")

	fingerprint, err := alias.ContentFingerprint(t.Context(), alias.FS)

	assert.FatalIf(
		t,
		err != nil || fingerprint == "",
		"alias callback did not identify admitted bytes: %q, %v",
		fingerprint,
		err,
	)

	assert.FatalIf(
		t,
		want != nil && want.ContentFingerprint != nil,
		"%v",
		"SDK bootstrap must not supply the alias fingerprint",
	)

	body, err = fs.ReadFile(alias.FS, "file")
	if err != nil || string(body) != (*testCaseInput) || alias.Key != "" {
		t.Fatalf("alias bytes = %q, %v; key = %q", body, err, alias.Key)
	}
	if want != nil {
		{
			_, err := os.Stat(want.LocalPath)
			assert.FatalIf(
				t,
				!errors.Is(err, fs.ErrNotExist),
				"synthetic label unexpectedly exists: %v",
				err,
			)
		}
	}
}
