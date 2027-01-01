package loader

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoadPass_SourceReferenceChanges(t *testing.T) {
	t.Parallel()
	root, remote, nested := t.TempDir(), t.TempDir(), t.TempDir()
	source := &manifest.GitRepository{Namespace: "apps", Name: "bundle"}
	dependency := &manifest.GitRepository{Namespace: "apps", Name: "nested"}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
		Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"entry/base.yaml":  manifesttest.ManifestFile(manifesttest.Kustomization("apps", "base", "./routes")),
			"data/cm.yaml":     manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "ordinary", nil)),
			"local/owner.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "owner", "./")),
			"routes/owner.yaml": manifesttest.ManifestFile(manifesttest.KustomizationFrom(
				"apps", "owner", "./", manifesttest.GitSource(source.Namespace, source.Name),
			)),
		},
	})
	st.SetArtifact(source.Named(), &store.SourceArtifact{
		LocalPath: remote, FS: fstest.MapFS{
			"child.yaml": manifesttest.ManifestFile(manifesttest.KustomizationFrom(
				"apps", "child", "./payload", manifesttest.GitSource(dependency.Namespace, dependency.Name),
			)),
		},
	})
	st.SetArtifact(dependency.Named(), &store.SourceArtifact{
		LocalPath: nested, FS: fstest.MapFS{
			"leaf.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "leaf", "./payload")),
		},
	})
	l := New(st)
	t.Cleanup(l.Close)
	l.SourceRoot = root
	entry := filepath.Join(root, "entry")
	_, err := l.Load(t.Context(), entry, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	pass := l.NewPass()
	child, leaf := testutil.KustomizationID("apps", "child"), testutil.KustomizationID("apps", "leaf")
	loadAndCheck := func(want bool, paths ...string) {
		t.Helper()
		for _, path := range paths {
			_, loadErr := pass.Load(t.Context(), path, manifest.NamedResource{}, nil)
			assert.NoError(t, loadErr)
		}
		_, loaded := l.Index.Lookup(child)
		assert.Equal(t, loaded, want)
		_, loaded = l.Index.Lookup(leaf)
		assert.Equal(t, loaded, want)
	}
	loadAndCheck(true, entry, filepath.Join(root, "routes"), remote, nested)
	loadAndCheck(false, filepath.Join(root, "local"), filepath.Join(root, "data"), entry)
}

func TestAdmit_SourceKinds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind   string
		source runtime.Object
	}{
		{sourcev1.BucketKind, &sourcev1.Bucket{Name: "source", Spec: sourcev1.BucketSpec{BucketName: "fixtures", Endpoint: "minio.invalid"}}},
		{sourcev1.GitRepositoryKind, manifesttest.GitRepository("", "source", "https://example.invalid/repo.git")},
		{sourcev1.HelmChartKind, &sourcev1.HelmChart{Name: "source", Spec: sourcev1.HelmChartSpec{
			Chart: "demo", SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: sourcev1.HelmRepositoryKind, Name: "repo"},
		}}},
		{sourcev1.ExternalArtifactKind, &sourcev1.ExternalArtifact{Name: "source"}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"source.yaml"}}),
			)
			testutil.WriteManifests(t, root, "source.yaml", tc.source)
			l := loaderFixture(store.New(), nil)
			l.SourceRoot = root
			{
				_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
				assert.NoError(t, err)
			}
			raw := manifest.NamedResource{Group: sourcev1.GroupVersion.Group, Kind: tc.kind, Name: "source"}
			original := l.authoredObject(filepath.Join(root, "source.yaml"), raw).Obj

			assert.FatalIf(t, original == nil, "%s", "source not loaded")

			assert.NoError(t, l.Admit(t.Context(), root))
			projected := raw
			projected.Namespace = "apps"
			assert.FatalIf(t, l.Store.GetObject(projected) == nil, "projected source %s missing", projected)
			{
				_, ok := l.Index.Lookup(projected)
				assert.FatalIf(t, !ok, "projected source %s not indexed", projected)
			}

			assert.FatalIf(
				t,
				original.Named() != raw || l.Store.GetObject(raw) != nil,
				"%s",
				"raw source must remain immutable and leave the store",
			)

			{
				_, ok := l.Index.Lookup(raw)
				assert.FatalIf(t, ok, "%s", "stale raw source record")
			}
		})
	}
}

func TestAdmit_LateFallback(t *testing.T) {
	t.Parallel()
	for _, owned := range []bool{false, true} {
		t.Run(fmt.Sprintf("owned_%t", owned), func(t *testing.T) {
			t.Parallel()
			testAdmitLateFallbackCase(t, &owned)
		},
		)
	}
}

func TestAdmit_ProjectionLifetime(t *testing.T) {
	t.Parallel()
	t.Run("renamed_catalog_after_freeze", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		st := store.New()
		template := &kustomizev1.Kustomization{Name: "child", Namespace: "apps", Spec: kustomizev1.KustomizationSpec{
			Path: "./payload",
			PostBuild: &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "settings"}},
			},
		}}
		factory := &fluxopv1.ResourceSet{Name: "factory", Namespace: "apps", Spec: fluxopv1.ResourceSetSpec{
			InputsFrom: []fluxopv1.InputProviderReference{
				{Kind: fluxopv1.ResourceSetInputProviderKind, Name: "provider"},
			},
			ResourcesTemplate: manifesttest.Manifests(template),
		}}
		input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"entry/kustomization.yaml": {
				Data: []byte(
					manifesttest.YAML(types.Kustomization{NamePrefix: "built-", Resources: []string{"factory.yaml"}}),
				),
			},
			"entry/factory.yaml":         {Data: []byte(manifesttest.Manifests(factory))},
			"payload/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		}}
		st.SetArtifact(manifest.BootstrapSourceID, input)
		l := New(st)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})
		_, err := l.Load(t.Context(), filepath.Join(root, "entry"), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
		id := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "built-factory",
		}
		before := slices.Collect(l.References(id))
		assert.Equal(
			t,
			slices.ContainsFunc(before, func(ref manifest.Reference) bool { return ref.Name == "provider" }),
			true,
		)
		l.projectTemplates()
		child := testutil.KustomizationID("apps", "child")
		assert.Equal(
			t,
			slices.ContainsFunc(
				l.Index.Records[child].Productions,
				func(p manifest.Production) bool { return p.Owner == id },
			),
			true,
		)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
		assert.Equal(t, l.scopes, nil)
		assert.Equal(
			t,
			cmp.Diff(before, slices.Collect(l.References(id)), cmp.AllowUnexported(manifest.Reference{})),
			"",
		)
		assert.Equal(t, l.CatalogObject(id).Named(), id)
		_, authored := l.occurrence(id)
		assert.Equal(t, authored, false)
		assert.Equal(t, st.GetObject(id), nil)
		assert.Equal(t, st.GetObject(child), nil)
		assert.Equal(t, l.Index.Records[id].Builder, "")
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}},
		)
		l.mountSources()
		_, retained := l.catalogOccurrence(id)
		assert.Equal(t, retained, false)
		assert.Equal(t, st.GetObject(child), nil)
	})
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{NamePrefix: "pre-", NameSuffix: "-post", Resources: []string{"object.yaml"}},
		),
	)
	testutil.WriteManifests(t, root, "object.yaml", manifesttest.ConfigMap("", "before", nil))
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)},
	)
	l := New(st)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	before, err := l.Occurrences(t.Context(), root, "")
	assert.NoError(t, err)
	assert.Equal(t, len(before), 1)
	assert.Equal(t, before[0].Identity.Name, "pre-before-post")
	old := l.scopes
	assert.Equal(t, len(old.projections[0])+len(old.projections[1]), 1)
	oldProjections := old.projections
	testutil.WriteManifests(t, root, "object.yaml", manifesttest.ConfigMap("", "after", nil))
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)},
	)
	l.mountSources()
	assert.FatalIf(
		t,
		l.scopes == old || l.scopes == nil || l.scopes.projections[0] != nil || l.scopes.projections[1] != nil,
		"%s",
		"mounted replacement retained the old projection memo",
	)
	_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	after, err := l.Occurrences(t.Context(), root, "")
	assert.NoError(t, err)
	assert.Equal(t, len(after), 1)
	assert.Equal(t, after[0].Identity.Name, "pre-after-post")
	assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 1)
	assert.Equal(t, old.projections[0] == nil && old.projections[1] == nil, true)
	for scope, projections := range oldProjections {
		for key := range projections {
			if _, retained := l.scopes.projections[scope][key]; retained {
				t.Fatal("replacement reused an old projection input")
			}
		}
	}
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.Equal(t, l.scopes, nil)
	assert.Equal(t, before[0].Object.Named().Name, "before")
}

func testAdmitLateFallbackCase(t *testing.T, testCaseInput *bool,
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"apps/objects.yaml",
		&fluxopv1.ResourceSet{Name: "apps"},
		&fluxopv1.ResourceSetInputProvider{
			Name: "inputs",
			Spec: fluxopv1.ResourceSetInputProviderSpec{Type: fluxopv1.InputProviderStatic},
		},
		&sourcev1.HelmChart{
			Name: "chart",
			Spec: sourcev1.HelmChartSpec{
				Chart:     "app",
				SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: sourcev1.HelmRepositoryKind, Name: "repo"},
			},
		},
	)
	l := loaderFixture(store.New(), nil)
	l.SourceRoot = root
	if *testCaseInput {
		l.Store.AddObject(&manifest.Kustomization{Name: "owner", Namespace: "owner", Path: "./apps"})
	}
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "apps"))
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	for _, obj := range l.Store.ListObjects("", "") {
		if obj.Named().Kind == manifest.KindKustomization {
			continue
		}
		want := ""
		if obj.Named().Namespace != want {
			t.Errorf("%s namespace = %q, want %q", obj.Named().Kind, obj.Named().Namespace, want)
		}
	}
	_, err := l.Load(t.Context(), filepath.Join(root, "apps"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	l.Store.AddObject(
		&manifest.Kustomization{Name: "owner", Namespace: "owner", Path: "./apps", TargetNamespace: "media"},
	)
	assert.NoError(t, l.Admit(t.Context(), root))
	for _, id := range []manifest.NamedResource{
		{Group: fluxopv1.GroupVersion.Group, Kind: fluxopv1.ResourceSetKind, Namespace: "media", Name: "apps"},
		{Group: fluxopv1.GroupVersion.Group, Kind: fluxopv1.ResourceSetInputProviderKind, Namespace: "media", Name: "inputs"},
		{Group: sourcev1.GroupVersion.Group, Kind: sourcev1.HelmChartKind, Namespace: "media", Name: "chart"},
	} {
		assert.FatalIf(t, l.Store.GetObject(id) == nil, "late owner did not project %s", id)
		raw := id
		raw.Namespace = ""
		assert.FatalIf(t, l.Store.GetObject(raw) != nil, "late owner left raw %s", raw)
	}
}
