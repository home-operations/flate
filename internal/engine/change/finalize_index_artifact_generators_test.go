package change_test

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_ArtifactGenerators(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, resources, scan string
		component, alias      bool
	}{
		{"generator_first", "generator.yaml, consumer.yaml", ".", false, false},
		{"consumer_first", "consumer.yaml, generator.yaml", ".", false, false},
		{"component_full", "consumer.yaml", ".", true, false},
		{"component_changed_only", "consumer.yaml", "apps", true, false},
		{"component_input_alias", "consumer.yaml", "apps", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testFinalizeIndexArtifactGeneratorsCase(t, &tc)
		},
		)
	}
}

func detectChanges(tb testing.TB, before, after []string) *change.Set {
	tb.Helper()
	inputs := [2]*store.SourceArtifact{}
	for side, paths := range [2][]string{before, after} {
		files := fstest.MapFS{}
		for _, file := range paths {
			files[filepath.ToSlash(file)] = &fstest.MapFile{Data: []byte{byte(side)}}
		}
		inputs[side] = &store.SourceArtifact{FS: files}
	}
	changes, err := change.Detect(tb.Context(), inputs[0], inputs[1], change.DetectConfig{})
	if err != nil {
		tb.Fatal(err)
	}
	return changes
}

func admitForFilter(s *store.Store, root string) {
	s.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{
			Provider:  store.ProviderInput,
			Kind:      manifest.KindGitRepository,
			LocalPath: root,
			LocalRoot: root,
			FS:        os.DirFS(root),
		},
	)
}

func ownersForFilter(index *manifest.DiscoveryIndex, file string) []manifest.NamedResource {
	ownersOfFileResult := index.OwnersOfFile(file)
	owners := ownersOfFileResult.Owners
	return owners
}

func rendererForFilter(t *testing.T, l *loader.Loader, root string) *manifest.DiscoveryIndex {
	t.Helper()
	admitForFilter(l.Store, root)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	return l.Index
}

type readerForFilter struct {
	fs.FS

	missing string
	opens   int
}

func (f *readerForFilter) Open(name string) (fs.File, error) {
	if name == f.missing {
		f.opens++
	}
	return f.FS.Open(name)
}

func (f *readerForFilter) Stat(name string) (fs.FileInfo, error) {
	return fs.Stat(f.FS, name)
}

func snapshotIndexForFilter(index *manifest.DiscoveryIndex) manifest.DiscoveryIndex {
	snapshot := *index
	snapshot.Records = maps.Clone(index.Records)
	for id, r := range snapshot.Records { //nolint:gocritic // Map iteration preserves the value snapshot without an extra lookup.
		r.Refs = slices.Clone(r.Refs)
		r.Productions = slices.Clone(r.Productions)
		snapshot.Records[id] = r
	}
	snapshot.Claims = maps.Clone(index.Claims)
	for file, ids := range snapshot.Claims {
		snapshot.Claims[file] = slices.Clone(ids)
	}
	snapshot.Readers = maps.Clone(index.Readers)
	for file, ids := range snapshot.Readers {
		snapshot.Readers[file] = slices.Clone(ids)
	}

	return snapshot
}

func assertFilterIndexForTest(t *testing.T, got, want *manifest.DiscoveryIndex) {
	t.Helper()

	{
		diff := cmp.Diff(want, got, cmp.Comparer(manifest.Equal))
		assert.ErrorIf(t, diff != "", "discovery index differs (-want +got):\n%s", diff)
	}
}

func TestFinalizeIndex_StaticArtifactGeneratorConsumer(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"entry/generator.yaml",
		&watcherv1.ArtifactGenerator{
			Name:      "generator",
			Namespace: "apps",
			UID:       "authored",
			Spec: watcherv1.ArtifactGeneratorSpec{
				Sources: []watcherv1.SourceReference{
					{Alias: "foreign", Kind: sourcev1.OCIRepositoryKind, Name: "foreign", Namespace: "external"},
					{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "input"},
				},
				PathPattern:     "@repo/{app}",
				OutputArtifacts: []watcherv1.OutputArtifact{{Name: "app-{app}"}},
			},
		},
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/consumer.yaml",
		manifesttest.KustomizationFrom(
			"apps",
			"consumer",
			"./leaf",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "app-api"},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/other.yaml",
		manifesttest.KustomizationFrom(
			"other",
			"other",
			"./leaf",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "app-other"},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"entry/foreign-owner.yaml",
		manifesttest.KustomizationFrom("flux-system", "foreign-owner", "./apps", manifesttest.GitSource("", "foreign")),
	)
	view := filepath.Join(root, "views", "foreign")
	testutil.WriteFile(t, view, "apps/kustomization.yaml", manifesttest.Resources("consumer.yaml"))
	testutil.WriteManifests(
		t,
		view,
		"apps/consumer.yaml",
		manifesttest.KustomizationFrom(
			"apps",
			"foreign",
			"./leaf",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "app-foreign"},
		),
	)
	s := store.New()
	admitForFilter(s, root)
	source := &manifest.GitRepository{Name: "foreign", Namespace: "flux-system"}
	s.AddObject(source)
	s.SetArtifact(
		source.Named(),
		&store.SourceArtifact{
			LocalRoot: root,
			LocalPath: view,
			Key:       "foreign-pin",
			Content:   "foreign-pin",
			FS:        os.DirFS(view),
		},
	)
	l := loader.New(s)
	l.SourceRoot = root
	for _, scan := range []string{filepath.Join(root, "entry"), view} {
		{
			_, err := l.Load(t.Context(), scan, manifest.NamedResource{}, nil)
			assert.FatalIf(t, err != nil, "%v", err)
		}
	}

	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	generator := manifest.NamedResource{
		Group:     watcherv1.GroupVersion.Group,
		Kind:      watcherv1.ArtifactGeneratorKind,
		Namespace: "apps",
		Name:      "generator",
	}
	output := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "app-api",
	}
	record, _ := l.Index.Lookup(generator)
	assert.Diff(t, record.Refs, []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "external", Name: "foreign"},
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "input"},
	})
	assert.Diff(
		t,
		s.Productions(output, l.Index),
		[]manifest.Production{
			{
				Owner:       generator,
				Declaration: generator,
				Authored:    generator,
				Source:      manifest.BootstrapSourceID,
				File:        "entry/generator.yaml",
			},
		},
	)
	for _, unrelated := range []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "other", Name: "app-other"},
		{Group: manifest.SourceDomain, Kind: manifest.KindExternalArtifact, Namespace: "apps", Name: "app-foreign"},
	} {
		assert.FatalIf(t, slices.ContainsFunc(
			s.Productions(unrelated, l.Index),
			func(p manifest.Production) bool { return p.Declaration == generator },
		), "static declaration escaped its namespace or source view: %s", unrelated)
	}
	filter := admissiontest.Decision(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{"entry/consumer.yaml"}, []string{"entry/consumer.yaml"}),
			Index:     l.Index,
			Inventory: s,
			Root:      "",
		},
	)
	assert.Equal(t, filter.Reconcile(generator), true)
	assert.Equal(t, filter.Reconcile(testutil.KustomizationID("apps", "consumer")), true)
	assert.Equal(t, filter.Reconcile(testutil.KustomizationID("other", "other")), false)
	assert.Equal(t, filter.Reconcile(testutil.KustomizationID("apps", "foreign")), false)
}

func testFinalizeIndexArtifactGeneratorsCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		resources string
		scan      string
		component bool
		alias     bool
	},
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.Resources(
			append(strings.Split(testCaseInput.resources, ", "), "routed.yaml", "unrelated.yaml")...),
	)
	generatorFile := "apps/generator.yaml"
	if testCaseInput.component {
		generatorFile = "shared/generator.yaml"
		testutil.WriteFile(
			t,
			root,
			"shared/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					APIVersion: types.ComponentVersion,
					Kind:       types.ComponentKind,
					Resources:  []string{"generator.yaml"},
				},
			),
		)
	}
	testutil.WriteManifests(
		t,
		root,
		generatorFile,
		&watcherv1.ArtifactGenerator{
			Name:      "generator",
			Namespace: "authored",
			UID:       "authored",
			Spec: watcherv1.ArtifactGeneratorSpec{
				Sources: []watcherv1.SourceReference{
					{Alias: "foreign", Kind: sourcev1.OCIRepositoryKind, Name: "foreign", Namespace: "external"},
					{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "input"},
					{Alias: "bucket", Kind: sourcev1.BucketKind, Name: "bucket", Namespace: "storage"},
				},
				PathPattern: "@repo/apps/{app}",
				OutputArtifacts: []watcherv1.OutputArtifact{
					{Name: "app-{app}", InputsFrom: "@repo/settings/{app}.yaml"},
					{Name: "fixed", Namespace: "delivery"},
					{Name: "namespace-only", Namespace: "delivery-{app}"},
				},
			},
		},
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/consumer.yaml",
		manifesttest.KustomizationFrom(
			"authored",
			"consumer",
			"./leaf",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "app-api"},
		),
	)
	for _, consumer := range []struct{ name, namespace string }{{"routed", "delivery-api"}, {"unrelated", "elsewhere"}} {
		testutil.WriteManifests(
			t,
			root,
			"apps/"+consumer.name+".yaml",
			manifesttest.KustomizationFrom(
				"authored",
				consumer.name,
				"./leaf",
				kustomizev1.CrossNamespaceSourceReference{
					Kind:      sourcev1.ExternalArtifactKind,
					Name:      "namespace-only",
					Namespace: consumer.namespace,
				},
			),
		)
	}

	s := store.New()
	source := manifest.BootstrapSourceID
	if testCaseInput.alias {
		repository := &manifest.GitRepository{Name: "alias", Namespace: "flux-system"}
		source = repository.Named()
		s.AddObject(repository)
		s.SetArtifact(
			source,
			&store.SourceArtifact{
				LocalRoot: root,
				LocalPath: filepath.Join(t.TempDir(), "alias"),
				Provider:  store.ProviderAlias,
				FS:        os.DirFS(root),
			},
		)
	}
	for _, ns := range []string{"apps", "staging"} {
		owner := &manifest.Kustomization{
			Name:            ns,
			Namespace:       "flux-system",
			Path:            "./apps",
			TargetNamespace: ns,
		}
		if testCaseInput.alias {
			owner.SourceRef = kustomizev1.CrossNamespaceSourceReference{
				Kind:      source.Kind,
				Name:      source.Name,
				Namespace: source.Namespace,
			}
		}
		if testCaseInput.component {
			owner.Components = []string{"../shared"}
		}
		s.AddObject(owner)
	}
	l := loader.New(s)
	l.SourceRoot = root
	admitForFilter(s, root)

	{
		_, err := l.Load(t.Context(), filepath.Join(root, testCaseInput.scan), manifest.NamedResource{}, nil)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	idx := l.Index
	for _, ns := range []string{"apps", "staging"} {
		generator := manifest.NamedResource{
			Group:     watcherv1.GroupVersion.Group,
			Kind:      watcherv1.ArtifactGeneratorKind,
			Namespace: ns,
			Name:      "generator",
		}
		record, ok := idx.Lookup(generator)

		assert.FatalIf(
			t,
			!ok || record.File != generatorFile,
			"generator coordinates before filtering = %+v",
			record,
		)

		assert.Diff(t, record.Refs, []manifest.NamedResource{
			{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "external",
				Name:      "foreign",
			},
			{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: ns, Name: "input"},
			{Group: manifest.SourceDomain, Kind: manifest.KindBucket, Namespace: "storage", Name: "bucket"},
		})
		target := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindExternalArtifact,
			Namespace: ns,
			Name:      "app-api",
		}
		r, ok := idx.Lookup(target)

		assert.FatalIf(t, !ok || r.Path != "" || s.GetObject(target) != nil ||
			s.GetArtifact(target, store.ArtifactContent) != nil, "prediction supplied content: %+v", r)

		want := manifest.Production{
			Owner:       testutil.KustomizationID("flux-system", ns),
			Declaration: generator,
			Authored: manifest.NamedResource{
				Group:     generator.Group,
				Kind:      generator.Kind,
				Namespace: "authored",
				Name:      generator.Name,
			},
			Source: source,
			File:   generatorFile,
		}
		assert.Diff(t, r.Productions, []manifest.Production{want})
	}
	fixed := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "delivery",
		Name:      "fixed",
	}
	record, ok := idx.Lookup(fixed)

	assert.FatalIf(
		t,
		!ok || len(record.Productions) != 2 || record.Path != "",
		"literal cross-namespace prediction: %+v",
		record,
	)
	for i := range record.Productions {
		production := &record.Productions[i]
		assert.Equal(t, production.Owner.Name, production.Declaration.Namespace)
		assert.Equal(t, production.Authored.Namespace, "authored")
		assert.Equal(t, production.File, generatorFile)
	}
	for _, namespace := range []string{"apps", "staging"} {
		wrong := fixed
		wrong.Namespace = namespace
		assert.Equal(t, len(s.Productions(wrong, idx)), 0)
	}
	filter := admissiontest.Decision(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{generatorFile}, []string{generatorFile}),
			Index:     idx,
			Inventory: s,
			Root:      "",
		},
	)
	assert.Diff(
		t,
		idx.Readers[generatorFile],
		[]manifest.FileReader{
			{Reader: testutil.KustomizationID("flux-system", "apps"), Source: source},
			{Reader: testutil.KustomizationID("flux-system", "staging"), Source: source},
		},
	)
	for _, ns := range []string{"apps", "staging"} {
		owner := testutil.KustomizationID("flux-system", ns)

		assert.FatalIf(
			t,
			!filter.Reconcile(owner),
			"%v",
			"changed declaration did not select its contributing owner",
		)

		generator := manifest.NamedResource{
			Group:     watcherv1.GroupVersion.Group,
			Kind:      watcherv1.ArtifactGeneratorKind,
			Namespace: ns,
			Name:      "generator",
		}
		obj := s.GetObject(generator)
		assert.Equal(t, obj != nil, !testCaseInput.component)

		assert.FatalIf(
			t,
			obj != nil && (!manifest.KindOf(obj).Discovery || !manifest.KindOf(obj).Runnable),
			"generator admission = %v",
			obj,
		)

		assert.FatalIf(
			t,
			!filter.Reconcile(testutil.KustomizationID(ns, "consumer")),
			"%v",
			"changed generator declaration did not select its source consumer",
		)

		{
			r, ok := idx.Lookup(
				manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindExternalArtifact,
					Namespace: ns,
					Name:      "generator",
				},
			)
			assert.FatalIf(t, ok &&
				len(r.Productions) != 0, "%v", "generator name became an output")
		}
	}
	routed := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Name:      "namespace-only",
		Namespace: "delivery-api",
	}
	productions := s.Productions(routed, idx)
	assert.Equal(t, len(productions), 2)
	unrelated := routed
	unrelated.Namespace = "elsewhere"
	assert.Equal(t, len(s.Productions(unrelated, idx)), 0)
	demand := admissiontest.Decision(t, admissiontest.Config{
		Changes: detectChanges(t, []string{"apps/routed.yaml"}, []string{"apps/routed.yaml"}),
		Index:   idx, Inventory: s, Root: "",
	})
	for i := range productions {
		production := &productions[i]
		assert.Equal(t, production.Declaration.Kind, manifest.KindArtifactGenerator)
		assert.Equal(t, production.File, generatorFile)
		assert.Equal(t, demand.Reconcile(production.Owner), true)
	}
	if testCaseInput.component {
		assert.NoError(t, l.PromoteOrphans(t.Context()))
		authored := manifest.NamedResource{
			Group: manifest.SourceExtensionsDomain, Kind: manifest.KindArtifactGenerator,
			Namespace: "authored", Name: "generator",
		}
		assert.Equal(t, s.GetObject(authored), nil)
		assert.Equal(t, s.GetObject(unrelated), nil)
	}
}
