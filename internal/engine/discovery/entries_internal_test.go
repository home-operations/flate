package discovery

import (
	"errors"
	"io/fs"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/tree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_EntryApplicationAcquisition(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                 string
		replacement, current bool
	}{
		{name: "invalidated acquisition"},
		{name: "invalidated selected acquisition", replacement: true},
		{name: "current selected acquisition", replacement: true, current: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			entry := filepath.Join(root, "apps")
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{}}
			st := store.New()
			fleet := &manifest.GitRepository{Name: "fleet", Namespace: "apps"}
			fleet.URL = "https://fixture.invalid/fleet.git"
			source := &manifest.GitRepository{Name: "content", Namespace: "apps"}
			st.AddObject(source)
			dependency := &manifest.ConfigMap{Name: "checkout-input", Namespace: "apps"}
			st.AddObject(dependency)
			var reads store.ReadSet
			reads.Init(st, source.Named(), nil)
			defer reads.Close()
			reads.GetObject(dependency.Named())
			stale := input.WithReads(&reads)
			st.SetArtifact(source.Named(), stale)
			st.DeleteObject(dependency.Named())
			assert.Equal(t, stale.Available(), false)

			cfg := testConfig(t, Config{Store: st, Input: input, Path: entry})
			d := newDiscoverer(&cfg)
			t.Cleanup(d.Close)
			if tc.replacement {
				material := stale
				if tc.current {
					material = input
				}
				d.resolvedSources = &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{
					source.Named(): {input: input, artifact: material},
				}}
			}

			selected := &manifest.Kustomization{
				Name:      "fleet-sync",
				Namespace: fleet.Namespace,
				Path:      ".",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository,
					Name: fleet.Name,
				},
			}
			other := &manifest.Kustomization{
				Name:      "content-sync",
				Namespace: source.Namespace,
				Path:      "apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind: manifest.KindGitRepository,
					Name: source.Name,
				},
			}
			application, ok := other.EntryApplication()
			assert.Equal(t, ok, true)
			evidence := applicationEvidence{
				object:      other,
				application: application,
				source:      entryResolution{artifact: stale},
			}
			a := d.admission()
			assert.Equal(t, a.reachesEntry(&application), tc.current)
			assert.Equal(t, a.applicationReach(&evidence, entry), tc.current)

			planner := entryPlanner{session: d, scope: rootScope{occurrences: []selection.OccurrenceFacts{
				{
					Identity: selected.Named(), Object: selected,
					Declaration: selection.OccurrenceID{Source: root, File: "fleet.yaml"},
					Source:      fleet.Named(), Path: selected.Path, HasPath: true, Application: true,
				},
				{
					Identity: other.Named(), Object: other, RequiresBuild: true,
					Source: application.Source, Path: application.Path, HasPath: true, Application: true,
				},
			}}}
			wantScope := entryAccepted
			if tc.current {
				wantScope = entryRejected
			}
			scope, err := planner.scopedEntry(t.Context(), fleet.Named(), fleet, &planner.scope)
			assert.NoError(t, err)
			assert.Equal(t, scope, wantScope)
		})
	}
}

func TestAdmission_ReachesEntryAcrossMounts(t *testing.T) {
	t.Parallel()
	root, checkout, alias := t.TempDir(), t.TempDir(), t.TempDir()
	files := fstest.MapFS{}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: checkout, LocalRoot: root, FS: files}
	st := store.New()
	source := &manifest.GitRepository{Name: "content", Namespace: "apps"}
	artifact := &store.SourceArtifact{
		Provider: store.ProviderAlias, LocalPath: alias, LocalRoot: root, FS: files,
	}
	st.SetArtifact(source.Named(), artifact)
	admission := Admission{input: input, path: filepath.Join(checkout, "apps"), store: st}
	selected := Admission{
		input: input, path: admission.path, store: store.New(),
		resolvedSources: &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{
			source.Named(): {input: input, artifact: artifact},
		}},
	}
	for _, tc := range []struct {
		path string
		want bool
	}{
		{path: "apps", want: true},
		{path: "APPS", want: runtime.GOOS == "windows"},
		{path: "apps-other"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			application := manifest.EntryApplication{Source: source.Named(), Path: tc.path}
			assert.Equal(t, admission.reachesEntry(&application), tc.want)
			assert.Equal(t, selected.reachesEntry(&application), tc.want)
		})
	}

	t.Run("an omitted application path uses the checkout entry", func(t *testing.T) {
		t.Parallel()
		object := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
		occurrence := selection.OccurrenceFacts{
			Identity: object.Named(), Object: object,
			Declaration: selection.OccurrenceID{Source: checkout, File: "ks.yaml"},
		}
		rootEntry := Admission{input: input, path: checkout}
		assert.Equal(t, rootEntry.checkoutTarget(&manifest.EntryApplication{}, &occurrence, object, nil), root)
		assert.Equal(t, admission.checkoutTarget(&manifest.EntryApplication{}, &occurrence, object, nil), "")
	})

	t.Run("checkout fallback", func(t *testing.T) {
		t.Parallel()
		mount := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files}
		fallback := Admission{input: mount, path: filepath.Join(root, "apps"), store: store.New()}
		for _, tc := range []struct {
			path string
			want bool
		}{
			{path: "apps", want: true},
			{path: "apps-other"},
		} {
			t.Run(tc.path, func(t *testing.T) {
				t.Parallel()
				object := &manifest.Kustomization{Name: "sync", Namespace: "apps"}
				occurrence := selection.OccurrenceFacts{
					Declaration: selection.OccurrenceID{Source: root, File: filepath.Join(tc.path, "ks.yaml")},
					Identity:    object.Named(),
					Object:      object,
					Mounted:     mount,
				}
				application := manifest.EntryApplication{Source: source.Named(), Path: tc.path}
				target := fallback.checkoutTarget(&application, &occurrence, object, nil)
				assert.Equal(t, mount.MatchesOrigin(fallback.path, target), tc.want)
			})
		}
	})
}

func TestClusterRoot_QualificationPriorityForProducedSource(t *testing.T) {
	t.Parallel()
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "input",
	}
	identity := testutil.KustomizationID("apps", "entry")
	for _, tc := range []struct {
		name              string
		changed, producer bool
		want              qualificationPriority
	}{
		{name: "changed-only with candidate", changed: true, producer: true, want: qualificationOpaque},
		{name: "changed-only with no candidate", changed: true, want: qualificationIneligible},
		{name: "full render with candidate", producer: true, want: qualificationIneligible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := clusterRoot{Occurrences: []selection.OccurrenceFacts{{
				Identity: identity, Witness: true, Source: source, Path: ".", HasPath: true,
			}}}
			if tc.producer {
				root.sources = map[manifest.NamedResource]entryResolution{source: {producers: []occurrenceKey{
					{
						identity: manifest.NamedResource{
							Kind:      manifest.KindArtifactGenerator,
							Group:     manifest.SourceExtensionsDomain,
							Name:      "generator",
							Namespace: "apps",
						},
					},
				}}}
			}
			assert.Equal(t, root.qualificationPriority(tc.changed), tc.want)
		})
	}
}

func TestPlan_OccurrenceBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		left, right *types.Kustomization
		outer       string
		plain       bool
	}{
		{name: "plain resource collisions", plain: true},
		{name: "equal bytes"},
		{name: "namespace projection", left: &types.Kustomization{Namespace: "left"}, right: &types.Kustomization{Namespace: "right"}},
		{name: "name projection", left: &types.Kustomization{NamePrefix: "left-"}, right: &types.Kustomization{NameSuffix: "-right"}},
		{name: "explicit composition", outer: manifesttest.Resources("alpha", "omega")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testPlanOccurrenceBoundariesCase(t, &tc)
		},
		)
	}
}

func TestPlan_AdmittedSourceViews(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, excluded string
	}{
		{name: "ordinary"},
		{name: "group versions"},
		{name: "distinct groups"},
		{name: "ignored", excluded: "right/**\n"},
		{name: "hidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testPlanAdmittedSourceViewsCase(t, &tc)
		},
		)
	}
}

func TestPlan_SharedProducerProjection(t *testing.T) {
	t.Parallel()
	projections := new(manifest.ProducerProjections)
	document := manifesttest.YAML(
		&fluxopv1.ResourceSet{
			Name:      "set",
			Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{
				ResourcesTemplate: manifesttest.Manifests(
					manifesttest.KustomizationFrom(
						"apps",
						"child",
						"./workload",
						manifesttest.GitSource("", "content"),
					),
				),
			},
		},
	)
	var entries [2][]Entry
	var failures [2]error
	var callers sync.WaitGroup
	for i := range entries {
		callers.Go(func() {
			root := filepath.Join(t.TempDir(), "plan")
			input := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				FS:        fstest.MapFS{"set.yaml": {Data: []byte(document)}},
			}
			entries[i], failures[i] = Plan(
				t.Context(),
				Config{
					Input:       input,
					Path:        root,
					Selection:   selection.Request{Changed: true},
					Projections: projections,
				},
			)
		})
	}
	callers.Wait()
	projections.Clear()
	var objects [2]manifest.BaseManifest
	child := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Name:      "child",
		Namespace: "apps",
	}
	for i := range entries {
		assert.NoError(t, failures[i])
		assert.Equal(t, len(entries[i]), 1)
		entry := entries[i][0]
		session, err := beginTest(
			t.Context(),
			Config{
				Entry:     &entry,
				Input:     entry.Input,
				Path:      entry.Path,
				Store:     store.New(),
				Selection: selection.Request{Changed: true},
			},
		)
		assert.NoError(t, err)
		record, ok := session.loader.Index.Lookup(child)
		assert.Equal(t, ok, true)
		objects[i] = session.loader.IndexedObject(child, record).Obj
		assert.FatalIf(
			t,
			record.File != "set.yaml" || entry.Input.LocalPath != entry.Path,
			"shared projection lost its source coordinate: %+v",
			record,
		)
	}
	assert.FatalIf(
		t,
		objects[0] == nil || objects[0] != objects[1],
		"%v",
		"identical-content plans computed separate projected declarations",
	)
	assert.FatalIf(
		t,
		entries[0][0].Path == entries[1][0].Path,
		"%v",
		"independent plans shared an entry coordinate",
	)
}

func testPlanOccurrenceBoundariesCase(t *testing.T, testCaseInput *struct {
	name string

	left, right *types.Kustomization
	outer       string
	plain       bool
},
) {
	t.Helper()

	root := testutil.TempDir(t)
	for _, side := range []struct {
		dir        string
		projection *types.Kustomization
	}{{"alpha", testCaseInput.left}, {"omega", testCaseInput.right}} {
		spec := side.projection
		if spec == nil {
			spec = &types.Kustomization{}
		}
		spec.Resources = []string{"cm.yaml"}
		testutil.WriteFile(t, root, side.dir+"/kustomization.yaml", manifesttest.YAML(spec))
		objects := manifesttest.YAML(manifesttest.ConfigMap("", "same", map[string]string{"key": "equal"}))
		if !testCaseInput.plain {
			objects += "---\n" + manifesttest.Manifests(
				&sourcev1.OCIRepository{
					Name: side.dir,
					Spec: sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
				},
			)
		}
		testutil.WriteFile(t, root, side.dir+"/cm.yaml", objects)
	}
	if testCaseInput.outer != "" {
		testutil.WriteFile(t, root, "kustomization.yaml", testCaseInput.outer)
	}
	for range 2 {
		entries, err := Plan(t.Context(), Config{Path: root})
		assert.NoError(t, err)
		var paths []string
		if len(entries) != 0 {
			paths = make([]string, 0, len(entries))
		}
		for _, entry := range entries {
			paths = append(paths, entry.Path)
		}
		want := []string{root}
		assert.Diff(t, paths, want)
	}
	entries, err := Plan(
		t.Context(),
		Config{Path: filepath.Join(root, "alpha"), RepoRoot: root},
	)
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(entries) != 1 || entries[0].Path != filepath.Join(root, "alpha"),
		"explicit entry widened: %+v",
		entries,
	)
}

func testPlanAdmittedSourceViewsCase(t *testing.T, testCaseInput *struct {
	name string

	excluded string
},
) {
	t.Helper()
	const root = "/virtual/plan-source-views"

	input := fstest.MapFS{}
	dirs := []string{"left", "right"}
	if testCaseInput.name == "hidden" {
		dirs[1] = ".hidden"
	}
	for _, dir := range dirs {
		input[dir+"/kustomization.yaml"] = &fstest.MapFile{Data: []byte(manifesttest.Resources("object.yaml"))}
		version := "example.test/v1"
		if dir == "right" && testCaseInput.name == "group versions" {
			version = "example.test/v2"
		}
		if dir == "right" && testCaseInput.name == "distinct groups" {
			version = "other.example/v1"
		}
		input[dir+"/object.yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.Manifests(
					&metav1.PartialObjectMetadata{APIVersion: version, Kind: "Widget", Name: "same", Namespace: "apps"},
					&sourcev1.OCIRepository{
						Name:      dir,
						Namespace: "apps",
						Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
					},
				),
			),
		}
	}
	if testCaseInput.excluded != "" {
		input[".krmignore"] = &fstest.MapFile{Data: []byte(testCaseInput.excluded)}
	}
	input["decoy.zip"] = &fstest.MapFile{Data: []byte("archive bytes are not manifest input")}
	entries, err := Plan(
		t.Context(),
		Config{Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input}, Path: root},
	)
	assert.NoError(t, err)
	want := 1
	assert.Equal(t, len(entries), want)
	if want == 1 {
		assert.Equal(t, entries[0].Path, root)
	} else {
		assert.Equal(t, entries[0].Path, filepath.Join(root, "left"))
		assert.Equal(t, entries[1].Path, filepath.Join(root, "right"))
	}
	assert.Equal(t, entries[0].prepared != nil, true)
	if testCaseInput.name == "ordinary" {
		renamed := fstest.MapFS{}
		for name, file := range input {
			name = strings.Replace(name, "left/", "unrelated/first/cfg/", 1)
			name = strings.Replace(name, "right/", "new-second/control/", 1)
			renamed[name] = file
		}
		changed, localErr := Plan(
			t.Context(),
			Config{
				Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: renamed},
				Path:  root,
			},
		)
		assert.NoError(t, localErr)
		paths := make([]string, 0, len(changed))
		for _, entry := range changed {
			paths = append(paths, entry.Path)
		}
		assert.Diff(t, paths, []string{root})
	}
	other := fstest.MapFS{
		"left/kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
		"left/object.yaml": manifesttest.ManifestFile(
			&metav1.PartialObjectMetadata{
				APIVersion: "example.test/v2",
				Kind:       "Widget",
				Name:       "changed",
				Namespace:  "apps",
			},
		),
	}
	independent, err := Plan(
		t.Context(),
		Config{Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: other}, Path: root},
	)
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		len(independent) != 1 || independent[0].Path != root || independent[0].Input.FS == nil,
		"equal coordinate borrowed another admitted view: %+v",
		independent,
	)
}

func TestPlan_OrdinarySupplierCensusReuse(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	consumer := manifesttest.Kustomization("apps", "consumer", "./consumer")
	consumer.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "hello")
	files := fstest.MapFS{
		"flux/consumer.yaml": manifesttest.ManifestFile(consumer),
		"flux/supplier.yaml": manifesttest.ManifestFile(
			manifesttest.Kustomization("apps", "supplier", "./supplier"),
		),
		"supplier/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml", "spare.yaml"))},
		"supplier/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "hello", map[string]string{"value": "supplied"}),
		),
		"consumer/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"consumer/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "result", map[string]string{"value": "${value}"}),
		),
	}
	files["supplier/spare.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "spare", nil))
	var reads, requiredReads atomic.Int64
	view, _, err := gittree.New(
		t.Context(),
		nil,
		plumbing.ZeroHash,
		gittree.ViewOptions{
			Mode: gittree.Direct,
			Current: entryReadFS{
				FS:    files,
				reads: map[string]*atomic.Int64{"supplier/spare.yaml": &reads, "supplier/cm.yaml": &requiredReads},
			},
		},
	)
	assert.NoError(t, err)
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: view}
	request := selection.Request{Roots: []manifest.NamedResource{testutil.KustomizationID("apps", "consumer")}}
	cfg := Config{Input: input, Path: filepath.Join(root, "flux"), Selection: request}
	entries, err := Plan(t.Context(), cfg)
	assert.NoError(t, err)
	before := reads.Load()
	assert.Equal(t, before, int64(1))
	assert.Equal(t, requiredReads.Load(), int64(1))
	cfg.Store = store.New()
	cfg.Loader = loader.New(cfg.Store)
	configureSelection(t, cfg.Loader, cfg.Selection)
	cfg.Entry = &entries[0]
	session, err := beginTest(t.Context(), cfg)
	assert.NoError(t, err)
	assert.Equal(t, reads.Load(), before)
	assert.NoError(t, session.refreshDeclarations(t.Context(), root, false))
	assert.Equal(t, reads.Load(), before)
	assert.Equal(t, requiredReads.Load(), int64(2))
	data := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "hello"}
	record, ok := cfg.Loader.Index.Lookup(data)
	assert.Equal(t, ok, true)
	assert.Equal(t, record.File, "supplier/cm.yaml")
	assert.Equal(t, len(selectedNames(cfg.Loader)), 0)
	assert.Equal(t, cfg.Store.GetObject(data), nil)
}

func TestAggregateInput_BuilderProbe(t *testing.T) {
	t.Parallel()
	const inspectDenied = "inspect entry package: inspect builder in \".\": read kustomization.yaml: permission denied"
	for _, tc := range []struct {
		name, builder     string
		mode              fs.FileMode
		alternate, denied bool
		cause             error
		diagnostics       []string
	}{
		{name: "generates at default path", builder: "kustomization.yml", mode: fs.ModeDir},
		{
			name: "default path is a directory", builder: "kustomization.yaml", mode: fs.ModeDir, cause: tree.ErrConflict,
			diagnostics: []string{"aggregate: construct entry package: addfile kustomization.yaml: file/directory conflict"},
		},
		{name: "readable alternate", builder: "kustomization.yaml", mode: fs.ModeDir, alternate: true},
		{
			name: "readable alternate after denied file", builder: "kustomization.yaml",
			alternate: true, denied: true, cause: fs.ErrPermission,
			diagnostics: []string{
				"aggregate: " + inspectDenied, "literal: " + inspectDenied, "demand: " + inspectDenied,
			},
		},
		{
			name: "unreadable file", builder: "kustomization.yaml", denied: true, cause: fs.ErrPermission,
			diagnostics: []string{
				"aggregate: " + inspectDenied, "literal: " + inspectDenied, "demand: " + inspectDenied,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			files := fstest.MapFS{
				tc.builder:    {Mode: tc.mode},
				"object.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "package", nil)),
			}
			if tc.alternate {
				files["Kustomization"] = &fstest.MapFile{Data: []byte(manifesttest.Resources())}
			}
			input := &store.SourceArtifact{LocalPath: root, FS: deniedBuilderFS{MapFS: files, denied: tc.denied}}
			d := &Session{cfg: Config{Input: input, Path: root}}
			authored, err := d.hasEntryBuilder(d.cfg.Input)
			var aggregate *store.SourceArtifact
			if err == nil {
				entry := aggregateEntry{requested: root, directory: ".", authored: authored}
				aggregate, err = aggregateInput(input, entry, func() ([]loader.PackageEvidence, error) {
					assert.FatalIf(t, tc.alternate || tc.denied, "loaded packages despite a builder candidate")
					return []loader.PackageEvidence{
						{Path: ".", Independent: true, Occurrences: []selection.OccurrenceFacts{
							{Declaration: selection.OccurrenceID{Source: root, File: "object.yaml"}},
						}},
					}, nil
				})
			}
			a := &Admission{input: input, path: root, session: d}
			literal, literalErr := a.literalEntry(root, ".")
			required, demandErr := d.requiresEntry()
			wantBuilder := tc.alternate && tc.cause == nil
			assert.Equal(t, required, wantBuilder)
			assert.Equal(t, literal != nil, wantBuilder)
			var diagnostics []string
			for _, route := range []struct {
				name string
				err  error
			}{{"aggregate", err}, {"literal", literalErr}, {"demand", demandErr}} {
				if route.err != nil {
					assert.Equal(t, errors.Is(route.err, manifest.ErrInput), true)
					assert.Equal(t, errors.Is(route.err, tc.cause), true)
					diagnostics = append(diagnostics, route.name+": "+route.err.Error())
				}
			}
			assert.Diff(t, diagnostics, tc.diagnostics)
			switch {
			case tc.cause != nil:
				assert.Equal(t, aggregate, nil)
			case tc.alternate:
				assert.Equal(t, aggregate, input)
			default:
				assert.FatalIf(t, aggregate == nil || aggregate == input, "expected a generated builder")
				data, readErr := fs.ReadFile(aggregate.FS, "kustomization.yaml")
				assert.NoError(t, readErr)
				var document types.Kustomization
				assert.NoError(t, yaml.Unmarshal(data, &document))
				assert.Diff(t, document.Resources, []string{"object.yaml"})
			}
		})
	}
}

func TestEntryBuilder_ReadErrorMatchesRender(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := &store.SourceArtifact{LocalPath: root, FS: deniedBuilderFS{denied: true, MapFS: fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		"Kustomization":      {Data: []byte(manifesttest.Resources())},
	}}}
	session := &Session{cfg: Config{Input: input, Path: root}}
	_, discoveryErr := session.hasEntryBuilder(session.cfg.Input)
	assert.Equal(t, errors.Is(discoveryErr, fs.ErrPermission), true)
	cache := kustomize.NewTreeCache(cachetest.New(t, t.TempDir(), sourcecache.New), nil, nil)
	spec := &manifest.Kustomization{Name: "entry", Namespace: "apps", Path: "."}
	docs, _, renderErr := kustomize.Render(
		t.Context(), cache, kustomize.RenderRequest{Source: input, Spec: spec, SubPath: "."},
		sourcecache.RetryConfig{},
	)
	assert.Equal(t, errors.Is(renderErr, fs.ErrPermission), true)
	assert.Equal(t, len(docs), 0)
}

type deniedBuilderFS struct {
	fstest.MapFS

	denied bool
}

func (f deniedBuilderFS) ReadFile(name string) ([]byte, error) {
	if f.denied && filepath.Base(name) == "kustomization.yaml" {
		return nil, &fs.PathError{Op: "read", Path: name, Err: fs.ErrPermission}
	}
	return f.MapFS.ReadFile(name)
}
