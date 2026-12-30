package discovery

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/types"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRun_EntryOwnerEligibility(t *testing.T) {
	t.Parallel()
	t.Run("independent", func(t *testing.T) { t.Parallel(); testRunEntryOwnerEligibilityIndependent(t) })
	for _, scenario := range []string{"transitive_index_only", "transitive_admitted", "effective_batch", "generated_target", "production_declaration", "owner_production", "foreign_production", "cycle", "self_cycle", "deferred_required", "deferred_optional", "stable_then_changed", "source_absent_independent", "source_absent_dependent"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRunEntryOwnerEligibilityCase(t, &scenario)
		},
		)
	}
}

func TestRun_BuiltEntryDoesNotRebindTransformedOwner(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	const root = "/virtual/transformed-entry-owner"
	input := fstest.MapFS{
		"app/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"owner.yaml"},
						Patches: []types.Patch{
							{
								Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "owner"},
								Patch:  manifesttest.JSONPatch("replace", "/spec/path", "./app"),
							},
						},
					},
				),
			),
		},
		"app/owner.yaml": manifesttest.ManifestFile(manifesttest.Kustomization("apps", "owner", "./other")),
	}
	st := store.New()
	cacheDir := t.TempDir()
	testReceiptTreesResult1 := testReceiptTrees(t, cacheDir, persistent)
	cacheOwner, trees, closeCache := testReceiptTreesResult1.owner, testReceiptTreesResult1.trees, testReceiptTreesResult1.close
	source := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input}
	cfg := Config{Input: source, Path: root + "/app", Store: st, Cache: cacheOwner, Trees: trees}
	result, err := Run(t.Context(), cfg)
	assert.NoError(t, err)
	if !result.Binding.Producer.ReportHidden() {
		t.Fatalf("transformed child replaced the literal entry: %+v",
			result.Binding,
		)
	}
	owner := testutil.KustomizationID("apps", "owner")
	record, ok := result.Index.Lookup(owner)
	declaration, typed := record.Declaration.(*manifest.Kustomization)
	assert.FatalIf(t, !ok || !typed || declaration.Path != "./app" || record.File != "app/kustomization.yaml" ||
		record.Builder != record.File ||
		record.Parent != result.Binding.Producer, "transformed declaration lost its prepared ownership: %+v", record)
	assert.FatalIf(t, st.GetObject(owner) != nil, "%v", "prepared child was published before ordinary runtime emission")
	producer := st.GetObject(result.Binding.Producer).(*manifest.Kustomization)
	req := preparedRequest(t, &cfg, producer, source)
	doc := manifesttest.Document(manifesttest.Kustomization(owner.Namespace, owner.Name, "./app"))
	want := map[manifest.NamedResource]manifest.DiscoveryRecord{owner: {
		Application:  string(manifesttest.JSON(doc).Raw),
		Productions:  []manifest.Production{{Owner: producer.Named(), Source: result.Binding.Source}},
		ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"app"}},
	}}
	if !persistent {
		want = nil
	}
	assert.Diff(t, packageHistory(t, trees, &req, persistent), want)
	closeCache()
	testReceiptTreesResult2 := testReceiptTrees(t, cacheDir, persistent)
	trees, closeCache = testReceiptTreesResult2.trees, testReceiptTreesResult2.close
	assert.Diff(t, packageHistory(t, trees, &req, persistent), want)
	assert.FatalIf(
		t,
		previousPackageHistory(t, trees, &req).Owner == owner,
		"%v",
		"transformed child replaced the accepted producer",
	)
	closeCache()
}

func TestPrepareEntry_BuildFailurePreservesRawErrors(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	for _, failure := range []string{"build", "document"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := fstest.MapFS{
				"app/kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{
								Resources: []string{"selected.yaml"},
								Patches:   []types.Patch{{Path: "missing.yaml"}},
							},
						),
					),
				},
				"app/selected.yaml": manifesttest.ManifestFile(
					&fluxopv1.ResourceSet{
						Name: "selected",
						Spec: fluxopv1.ResourceSetSpec{
							DependsOn: []fluxopv1.Dependency{
								{APIVersion: "bad/group/version", Kind: "ConfigMap", Name: "dependency"},
							},
						},
					},
				),
			}
			if failure == "document" {
				input["app/kustomization.yaml"].Data = []byte(manifesttest.Resources("good.yaml", "selected.yaml"))
				input["app/good.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("", "first", nil))
			}
			for name, file := range input {
				testutil.WriteFile(t, root, name, string(file.Data))
			}
			cacheDir := t.TempDir()
			cacheOwner := cachetest.New(t, cacheDir, cache.New)
			trees := kustomize.NewTreeCache(cacheOwner, nil, task.NewBounded(2))
			source := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				Kind:      manifest.KindGitRepository,
				LocalPath: root,
				LocalRoot: root,
				FS:        os.DirFS(root),
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, source)
			d := Session{
				cfg: Config{
					Path: filepath.Join(root, "app"), Store: st, Cache: cacheOwner, Trees: trees,
					PrepareDocuments: base.PrepareDocuments,
				},
				loader: loader.New(st),
			}
			d.loader.SourceRoot = root
			{
				_, err := d.loader.Load(t.Context(), d.cfg.Path, manifest.NamedResource{}, nil)
				assert.FatalIf(t, err != nil, "%v", err)
			}
			rawError := d.loader.EntryFailure(t.Context(), root)
			assert.FatalIf(
				t,
				!errors.Is(rawError, manifest.ErrInput),
				"raw selected error = %v, want ErrInput",
				rawError,
			)
			owner := &manifest.Kustomization{Name: "entry", Path: "./app"}
			d.binding = Binding{Producer: owner.Named(), Source: manifest.BootstrapSourceID}
			{
				_, err := d.prepareProducer(
					t.Context(),
					owner,
					st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact),
					nil,
				)
				assert.FatalIf(
					t,
					!errors.Is(err, manifest.ErrFlux),
					"invalid package build error = %v, want ErrFlux",
					err,
				)
			}
			{
				got := d.loader.EntryFailure(t.Context(), root)
				assert.FatalIf(
					t,
					got == nil || got.Error() != rawError.Error(),
					"%v",
					"failed entry build replaced its raw error",
				)
			}
			_, _, emission := st.GetEmission(owner.Named())
			defer emission.Finish()
			assert.FatalIf(
				t,
				emission.Complete || len(emission.Manifests) != 0,
				"failed package build published documents: %v",
				emission.Manifests,
			)
			first := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "first"}
			assert.FatalIf(
				t,
				d.loader.PromotionDocuments(first) != nil || st.GetObject(first) != nil,
				"%v",
				"failed package published a partial batch",
			)
			assert.NoError(t, cacheOwner.Close())
			testReceiptTreesResult3 := testReceiptTrees(t, cacheDir, persistent)
			cacheOwner, trees, closeCache := testReceiptTreesResult3.owner, testReceiptTreesResult3.trees, testReceiptTreesResult3.close
			req := preparedRequest(t, &d.cfg, owner, source)
			assert.FatalIf(
				t,
				previousPackageHistory(t, trees, &req).Records != nil,
				"%v",
				"failed package persisted a partial accepted batch",
			)
			testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("selected.yaml"))
			const selectedFile = "app/selected.yaml"
			testutil.WriteFile(
				t,
				root,
				selectedFile,
				strings.ReplaceAll(string(input[selectedFile].Data), "bad/group/version", "v1"),
			)
			st = store.New()
			st.SetArtifact(manifest.BootstrapSourceID, source)
			d = Session{
				cfg: Config{
					Path: filepath.Join(root, "app"), Store: st, Cache: cacheOwner, Trees: trees,
					PrepareDocuments: base.PrepareDocuments,
				},
				loader: loader.New(st),
			}
			d.loader.SourceRoot = root
			_, err := d.loader.Load(t.Context(), d.cfg.Path, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			d.binding = Binding{Producer: owner.Named(), Source: manifest.BootstrapSourceID}
			_, preparationErr := d.prepareProducer(t.Context(), owner, source, nil)
			assert.NoError(t, preparationErr)
			assert.NoError(t, d.acceptPrepared(t.Context()))
			wantRecords := 0
			if persistent {
				wantRecords = 1
			}
			assert.Equal(t, len(packageHistory(t, trees, &req, persistent)), wantRecords)
			closeCache()
			testReceiptTreesResult4 := testReceiptTrees(t, cacheDir, persistent)
			trees, closeCache = testReceiptTreesResult4.trees, testReceiptTreesResult4.close
			assert.Equal(t, len(packageHistory(t, trees, &req, persistent)), wantRecords)
			closeCache()
		})
	}
}

func TestPrepareEntry_PublicationFailure(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	root := t.TempDir()
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "app/cm.yaml", manifesttest.ConfigMap("", "accepted", nil))
	cacheDir := t.TempDir()
	testReceiptTreesResult5 := testReceiptTrees(t, cacheDir, persistent)
	cacheOwner, trees, closeCache := testReceiptTreesResult5.owner, testReceiptTreesResult5.trees, testReceiptTreesResult5.close
	source := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, source)
	d := Session{
		cfg: Config{
			Path: filepath.Join(root, "app"), Store: st, Cache: cacheOwner, Trees: trees,
			PrepareDocuments: base.PrepareDocuments,
		},
		loader: loader.New(st),
	}
	d.loader.SourceRoot = root
	_, err := d.loader.Load(t.Context(), d.cfg.Path, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	owner, err := d.bindEntry(t.Context(), root)
	assert.NoError(t, err)
	req := preparedRequest(t, &d.cfg, owner, source)
	assert.NoError(t, os.RemoveAll(cacheDir))
	_, preparationErr := d.prepareProducer(t.Context(), owner, source, nil)
	assert.NoError(t, preparationErr)
	err = d.acceptPrepared(t.Context())
	if persistent {
		assert.FatalIf(t, !errors.Is(err, manifest.ErrFlux) || !errors.Is(err, fs.ErrNotExist) ||
			!strings.Contains(
				err.Error(),
				`discovery entry "app" publish`,
			), "publication failure lost classification, cause or entry context: %v", err)
	} else {
		assert.NoError(t, err)
	}

	assert.FatalIf(
		t,
		len(d.loader.PromotionDocuments(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "accepted"})) != 1,
		"%v",
		"publication fault preceded successful rendering and registration",
	)
	closeCache()
	testReceiptTreesResult6 := testReceiptTrees(t, cacheDir, persistent)
	trees, closeCache = testReceiptTreesResult6.trees, testReceiptTreesResult6.close
	assert.FatalIf(
		t,
		previousPackageHistory(t, trees, &req).Records != nil,
		"%v",
		"failed publication left durable accepted history",
	)
	closeCache()
}

func TestAdmitEntry_BuildFailurePreservesRawErrors(t *testing.T) {
	t.Parallel()
	const root = "/virtual/failed-entry"
	input := fstest.MapFS{
		"kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{Resources: []string{"cm.yaml"}, Patches: []types.Patch{{Path: "missing.yaml"}}},
				),
			),
		},
		"cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "first", nil)),
	}
	st := store.New()
	result, err := Run(
		t.Context(),
		testConfig(
			t,
			Config{
				Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
				Path:  root,
				Store: st,
			},
		),
	)
	assert.NoError(t, err)
	assert.FatalIf(
		t,
		st.GetObject(result.Binding.Producer) == nil,
		"%v",
		"failed preparation lost the ordinary producer",
	)
	_, _, emission := st.GetEmission(result.Binding.Producer)
	defer emission.Finish()
	assert.FatalIf(
		t,
		emission.Complete || len(emission.Manifests) != 0,
		"%v",
		"failed preparation published a successful or partial emission",
	)
	record, ok := result.Index.Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "first"})
	assert.FatalIf(t, !ok ||
		!slices.ContainsFunc(
			record.Productions,
			func(p manifest.Production) bool { return p.Owner == result.Binding.Producer },
		), "failed root lost structural ancestry: %+v", record)
}

func TestRun_UnappliedPackage(t *testing.T) {
	t.Parallel()
	const root = "/virtual/unapplied-package"
	generator := testutil.HelmRelease(
		"generator",
		"apps",
		"charts/bootstrap",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "self"},
	)
	generator.Spec.Interval.Duration = 0
	input := fstest.MapFS{
		"entry/source.yaml": manifesttest.ManifestFile(
			manifesttest.GitRepository("apps", "self", "https://fixture.invalid/self"),
		),
		"entry/generator.yaml": manifesttest.ManifestFile(generator),
		"entry/unapplied/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{Resources: []string{"cm.yaml"}, Patches: []types.Patch{{Path: "missing.yaml"}}},
				),
			),
		},
		"entry/unapplied/cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "unused", nil)),
	}
	st := store.New()
	result, err := Run(t.Context(), testConfig(t, Config{
		Input: &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			FS:        input,
		},
		Path:     filepath.Join(root, "entry"),
		Store:    st,
		SelfURLs: []string{"https://fixture.invalid/self"},
	}))
	assert.NoError(t, err)
	assert.FatalIf(t, result.Binding != (Binding{}), "%v", "unrendered application qualified the entry")
	assert.FatalIf(
		t,
		st.GetObject(testutil.HelmReleaseID("apps", "generator")) == nil,
		"%v",
		"unapplied package hid the application producer",
	)
}

func TestRun_BuiltPackages(t *testing.T) {
	t.Parallel()
	for _, selected := range []string{".", "a"} {
		t.Run(selected, func(t *testing.T) {
			t.Parallel()
			testRunBuiltPackagesCase(t, &selected)
		},
		)
	}
}

func TestRun_EmptyEntryHistory(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	const root = "/virtual/empty-entry"
	input := fstest.MapFS{"kustomization.yaml": {Data: []byte(manifesttest.Resources())}}
	cacheDir := t.TempDir()
	testReceiptTreesResult7 := testReceiptTrees(t, cacheDir, persistent)
	cacheOwner, trees, closeCache := testReceiptTreesResult7.owner, testReceiptTreesResult7.trees, testReceiptTreesResult7.close
	st := store.New()
	source := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input}
	result, err := Run(t.Context(), Config{Input: source, Path: root, Store: st, Cache: cacheOwner, Trees: trees})
	assert.NoError(t, err)
	owner := st.GetObject(result.Binding.Producer).(*manifest.Kustomization)
	req := preparedRequest(t, &Config{}, owner, source)
	assert.Equal(t, len(packageHistory(t, trees, &req, persistent)), 0)
	closeCache()
	testReceiptTreesResult8 := testReceiptTrees(t, cacheDir, persistent)
	trees, closeCache = testReceiptTreesResult8.trees, testReceiptTreesResult8.close
	assert.Equal(t, len(packageHistory(t, trees, &req, persistent)), 0)
	closeCache()
}

func bindEntryForTest(t *testing.T, d *Session, root string) *manifest.Kustomization {
	t.Helper()
	owner, err := d.bindEntry(t.Context(), root)
	assert.NoError(t, err)
	return owner
}

func testRunEntryOwnerEligibilityIndependent(t *testing.T) {
	t.Helper()

	const root = "/virtual/independent-entry-owner"
	owner := manifesttest.Kustomization("apps", "owner", "./entry")
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready"}}
	input := fstest.MapFS{
		"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml", "cm.yaml"))},
		"entry/owner.yaml":         manifesttest.ManifestFile(owner),
		"entry/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "output", nil)),
		"ready/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
	}
	st := store.New()
	st.AddObject(&manifest.Kustomization{Name: "ready", Namespace: "apps", Path: "./ready"})
	result, err := Run(
		t.Context(),
		testConfig(t, Config{
			Store: st,
			Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			Path:  root + "/entry",
		}),
	)
	assert.NoError(t, err)
	assert.Equal(t, result.Binding.Producer, testutil.KustomizationID("apps", "owner"))
}

func testRunEntryOwnerEligibilityCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	const root = "/virtual/entry-eligibility"
	ownerOwner := manifesttest.Kustomization("apps", "owner", "./entry")
	ownerOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready"}}
	input := fstest.MapFS{
		"entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml", "sibling.yaml"))},
		"entry/owner.yaml":         manifesttest.ManifestFile(ownerOwner),
		"entry/sibling.yaml":       manifesttest.ManifestFile(manifesttest.Kustomization("apps", "sibling", "./leaf")),
		"leaf/kustomization.yaml":  {Data: []byte(manifesttest.Resources())},
	}
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./entry"}
	owner.DependsOn = []kustomizev1.DependencyReference{{Name: "ready"}}
	ready := &manifest.Kustomization{Name: "ready", Namespace: "apps", Path: "./ready"}
	ready.DependsOn = []kustomizev1.DependencyReference{{Name: "sibling"}}
	if (*testCaseInput) == "effective_batch" {
		input["entry/sibling.yaml"].Data = []byte(
			manifesttest.YAML(manifesttest.Kustomization("other", "before", "./leaf")),
		)
		input["entry/kustomization.yaml"].Data = []byte(
			manifesttest.YAML(
				types.Kustomization{
					Namespace: "apps",
					Resources: []string{"sibling.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "before"},
							Patch:  manifesttest.JSONPatch("replace", "/metadata/name", "sibling"),
						},
					},
				},
			),
		)
	}
	if (*testCaseInput) == "generated_target" {
		ready.DependsOn = nil
		ready.SourceRef = kustomizev1.CrossNamespaceSourceReference{
			Kind: manifest.KindExternalArtifact,
			Name: "generated",
		}
		input["entry/kustomization.yaml"].Data = []byte(manifesttest.Resources("generator.yaml"))
		input["entry/generator.yaml"] = manifesttest.ManifestFile(
			&watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec: watcherv1.ArtifactGeneratorSpec{
					OutputArtifacts: []watcherv1.OutputArtifact{{Name: "generated"}},
				},
			},
		)
	}
	if (*testCaseInput) == "cycle" {
		ready.DependsOn[0].Name = "loop"
	}
	if (*testCaseInput) == "self_cycle" {
		owner.DependsOn[0].Name = owner.Name
	}
	if (*testCaseInput) == "deferred_required" || (*testCaseInput) == "deferred_optional" {
		owner.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{
					Kind:     manifest.KindConfigMap,
					Name:     "values",
					Optional: (*testCaseInput) == "deferred_optional",
				},
			},
		}
	}
	if strings.HasPrefix(*testCaseInput, "source_absent_") {
		owner.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "pending"}
		if *testCaseInput == "source_absent_independent" {
			owner.DependsOn = nil
		}
	}
	st := store.New()
	encoded, err := json.Marshal(testutil.ObjectDocument(owner))
	assert.NoError(t, err)
	input["entry/owner.yaml"].Data = encoded
	st.AddObject(owner)
	if (*testCaseInput) == "transitive_admitted" {
		st.AddObject(ready)
	}
	d := newDiscoverer(
		new(testConfig(t, Config{
			Store: st,
			Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			Path:  root + "/entry",
		})),
	)
	_, err = d.resolveTestSources(t.Context(), false)
	assert.NoError(t, err)
	d.loader.SourceRoot = root
	_, err = d.loader.Load(t.Context(), root+"/entry", manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	d.loader.Index.Records[ready.Named()] = manifest.DiscoveryRecord{Declaration: ready}
	if strings.HasPrefix(*testCaseInput, "source_absent_") {
		st.SetArtifact(owner.EffectiveSourceID(), nil)
	}
	if (*testCaseInput) == "cycle" {
		loop := &manifest.Kustomization{Name: "loop", Namespace: "apps"}
		loop.DependsOn = []kustomizev1.DependencyReference{{Name: ready.Name}}
		d.loader.Index.Records[loop.Named()] = manifest.DiscoveryRecord{Declaration: loop}
	}
	testRunEntryOwnerEligibilityCaseTail(
		t,
		&testRunEntryOwnerEligibilityCaseTailInputs{
			testCaseInput: &testCaseInput,
			ready:         &ready,
			d:             &d,
			owner:         &owner,
			st:            &st,
			root:          root,
		},
	)
}

func testRunEntryOwnerEligibilityCaseTail(t *testing.T, tailCaseInput *testRunEntryOwnerEligibilityCaseTailInputs) {
	t.Helper()
	if (*(*tailCaseInput.testCaseInput)) == "production_declaration" ||
		(*(*tailCaseInput.testCaseInput)) == "owner_production" ||
		(*(*tailCaseInput.testCaseInput)) ==
			"foreign_production" {
		(*tailCaseInput.ready).
			DependsOn = nil
		source := manifest.BootstrapSourceID
		if (*(*tailCaseInput.testCaseInput)) == "foreign_production" {
			source.Name = "foreign"
		}
		(*tailCaseInput.d).
			loader.Index.Records[(*tailCaseInput.ready).Named()] = manifest.DiscoveryRecord{
			Productions: []manifest.Production{
				{
					Owner:       testutil.KustomizationID("apps", "producer"),
					Declaration: testutil.KustomizationID("apps", "sibling"),
					Source:      source,
				},
			},
		}
		if (*(*tailCaseInput.testCaseInput)) == "owner_production" {
			(*tailCaseInput.d).
				loader.Index.Records[(*tailCaseInput.ready).Named()] = manifest.DiscoveryRecord{
				Productions: []manifest.Production{{Owner: (*tailCaseInput.owner).Named(), Source: source}},
			}
		}
	}
	assert.FatalIf(
		t,
		(*(*tailCaseInput.testCaseInput)) != "transitive_admitted" && (*tailCaseInput.st).GetObject((*tailCaseInput.ready).Named()) != nil ||
			len((*tailCaseInput.d).
				loader.Index.Records[(*tailCaseInput.ready).Named()].Refs,
			) != 0,
		"%v",
		"index-only prerequisite gained store or ordering-ref authority",
	)
	selected, err := (*tailCaseInput.d).bindEntry(t.Context(), tailCaseInput.root)
	assert.NoError(t, err)
	wantOwner := (*(*tailCaseInput.testCaseInput)) == "cycle" || (*(*tailCaseInput.testCaseInput)) == "self_cycle" ||
		(*(*tailCaseInput.testCaseInput)) == "foreign_production" ||
		(*(*tailCaseInput.testCaseInput)) == "source_absent_independent"
	assert.Equal(t, selected == (*tailCaseInput.owner), wantOwner)
	assert.FatalIf(
		t,
		!wantOwner && !selected.Named().ReportHidden(),
		"%v",
		"captured prerequisite did not select the literal entry",
	)
	if (*(*tailCaseInput.testCaseInput)) == "deferred_required" ||
		(*(*tailCaseInput.testCaseInput)) == "deferred_optional" {
		{
			_, prepared := (*tailCaseInput.d).prepared[(*tailCaseInput.owner).Named()]
			assert.FatalIf(t, prepared, "%v", "referenced substitution admitted an incomplete preparation")
		}
	}
	if strings.HasPrefix(*(*tailCaseInput.testCaseInput), "source_absent_") {
		owner, st, d := *tailCaseInput.owner, *tailCaseInput.st, *tailCaseInput.d
		assert.Equal(t, st.GetDeclaration(owner.Named()), manifest.BaseManifest(owner))
		assert.Equal(
			t,
			st.GetDeclaration(owner.Named()).(*manifest.Kustomization).EffectiveSourceID(),
			owner.EffectiveSourceID(),
		)
		assert.Equal(t, d.prepared[owner.Named()] == nil, true)
		_, _, emission := st.GetEmission(owner.Named())
		defer emission.Finish()
		assert.Equal(t, emission.Complete, false)
		assert.Equal(t, len(emission.Manifests), 0)
	}
	if (*(*tailCaseInput.testCaseInput)) == "effective_batch" {
		assert.FatalIf(t, !slices.ContainsFunc((*tailCaseInput.d).
			prepared[(*tailCaseInput.owner).Named()].children, func(c store.Child) bool { return c.Obj.Named() == testutil.KustomizationID("apps", "sibling") },
		), "%v", "eligibility did not inspect the transformed batch")
	}
	if (*(*tailCaseInput.testCaseInput)) == "stable_then_changed" {
		previous := (*tailCaseInput.d).prepared[(*tailCaseInput.owner).Named()].receipt
		input, err := kustomize.SourceInput((*tailCaseInput.st), selected)
		assert.NoError(t, err)
		_, preparationErr := (*tailCaseInput.d).prepareProducer(t.Context(), selected, input, nil)
		assert.NoError(t, preparationErr)
		declaration := (*tailCaseInput.d).loader.Index.Records[(*tailCaseInput.owner).Named()].Declaration
		assert.FatalIf(
			t,
			declaration == nil || !manifest.Equal(declaration, (*tailCaseInput.owner)),
			"%v",
			"literal registration erased the original authored declaration",
		)
		assert.Equal(t, bindEntryForTest(t, (*tailCaseInput.d), tailCaseInput.root), selected)
		assert.Equal(t, (*tailCaseInput.d).prepared[(*tailCaseInput.owner).Named()].receipt, previous)
		independent := *(*tailCaseInput.ready)
		independent.DependsOn = nil
		(*tailCaseInput.d).
			loader.Index.Records[(*tailCaseInput.ready).Named()] = manifest.DiscoveryRecord{Declaration: &independent}
		assert.Equal(t, bindEntryForTest(t, (*tailCaseInput.d), tailCaseInput.root), (*tailCaseInput.owner))
		assert.Equal(t, (*tailCaseInput.d).prepared[(*tailCaseInput.owner).Named()].receipt, previous)
		assert.FatalIf(
			t,
			len((*tailCaseInput.ready).DependsOn) != 1,
			"%v",
			"eligibility mutated the borrowed prerequisite",
		)
		projected := (*tailCaseInput.owner).Clone()
		projected.DependsOn = []kustomizev1.DependencyReference{{Name: "${NEXT}", Namespace: "${NS}"}}
		parent := &manifest.ResourceSet{Name: "updates", Namespace: "apps"}
		(*tailCaseInput.st).AddObject(parent)
		(*tailCaseInput.st).RecordEmitted(parent.Named(), &store.Emission{
			Children: []store.Child{{Obj: projected, Doc: testutil.ObjectDocument(projected)}}, Complete: true,
		}, nil)
		projected = projected.Clone()
		projected.DependsOn = []kustomizev1.DependencyReference{{Name: "sibling", Namespace: "apps"}}
		(*tailCaseInput.st).RecordEmitted(parent.Named(), &store.Emission{
			Children: []store.Child{{Obj: projected, Doc: testutil.ObjectDocument(projected)}}, Complete: true,
		}, nil)
		assert.FatalIf(
			t,
			!bindEntryForTest(t, (*tailCaseInput.d), tailCaseInput.root).Named().ReportHidden(),
			"%v",
			"new owner/snapshot retained the independent decision",
		)
		projected = projected.Clone()
		projected.DependsOn[0].Name = "ready"
		(*tailCaseInput.st).RecordEmitted(parent.Named(), &store.Emission{
			Children: []store.Child{{Obj: projected, Doc: testutil.ObjectDocument(projected)}}, Complete: true,
		}, nil)
		assert.Equal(t, bindEntryForTest(t, (*tailCaseInput.d), tailCaseInput.root), projected)
		before := (*tailCaseInput.d).prepared[projected.Named()]
		replacement := *before.source
		replacement.Key = "new-source"
		replacement.Content = "new-content"
		(*tailCaseInput.st).
			SetArtifact(manifest.BootstrapSourceID, &replacement)
		assert.Equal(t, bindEntryForTest(t, (*tailCaseInput.d), tailCaseInput.root), projected)
		assert.Equal(t, (*tailCaseInput.d).prepared[projected.Named()].source, &replacement)
	}
}

func previousPackageHistory(
	t *testing.T,
	trees *kustomize.TreeCache,
	req *kustomize.RenderRequest,
) kustomize.EntryEvidence {
	t.Helper()
	docs, receipt, available := trees.PreviousRender(t.Context(), *req)
	base.PrepareDocuments(req.Spec, docs)
	records, complete := trees.RenderHistory(req.Spec.Named(), receipt, kustomize.PrepareShape(req, docs).Content())
	if !available || !complete {
		return kustomize.EntryEvidence{}
	}
	return kustomize.EntryEvidence{Owner: req.Spec.Named(), Records: records}
}
