package discovery

import (
	"archive/tar"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil/assert"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestResolveEntrySources_MissingNonGit(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindBucket, manifest.KindExternalArtifact, manifest.KindHelmRepository} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			bootstrap := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				LocalRoot: root,
				FS: fstest.MapFS{
					"apps/file":  {Data: []byte("decoy")},
					"Chart.yaml": {Data: []byte(manifesttest.ChartMetadata("decoy", "1.0.0"))},
				},
			}
			st.SetArtifact(manifest.BootstrapSourceID, bootstrap)
			consumer := &manifest.Kustomization{
				Name:      "consumer",
				Namespace: "apps",
				Path:      "./apps",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: "missing"},
			}
			st.AddObject(consumer)
			id := consumer.SourceID()
			d := Session{cfg: Config{Path: root, Store: st}}

			count, err := d.resolveTestSources(t.Context(), true)
			assert.NoError(t, err)
			_, artifact, _, err := d.admission().Resolve(t.Context(), id, nil, nil)
			assert.NoError(t, err)
			if kind == manifest.KindHelmRepository || kind == manifest.KindExternalArtifact {
				assert.Equal(t, count, 0)
				assert.Equal(t, artifact == nil, true)
				assert.Equal(t, st.GetObject(id) == nil, true)
				assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == nil, true)
				status, ok := st.GetStatus(id)
				assert.Equal(t, ok && status.Status == store.StatusReady, false)
			} else {
				assert.Equal(t, count, 1)
				assert.Equal(t, st.GetObject(id).Named(), id)
				assert.Equal(t, artifact == st.GetArtifact(id, store.ArtifactContent), true)
				assert.Equal(t, (artifact.Provider == store.ProviderAlias), true)
				assert.Equal(t, artifact.Key, "")
				body, readErr := fs.ReadFile(artifact.FS, "apps/file")
				assert.NoError(t, readErr)
				assert.Equal(t, string(body), "decoy")
				status, ok := st.GetStatus(id)
				assert.Equal(t, ok, true)
				assert.Equal(t, status.Status, store.StatusReady)
			}

			assert.FatalIf(
				t,
				st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent) != bootstrap,
				"%v",
				"canonical bootstrap changed",
			)
		})
	}
}

func TestResolveEntrySources_Content(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		provider store.SourceProvider
	}{
		{name: "observed alias", provider: store.ProviderAlias},
		{name: "observed commit", provider: store.ProviderCommit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := store.New()
			id := (&manifest.GitRepository{Name: "cluster-repository", Namespace: "flux-system"}).Named()
			input := &store.SourceArtifact{FS: fstest.MapFS{}, Content: "checkout", Provider: store.ProviderInput}
			st.SetArtifact(manifest.BootstrapSourceID, input)
			var reads store.ReadSet
			reads.Init(st, id, nil)
			defer reads.Close()
			reads.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
			observed := (&store.SourceArtifact{
				FS: fstest.MapFS{}, Content: "stored source", Provider: tc.provider,
			}).WithReads(&reads)
			st.SetArtifact(id, observed)

			d := Session{
				cfg: Config{Store: st, Input: input},
				resolvedSources: &entrySourcePublisher{
					mutable: map[manifest.NamedResource]entryResolution{},
				},
			}
			_, err := d.resolveEntrySource(t.Context(), d.admission(), id, &entrySourceGroup{scoped: true})
			assert.NoError(t, err)
			got := d.resolvedSources.snapshot()[id]
			assert.Equal(t, got.provider, tc.provider)
			assert.Equal(t, got.object == nil, true)
			assert.Equal(t, got.artifact == nil, true)
			assert.Equal(t, got.viewKey, sourceViewKey{})
			assert.Equal(t, d.sourceMaterial(id, &got) == observed, true)

			mismatch := *observed
			mismatch.Provider = store.ProviderFetch
			st.SetArtifact(id, &mismatch)
			assert.Equal(t, d.sourceMaterial(id, &got) == nil, true)

			st.SetArtifact(id, observed)
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{Content: "new checkout"})
			assert.Equal(t, reads.Valid(), false)
			assert.Equal(t, d.sourceMaterial(id, &got) == nil, true)
		})
	}
	t.Run("shallow unavailable pin", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		repo := testutil.GitInit(t, root)
		testutil.WriteFile(t, root, "apps/file", "shallow input")
		head := testutil.GitCommitAll(
			t,
			repo,
			"head",
			&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}},
		)
		assert.NoError(t, repo.Storer.SetShallow([]plumbing.Hash{head}))
		st := store.New()
		declared := &manifest.GitRepository{
			Name: "pinned", Namespace: "sources", URL: "https://fixture.invalid/cluster",
			Reference: &sourcev1.GitRepositoryRef{Commit: strings.Repeat("1", 40)},
		}
		st.AddObject(declared)
		consumer := &manifest.Kustomization{
			Name:      "consumer",
			Namespace: "apps",
			Path:      "./apps",
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Kind:      manifest.KindOCIRepository,
				Name:      "arbitrary",
				Namespace: "other",
			},
		}
		st.AddObject(consumer)
		d := Session{cfg: Config{Path: root, RepoRoot: root, Store: st, SelfURLs: []string{declared.URL}}}
		_, err := d.resolveTestSources(t.Context(), true)
		assert.NoError(t, err)
		assert.Equal(t, st.GetArtifact(declared.Named(), store.ArtifactContent) == nil, true)
		assert.Equal(t, st.GetObject(declared.Named()) == declared, true)
		warnings := st.Warnings()
		assert.Equal(t, len(warnings), 1)
		assert.Equal(t, warnings[0].Category, manifest.WarnSourceRefUnavailable)
		assert.Equal(t, warnings[0].Resource, declared.Named())
		artifact, ok := st.GetArtifact(consumer.SourceID(), store.ArtifactContent).(*store.SourceArtifact)
		assert.Equal(t, ok, true)
		assert.Equal(t, (artifact.Provider == store.ProviderAlias), true)
		body, err := fs.ReadFile(artifact.FS, "apps/file")
		assert.NoError(t, err)
		assert.Equal(t, string(body), "shallow input")
	})
	owner := cachetest.New(t, "", cache.New)
	input, _, key, err := owner.Acquire(
		t.Context(),
		cache.ArchiveKey{Policy: "fixed", Content: t.Name()},
		&cache.Policy{MaxAge: cache.Forever},
		func(_ context.Context, target cache.ProducerInput) (cache.ProducerResult, error) {
			writer := tar.NewWriter(target)
			if err := writer.AddFS(
				fstest.MapFS{"apps/file": {Data: []byte("selected")}, "other/file": {Data: []byte("other")}},
			); err != nil {
				return cache.ProducerResult{}, err
			}
			return cache.ProducerResult{}, writer.Close()
		},
	)

	assert.FatalIf(t, err != nil, "%v", err)

	bootstrap := &store.SourceArtifact{
		FS:        input,
		Key:       key,
		Content:   cache.AcquisitionIdentity(input),
		LocalRoot: "/input",
		LocalPath: "/input",
		Revision:  "first",
	}
	obj := &manifest.GitRepository{Name: "alias", Namespace: "apps"}
	candidate := entryResolution{input: bootstrap, object: obj, git: obj}

	for _, phase := range []string{"warm", "metadata", "sparse", "mutable"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			testResolveEntrySourcesContentCase(
				t,
				testResolveEntrySourcesContentCaseInputs{
					bootstrap: &bootstrap,
					obj:       &obj,
					candidate: &candidate,
					phase:     &phase,
				},
			)
		},
		)
	}
}

func TestResolveEntrySources_IndexedDeclarations(t *testing.T) {
	t.Parallel()
	t.Run("outside selected entry", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		testutil.WriteManifests(
			t,
			root,
			"entry/consumer.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"consumer",
				"./payload",
				kustomizev1.CrossNamespaceSourceReference{
					Kind:      sourcev1.OCIRepositoryKind,
					Name:      "outside",
					Namespace: "sources",
				},
			),
		)
		testutil.WriteFile(
			t,
			root,
			"outside/source.yaml",
			manifesttest.YAML(
				&sourcev1.OCIRepository{
					Name:      "outside",
					Namespace: "sources",
					Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/actual"},
				},
			),
		)
		st := store.New()
		l := loader.New(st)
		t.Cleanup(l.Close)
		l.SourceRoot = root
		requester := testutil.KustomizationID("apps", "consumer")
		configureSelection(t, l, selection.Request{Roots: []manifest.NamedResource{requester}})
		d := Session{cfg: Config{Path: filepath.Join(root, "entry"), RepoRoot: root, Store: st}, loader: l}
		_, err := d.resolveTestSources(t.Context(), false)
		assert.NoError(t, err)
		_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.Admit(t.Context(), root))
		id := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "sources",
			Name:      "outside",
		}
		assert.Equal(t, l.CatalogObject(id) != nil, true)
		before := l.Options.Session.Snapshot().Output(id)
		assert.Equal(t, before, false)
		count, err := d.resolveTestSources(t.Context(), true)
		assert.NoError(t, err)
		assert.Equal(t, count, 0)
		assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == nil, true)
		assert.Equal(t, l.Options.Session.Snapshot().Output(id), before)
	})
	for _, stored := range []bool{false, true} {
		t.Run(fmt.Sprintf("missing chart/stored=%t", stored), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteManifests(
				t,
				root,
				"release.yaml",
				&helmv2.HelmRelease{
					Name:      "release",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind: sourcev1.OCIRepositoryKind,
							Name: "missing",
						},
					},
				},
			)
			st := store.New()
			l := loader.New(st)
			l.SourceRoot = root
			requester := &manifest.HelmRelease{
				Name: "release", Namespace: "apps",
				ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "missing"},
			}
			d := Session{cfg: Config{Path: root, RepoRoot: root, Store: st}, loader: l}
			_, err := d.resolveTestSources(t.Context(), false)
			assert.NoError(t, err)
			_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			assert.Equal(t, st.GetObject(requester.Named()) == nil, true)
			if stored {
				st.AddObject(requester)
			}
			groups := map[manifest.NamedResource]*entrySourceGroup{}
			d.addMissingSources(groups)
			chartSource := requester.ChartSource()
			group, found := groups[chartSource]
			assert.Equal(t, found, true)
			if stored {
				assert.Diff(t, group.refs, []manifest.NamedResource{requester.Named()})
			}
			count, err := d.resolveTestSources(t.Context(), true)
			assert.NoError(t, err)
			assert.Equal(t, count, 0)
			assert.Equal(t, st.GetObject(chartSource) == nil, true)
			assert.Equal(t, st.GetArtifact(chartSource, store.ArtifactContent) == nil, true)
		})
	}

	t.Run("git changed only", func(t *testing.T) {
		t.Parallel()
		kind, independent := manifest.KindOCIRepository, false
		testResolveEntrySourcesIndexedDeclarationsCase(t, testResolveEntrySourcesIndexedDeclarationsCaseInputs{
			kind: &kind, independent: &independent, changed: true,
		})
	})
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindHelmRepository, manifest.KindBucket, manifest.KindHelmChart, manifest.KindExternalArtifact} {
		for _, independent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/independent=%t", kind, independent), func(t *testing.T) {
				t.Parallel()
				testResolveEntrySourcesIndexedDeclarationsCase(
					t,
					testResolveEntrySourcesIndexedDeclarationsCaseInputs{kind: &kind, independent: &independent},
				)
			},
			)
		}
	}
}

type testResolveEntrySourcesContentCaseInputs struct {
	bootstrap **store.SourceArtifact
	obj       **manifest.GitRepository
	candidate *entryResolution
	phase     *string
}

func testResolveEntrySourcesContentCase(t *testing.T, testCaseInput testResolveEntrySourcesContentCaseInputs) {
	t.Helper()

	d := Admission{aliasViews: sourceViews{}}
	selected := *testCaseInput.candidate
	first, key, err := d.entrySourceView(t.Context(), &selected)

	assert.FatalIf(t, err != nil, "%v", err)

	d.aliasViews.remember(key, first)
	cloned := *(*testCaseInput.bootstrap)
	selected.input = &cloned
	switch *testCaseInput.phase {
	case "metadata":
		cloned.Revision = "next"
		cloned.Metadata = map[string]string{"org.opencontainers.image.revision": "next"}
	case "sparse":
		shaped := *(*testCaseInput.obj)
		shaped.SparseCheckout = []string{"other"}
		selected.git = &shaped
	case "mutable":
		cloned.Content = ""
		cloned.Key = ""
		cloned.FS = fstest.MapFS{"apps/file": {Data: []byte("selected")}}
	}
	got, _, err := d.entrySourceView(t.Context(), &selected)

	assert.FatalIf(t, err != nil, "%v", err)

	_, identity, err := source.OperationView(t.Context(), got.FS)
	if err != nil || got.Content != identity {
		t.Fatalf("view identity = %q, want %q: %v", got.Content, identity, err)
	}
	if (*testCaseInput.phase) == "mutable" {
		assert.FatalIf(t, got.Content != "", "%v", "mutable alias acquired a generation")
	} else if got.Content == "" || (got.Content == first.Content) != ((*testCaseInput.phase) != "sparse") {
		t.Fatalf("shaped identity = %q, first %q", got.Content, first.Content)
	}
}

type testResolveEntrySourcesIndexedDeclarationsCaseInputs struct {
	kind        *string
	independent *bool
	changed     bool
}

func testResolveEntrySourcesIndexedDeclarationsCase(
	t *testing.T,
	testCaseInput testResolveEntrySourcesIndexedDeclarationsCaseInputs,
) {
	t.Helper()

	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      (*testCaseInput.kind),
		Namespace: "sources",
		Name:      "declared",
	}
	meta := metav1.ObjectMeta{Name: "declared", Namespace: "sources", UID: "authored-source"}
	interval := metav1.Duration{Duration: 5 * time.Minute}
	var declaration runtime.Object
	switch *testCaseInput.kind {
	case manifest.KindGitRepository:
		declaration = &sourcev1.GitRepository{
			ObjectMeta: meta,
			Spec:       sourcev1.GitRepositorySpec{URL: "https://fixture.invalid/actual", Interval: interval},
		}
	case manifest.KindExternalArtifact:
		declaration = &sourcev1.ExternalArtifact{ObjectMeta: meta}
	case manifest.KindHelmRepository:
		declaration = &sourcev1.HelmRepository{
			ObjectMeta: meta,
			Spec:       sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts", Interval: interval},
		}
	case manifest.KindHelmChart:
		declaration = &sourcev1.HelmChart{
			ObjectMeta: meta,
			Spec: sourcev1.HelmChartSpec{
				Chart: "app",
				SourceRef: sourcev1.LocalHelmChartSourceReference{
					Kind: sourcev1.HelmRepositoryKind,
					Name: "repository",
				},
				Interval: interval,
			},
		}
	case manifest.KindBucket:
		declaration = &sourcev1.Bucket{
			ObjectMeta: meta,
			Spec:       sourcev1.BucketSpec{Endpoint: "fixture.invalid", BucketName: "published", Interval: interval},
		}
	case manifest.KindOCIRepository:
		declaration = &sourcev1.OCIRepository{
			ObjectMeta: meta,
			Spec:       sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/artifact", Interval: &interval},
		}
	}
	testutil.WriteManifests(t, root, "entry/source.yaml", declaration)
	testutil.GitCommitAll(t, repo, "indexed declaration", &git.CommitOptions{
		Author: &object.Signature{Name: "t", Email: "t@e"},
	})
	testutil.WriteFile(t, root, ".gitignore", "*.yaml\n")
	testutil.WriteManifests(
		t,
		root,
		"entry/ignored.yaml",
		manifesttest.KustomizationFrom("apps", "ignored", "./payload", manifesttest.GitSource("", "ignored-source")),
	)
	st := store.New()
	l := loader.New(st)
	l.SourceRoot = root
	var requester manifest.BaseManifest = &manifest.Kustomization{Name: "requester", Namespace: "apps", Path: "./payload", SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: (*testCaseInput.kind), Name: id.Name, Namespace: id.Namespace}}
	if (*testCaseInput.kind) == manifest.KindHelmRepository {
		var err error
		parseDocResult, parseDocResultErr := manifest.ParseDoc(
			manifesttest.Document(
				&helmv2.HelmRelease{
					Name:      "requester",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart: "chart",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind:      (*testCaseInput.kind),
									Name:      id.Name,
									Namespace: id.Namespace,
								},
							},
						},
					},
				},
			),
			manifest.ParseDocOptions{},
		)
		requester, err = parseDocResult.Object, parseDocResultErr

		assert.FatalIf(t, err != nil, "%v", err)
	}
	if (*testCaseInput.kind) == manifest.KindHelmChart {
		requester = &manifest.HelmRelease{
			Name: "requester", Namespace: "apps",
			ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: id.Kind, Name: id.Name, Namespace: id.Namespace},
		}
	}
	cfg := Config{
		Path:     filepath.Join(root, "entry"),
		RepoRoot: root,
		Store:    st,
		Selection: selection.Request{
			Roots:   []manifest.NamedResource{requester.Named()},
			Changed: testCaseInput.changed,
		},
	}
	if *testCaseInput.independent {
		cfg.Selection.Roots = []manifest.NamedResource{id}
	}
	configureSelection(t, l, cfg.Selection)
	if testCaseInput.changed {
		cfg.Changes = detectChanges(t, []string{"payload/input.yaml"}, []string{"payload/input.yaml"})
		l.Options.Changes = cfg.Changes
	}
	d := Session{cfg: cfg, loader: l}

	{
		_, err := d.resolveTestSources(t.Context(), false)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		_, err := l.Load(t.Context(), cfg.Path, manifest.NamedResource{}, nil)
		assert.FatalIf(t, err != nil, "%v", err)
	}

	assert.NoError(t, l.Admit(t.Context(), root))
	ignored := testutil.KustomizationID("apps", "ignored")
	_, ignoredIndexed := l.Index.Lookup(ignored)
	assert.Equal(t, ignoredIndexed, false)
	record, indexed := l.Index.Lookup(id)

	assert.FatalIf(
		t,
		!indexed || st.GetObject(id) != nil,
		"%v",
		"source was not indexed without publication",
	)

	body, err := os.ReadFile(record.Path)

	assert.FatalIf(t, err != nil, "%v", err)

	documents, err := manifest.DecodeDocs(strings.NewReader(string(body)), manifest.IncidentalDocuments)

	assert.FatalIf(t, err != nil, "%v", err)

	parseDocResult2, err := manifest.ParseDoc(documents[0].Document, manifest.ParseDocOptions{})
	expected := parseDocResult2.Object

	assert.FatalIf(t, err != nil, "%v", err)

	before := manifest.Fingerprint(expected)
	if !(*testCaseInput.independent) {
		st.AddObject(requester)
	}

	{
		count, err := d.resolveTestSources(t.Context(), true)
		assert.FatalIf(t, err != nil || count != 0, "declared source resolution = %d, %v", count, err)
	}

	obj, doc, emission := st.GetEmission(id)
	emission.Finish()

	assert.FatalIf(
		t,
		obj == nil || manifest.Fingerprint(obj) != before || doc == nil,
		"authored declaration missing: object=%v document=%v",
		obj,
		doc,
	)

	assert.FatalIf(
		t,
		doc["metadata"].(map[string]any)["uid"] != "authored-source",
		"authored document changed: %v",
		doc,
	)

	assert.FatalIf(
		t,
		st.GetArtifact(id, store.ArtifactContent) != nil,
		"%v",
		"explicit non-Git declaration acquired a local artifact",
	)
	assert.Equal(t, st.GetObject(ignored) == nil, true)
	ignoredSource := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindGitRepository,
		Namespace: "apps", Name: "ignored-source",
	}
	assert.Equal(t, st.GetObject(ignoredSource) == nil, true)
	assert.Equal(t, st.GetArtifact(ignoredSource, store.ArtifactContent) == nil, true)
}

func TestRun_ProducedBootstrapOCI(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"indexed application", "emitted source"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			sourceID := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "flux-system",
				Name:      "flux-system",
			}
			testutil.WriteManifests(
				t,
				root,
				"entry/consumer.yaml",
				manifesttest.KustomizationFrom(
					"flux-system",
					"consumer",
					"./payload",
					kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "flux-system"},
				),
			)
			testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
			if route == "indexed application" {
				testutil.WriteFile(
					t,
					root,
					"entry/operator.yaml",
					manifesttest.YAML(
						&fluxopv1.FluxInstance{
							Name:      "flux",
							Namespace: "flux-system",
							Spec: fluxopv1.FluxInstanceSpec{
								Sync: &fluxopv1.Sync{
									Kind: sourcev1.OCIRepositoryKind,
									Name: "flux-system",
									URL:  "oci://fixture.invalid/cluster",
									Ref:  "latest",
									Path: "./payload",
								},
							},
						},
					),
				)
			} else {
				owner := &manifest.Kustomization{Name: "producer", Namespace: "flux-system"}
				st.AddObject(owner)
				declared := &manifest.OCIRepository{
					Name:      sourceID.Name,
					Namespace: sourceID.Namespace,
					URL:       "oci://fixture.invalid/cluster",
				}
				st.RecordEmitted(
					owner.Named(),
					&store.Emission{Children: []store.Child{{Obj: declared}}, Complete: true},
					nil,
				)
			}
			result, err := Run(
				t.Context(),
				testConfig(t, Config{Path: filepath.Join(root, "entry"), RepoRoot: root, Store: st}),
			)
			assert.NoError(t, err)
			t.Cleanup(result.Close)
			artifact, _ := st.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
			assert.Equal(t, artifact != nil, route == "indexed application")
			sourceObject := st.GetDeclaration(sourceID)
			if route == "indexed application" {
				assert.Equal(t, sourceObject, result.Admission.resolvedSources.snapshot()[sourceID].object)
				assert.Equal(t, result.Admission.Provider(sourceID, nil, nil), store.ProviderAlias)
			}
			declaration, ok := sourceObject.(*manifest.OCIRepository)
			assert.Equal(t, ok, true)
			if ok {
				assert.Equal(t, declaration.URL, "oci://fixture.invalid/cluster")
			}
			for _, warning := range result.Admission.Warnings(st.Warnings()) {
				assert.Equal(t, warning.Category == manifest.WarnBootstrapAliases, false)
			}
		})
	}
}

type syncAliasWarningSource struct {
	kind, url, ref string
}

type syncAliasWarningCase struct {
	namespace, sync, alias string
	warning                []string
}

func TestRun_DeclaredSyncAliasWarning(t *testing.T) {
	t.Parallel()
	for _, tc := range []syncAliasWarningSource{
		{kind: manifest.KindOCIRepository, url: "oci://fixture.invalid/cluster", ref: "latest"},
		{kind: manifest.KindGitRepository, url: "https://fixture.invalid/cluster", ref: "refs/heads/main"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			t.Parallel()
			for _, scenario := range []syncAliasWarningCase{
				{namespace: "flux-system", sync: "flux-system", alias: "other-name"},
				{namespace: "flux-system", sync: "named-sync", alias: "other-name", warning: []string{"named-sync", "other-name"}},
				{namespace: "fleet", sync: "fleet", alias: "other-name"},
				{namespace: "fleet", sync: "named-sync", alias: "fleet", warning: []string{"fleet", "named-sync"}},
			} {
				t.Run(scenario.namespace+"/"+scenario.sync, func(t *testing.T) {
					t.Parallel()
					testDeclaredSyncAliasWarning(t, &scenario, &tc)
				})
			}
		})
	}
}

func testDeclaredSyncAliasWarning(t *testing.T, scenario *syncAliasWarningCase, declared *syncAliasWarningSource) {
	t.Helper()
	root := testutil.TempDir(t)
	kind := declared.kind
	sync := &fluxopv1.Sync{Kind: kind, URL: declared.url, Ref: declared.ref, Path: "./entry"}
	if scenario.sync != scenario.namespace {
		sync.Name = scenario.sync
	}
	testutil.WriteManifests(
		t,
		root,
		"entry/instance.yaml",
		&fluxopv1.FluxInstance{
			Name:      "flux",
			Namespace: scenario.namespace,
			Spec:      fluxopv1.FluxInstanceSpec{Sync: sync},
		},
	)
	for _, name := range []string{scenario.sync, scenario.alias} {
		testutil.WriteManifests(
			t,
			root,
			"entry/"+name+".yaml",
			manifesttest.KustomizationFrom(
				scenario.namespace,
				name+"-apps",
				"./payload",
				kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: name},
			),
		)
	}
	testutil.WriteFile(t, root, "payload/kustomization.yaml", manifesttest.Resources())
	st := store.New()
	result, err := Run(
		t.Context(),
		testConfig(t, Config{Path: filepath.Join(root, "entry"), RepoRoot: root, Store: st}),
	)
	assert.NoError(t, err)
	t.Cleanup(result.Close)
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      kind,
		Namespace: scenario.namespace,
		Name:      scenario.sync,
	}
	assert.Equal(t, result.Admission.Provider(id, nil, nil).WorkingTree(), true)
	id.Name = scenario.alias
	assert.Equal(t, result.Admission.Provider(id, nil, nil), store.ProviderAlias)
	var want []string
	for _, name := range scenario.warning {
		id.Name = name
		want = append(want, id.String())
	}
	if len(want) != 0 {
		want = append(want, root)
	}
	for _, warnings := range [][]manifest.Warning{st.Warnings(), result.Admission.Warnings(st.Warnings())} {
		var details []string
		for i := range warnings {
			if warnings[i].Category == manifest.WarnBootstrapAliases {
				assert.Equal(t, warnings[i].Count, 1)
				details = append(details, warnings[i].Detail...)
			}
		}
		assert.FatalIf(t, !slices.Equal(details, want), "alias warning details = %v, want %v", details, want)
	}
}
