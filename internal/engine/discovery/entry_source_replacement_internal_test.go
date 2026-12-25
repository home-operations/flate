package discovery

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"testing/fstest"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/helmchart"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestAdmission_ReplacementKeepsSelfSourceMaterial(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "apps/file", "dirty local material")
	document := manifesttest.Document(
		&sourcev1.GitRepository{
			Name:      "self",
			Namespace: "apps",
			Spec: sourcev1.GitRepositorySpec{
				Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
				URL:       "https://fixture.invalid/self.git",
			},
		},
	)
	parsed, err := manifest.ParseDoc(document, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	st := store.New()
	st.AddObject(parsed.Object)
	result, err := Run(t.Context(), Config{Path: root, Store: st, SelfURLs: []string{"ssh://git@fixture.invalid/self"}})
	assert.NoError(t, err)
	t.Cleanup(result.Close)
	id := parsed.Object.Named()
	before := st.GetArtifact(id, store.ArtifactContent).(*store.SourceArtifact)
	document["metadata"] = map[string]any{
		"name":      "self",
		"namespace": "apps",
		"labels":    map[string]any{"rendered": "true"},
	}
	updated, err := manifest.ParseDoc(document, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	replacement := updated.Object
	st.AddObject(replacement)
	assert.NoError(t, constructAdmissionTest(t.Context(), result.Admission, id))
	child, material, _, err := result.Admission.Resolve(t.Context(), id, replacement, nil)
	assert.NoError(t, err)
	assert.Equal(t, child.Obj == replacement, true)
	assert.Equal(
		t,
		material.SameMaterial(before, store.ArtifactContent|store.ArtifactRevision|store.ArtifactOrigin),
		true,
	)
	assert.Equal(t, material.Reads.Valid(), true)
	data, err := fs.ReadFile(material.FS, "apps/file")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "dirty local material")
}

func TestAdmission_ReplacementWithdrawsSyntheticArtifact(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindGitRepository, manifest.KindOCIRepository, manifest.KindBucket} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			for _, supplied := range []bool{false, true} {
				t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
					t.Parallel()
					st := store.New()
					result, err := Run(t.Context(), Config{Path: t.TempDir(), Store: st})
					assert.NoError(t, err)
					t.Cleanup(result.Close)
					id := manifest.NamedResource{
						Group: manifest.SourceDomain, Kind: kind, Namespace: "apps", Name: "shared",
					}
					published, err := result.Admission.Publish(
						t.Context(), id, aliasRequestReads(t, st, id),
						func(store.Child) (bool, error) { return true, nil },
					)
					assert.NoError(t, err)
					assert.Equal(t, published, true)
					assert.NoError(t, constructAdmissionTest(t.Context(), result.Admission, id))
					alias := st.GetArtifact(id, store.ArtifactContent)
					assert.Equal(t, alias != nil, true)
					actual, err := manifest.ParseDoc(
						declaredSource(id, "https://fixture.invalid/actual", nil).Object,
						manifest.ParseDocOptions{},
					)
					assert.NoError(t, err)
					st.AddObject(actual.Object)
					var material *store.SourceArtifact
					if supplied {
						material = &store.SourceArtifact{FS: fstest.MapFS{}, LocalPath: t.TempDir()}
						st.SetArtifact(id, material)
					}
					assert.NoError(t, constructAdmissionTest(t.Context(), result.Admission, id))
					child, local, _, err := result.Admission.Resolve(t.Context(), id, actual.Object, nil)
					assert.NoError(t, err)
					assert.Equal(t, child.Obj == actual.Object, true)
					assert.Equal(t, local == nil, true)
					if supplied {
						assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == material, true)
					} else {
						assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == nil, true)
					}
				})
			}
		})
	}
}

func TestResolveEntrySources_RefreshPreservesSuppliedArtifact(t *testing.T) {
	t.Parallel()
	for _, configured := range []bool{false, true} {
		t.Run(fmt.Sprintf("configured=%t", configured), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			stored := &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{"marker": {Data: []byte("stored")}},
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, stored)
			cfg := Config{Path: root, Store: st}
			want := "stored"
			if configured {
				cfg.Input = &store.SourceArtifact{
					Provider: store.ProviderInput, LocalPath: root,
					FS: fstest.MapFS{"marker": {Data: []byte("configured")}},
				}
				want = "configured"
			}
			d := newDiscoverer(&cfg)
			t.Cleanup(d.Close)
			for _, refresh := range []bool{false, true} {
				_, err := d.resolveTestSources(t.Context(), refresh)
				assert.NoError(t, err)
				data, err := fs.ReadFile(d.admission().Input().FS, "marker")
				assert.NoError(t, err)
				assert.Equal(t, string(data), want)
			}
		})
	}
	st := store.New()
	d := Session{cfg: Config{Path: t.TempDir(), Store: st}, loader: loader.New(st)}
	t.Cleanup(d.loader.Close)
	t.Cleanup(d.Close)
	_, err := d.resolveTestSources(t.Context(), false)
	assert.NoError(t, err)
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Namespace: "apps",
		Name:      "shared",
	}
	a := d.admission()
	reads := aliasRequestReads(t, st, id)
	published, err := a.Publish(t.Context(), id, reads, func(store.Child) (bool, error) { return true, nil })
	assert.NoError(t, err)
	assert.Equal(t, published, true)
	accepted := d.resolvedSources.snapshot()[id]
	status, ready := st.GetStatus(id)
	material := &store.SourceArtifact{FS: fstest.MapFS{}, LocalPath: t.TempDir()}
	st.SetArtifact(id, material)
	_, err = d.resolveTestSources(t.Context(), true)
	assert.NoError(t, err)
	if st.GetArtifact(id, store.ArtifactContent) != material {
		t.Fatal("discovery refresh removed the supplied artifact")
	}
	assert.Equal(t, st.GetDeclaration(id) == accepted.object, true)
	assert.Equal(t, d.resolvedSources.snapshot()[id].synthetic, true)
	assert.Equal(t, d.resolvedSources.snapshot()[id].artifact == accepted.artifact, true)
	assert.NoError(t, d.loader.FinalizeIndex(t.Context(), d.cfg.Path, true))
	_, err = d.resolveTestSources(t.Context(), true)
	assert.NoError(t, err)
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent) == material, true)
	assert.Equal(t, st.GetDeclaration(id) == accepted.object, true)
	assert.Equal(t, d.resolvedSources.snapshot()[id].synthetic, true)
	currentStatus, currentReady := st.GetStatus(id)
	assert.Equal(t, currentReady, ready)
	assert.Equal(t, currentStatus, status)
	child, artifact, _, err := a.Resolve(t.Context(), id, accepted.object, nil)
	assert.NoError(t, err)
	assert.Equal(t, child.Obj == nil, true)
	assert.Equal(t, artifact == nil, true)
}

func TestEntrySourceObject_DeclarationContent(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"scoped", "synthetic replacement", "referenced"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			document := manifesttest.Document(
				&sourcev1.OCIRepository{
					Name:      "source",
					Namespace: "apps",
					Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
				},
			)
			child, _, _ := loader.Prepare(manifest.DocOccurrence{Document: document}, manifest.ParseDocOptions{})
			st := store.New()
			requester := &manifest.Kustomization{Name: "requester", Namespace: "apps"}
			st.AddObject(requester)
			session := &Session{
				cfg:             Config{Store: st},
				resolvedSources: &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{}},
			}
			group := &entrySourceGroup{
				object:   child.Obj,
				document: child.Doc,
				refs:     []manifest.NamedResource{requester.Named()},
				scoped:   route == "scoped",
			}
			if route == "synthetic replacement" {
				previous := &manifest.OCIRepository{Name: "source", Namespace: "apps"}
				st.AddObject(previous)
				session.resolvedSources.mutable[previous.Named()] = entryResolution{object: previous, synthetic: true}
			}
			object := session.entrySourceObject(child.Obj.Named(), group)
			assert.Equal(t, object, child.Obj)
			current, doc, emission := st.GetEmission(child.Obj.Named())
			defer emission.Finish()
			assert.Equal(t, current, child.Obj)
			assert.Diff(t, doc, child.Doc)
			content := new(loader.Loader).DeclarationContents()
			assert.Diff(t, content(doc), content(child.Doc))
			assert.Equal(t, content(doc).Exact != "", true)
		})
	}
}

// A refresh MUST NOT re-add a withheld declaration, or its owner's emission never replaces the file copy.
func TestEntrySourceObject_WithheldDeclarationAwaitsEmission(t *testing.T) {
	t.Parallel()
	prepare := func(url string) store.Child {
		child, _, _ := loader.Prepare(
			manifest.DocOccurrence{
				Document: manifesttest.Document(
					&sourcev1.OCIRepository{
						Name:      "source",
						Namespace: "apps",
						Spec:      sourcev1.OCIRepositorySpec{URL: url},
					},
				),
			},
			manifest.ParseDocOptions{},
		)
		return child
	}
	file, rendered := prepare("oci://fixture.invalid/${CHART}"), prepare("oci://fixture.invalid/chart")
	id := file.Obj.Named()
	owner := testutil.KustomizationID("apps", "owner")
	st := store.New()
	st.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
	st.AddDeclaration(store.Declaration{Obj: file.Obj, Doc: file.Doc})
	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		id: {Productions: []manifest.Production{{Owner: owner, Source: manifest.BootstrapSourceID}}},
	}})
	_, _, attempt := st.GetEmission(owner)
	attempt.Complete = true
	st.RecordEmitted(owner, &attempt, nil)
	attempt.Finish()
	assert.Equal(t, st.Withheld(id), true)

	session := &Session{
		cfg:             Config{Store: st},
		resolvedSources: &entrySourcePublisher{mutable: map[manifest.NamedResource]entryResolution{}},
	}
	group := &entrySourceGroup{object: file.Obj, document: file.Doc, refs: []manifest.NamedResource{owner}}
	assert.Equal(t, session.entrySourceObject(id, group), file.Obj)
	assert.Equal(t, st.Withheld(id), true)

	st.RecordEmitted(owner, &store.Emission{
		Children:  []store.Child{rendered},
		Manifests: testutil.DocumentOccurrences([]map[string]any{rendered.Doc}),
		Complete:  true,
	}, nil)
	assert.Equal(t, st.GetDeclaration(id), rendered.Obj)
}

func TestRun_ChartInputRequiresCoveringEmission(t *testing.T) {
	t.Parallel()
	const checkout = "https://example.test/partial.git"
	repo := manifesttest.GitRepository("apps", "sync", checkout)
	repo.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: "main"}
	app := manifesttest.KustomizationFrom("apps", "apps", "./apps", manifesttest.GitSource("", repo.Name))
	app.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, "required")
	charts := &sourcev1.HelmRepository{
		Name:      "charts",
		Namespace: app.Namespace,
		Spec:      sourcev1.HelmRepositorySpec{URL: "https://charts.example.invalid"},
	}
	root := testutil.WriteTree(t, map[string]string{
		"cluster/entry.yaml":       manifesttest.Manifests(repo, app),
		"apps/sources/source.yaml": manifesttest.YAML(charts),
	})
	st := store.New()
	cfg := testConfig(t, Config{
		Path: filepath.Join(root, "cluster"), RepoRoot: root,
		Store: st, SelfURLs: []string{checkout},
		Selection: selection.Request{Changed: true}, Changes: new(change.Set),
	})
	result, err := Run(t.Context(), cfg)
	assert.NoError(t, err)
	t.Cleanup(result.Close)
	st.SetDiscoveryIndex(result.Index)

	sync := (&manifest.GitRepository{Name: "sync", Namespace: "apps"}).Named()
	assert.Equal(t, st.GetDeclaration(sync) != nil, true)
	assert.Equal(t, st.GetArtifact(sync, store.ArtifactContent) != nil, true)

	repository := &manifest.HelmRepository{Name: charts.Name, Namespace: charts.Namespace, URL: charts.Spec.URL}
	id := repository.Named()
	record, found := result.Index.Lookup(id)
	assert.FatalIf(t, !found, "repository missing from discovery index")
	owner := testutil.KustomizationID("apps", "apps")
	assert.Equal(t, slices.Contains(testutil.Owners(record.Productions), owner), true)
	assert.Equal(t, st.GetDeclaration(id), nil)
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent), nil)

	chart := &manifest.HelmChartSource{
		Name: "demo", Namespace: "apps",
		Chart: "demo", Version: "0.1.0",
		SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: id.Kind, Name: id.Name},
	}
	network := new(source.Network)
	t.Cleanup(network.Close)
	fetcher := helmchart.New(nil, helmchart.Config{Cache: cfg.Cache, Network: network, Concurrency: 2})
	for _, published := range []bool{false, true} {
		if published {
			st.AddObject(&manifest.Kustomization{Name: owner.Name, Namespace: owner.Namespace})
			st.RecordEmitted(owner, &store.Emission{Children: []store.Child{{Obj: repository}}, Complete: true}, nil)
			assert.Equal(t, st.GetDeclaration(id) == repository, true)
		}
		var reads store.ReadSet
		reads.Init(st, chart.Named(), nil)
		prepared, fetchErr := fetcher.Fetch(t.Context(), chart, &reads, &cache.Policy{})
		reads.Retire()
		if published {
			assert.NoError(t, fetchErr)
			assert.Equal(t, prepared.Fetch != nil, true)
		} else {
			assert.Equal(t, errors.Is(fetchErr, manifest.ErrObjectNotFound), true)
			assert.Equal(t, prepared.Fetch == nil, true)
		}
	}
}

func declaredSource(id manifest.NamedResource, url string, ref *sourcev1.GitRepositoryRef) *unstructured.Unstructured {
	var declaration runtime.Object
	switch id.Kind {
	case sourcev1.GitRepositoryKind:
		git := manifesttest.GitRepository(id.Namespace, id.Name, url)
		git.Spec.Reference = ref
		declaration = git
	case sourcev1.OCIRepositoryKind:
		declaration = &sourcev1.OCIRepository{
			Name:      id.Name,
			Namespace: id.Namespace,
			Spec:      sourcev1.OCIRepositorySpec{URL: url},
		}
	case sourcev1.BucketKind:
		declaration = &sourcev1.Bucket{
			Name:      id.Name,
			Namespace: id.Namespace,
			Spec:      sourcev1.BucketSpec{BucketName: id.Name, Endpoint: url},
		}
	default:
		panic(id.Kind)
	}
	return &unstructured.Unstructured{Object: manifesttest.Document(declaration)}
}
