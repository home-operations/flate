package loader

import (
	"cmp"
	"context"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/kustomize/api/types"

	gocmp "github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func loadForTest(ctx context.Context, t *testing.T, l *Loader, dir string) (int, error) {
	t.Helper()
	n, err := l.Load(ctx, dir, manifest.NamedResource{}, nil)
	if err == nil {
		err = l.Admit(ctx, cmp.Or(l.SourceRoot, new(l.documents).mountedRoot(dir)))
	}
	return n, err
}

func candidateForTest(t *testing.T, l *Loader, id manifest.NamedResource) manifest.BaseManifest {
	t.Helper()
	r, _ := l.Index.Lookup(id)
	obj := l.candidates[id].Obj
	if obj == nil {
		obj = l.authoredObject(r.Path, r.Authored).Obj
		if obj != nil && obj.Named().Namespace != id.Namespace {
			obj = obj.WithNamespace(id.Namespace)
		}
	}
	return obj
}

func loaderFixture(s *store.Store, files map[manifest.NamedResource]string) *Loader {
	l := New(s)
	for id, file := range files {
		l.Index.Records[id] = manifest.DiscoveryRecord{File: file}
	}
	return l
}

func stampForTest(s *store.Store, files map[manifest.NamedResource]string, root string) {
	l := loaderFixture(s, files)
	l.documents = readerForTest(root)
	cache := map[string]nsResolution{}
	for id, file := range files {
		for dir := filepath.Dir(filepath.Join(root, file)); ; dir = filepath.Dir(dir) {
			l.documents.read(dir)
			if dir == root || dir == filepath.Dir(dir) {
				break
			}
		}
		if ks, ok := s.Get[*manifest.Kustomization](id); ok {
			predicted := l.predictNamespaces(ks, root, new(manifest.DiscoveryRecord{File: file}), cache).object
			s.AddObject(predicted)
		}
	}
}

func readerForTest(root string) documentReader {
	return documentReader{cache: map[string]document{}, views: map[string]fs.FS{root: os.DirFS(root)}}
}

func admitForTest(s *store.Store, root string) {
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

func rendererFixture(t *testing.T, l *Loader, root string) *manifest.DiscoveryIndex {
	t.Helper()
	admitForTest(l.Store, root)
	l.documents.mountSources(l.Store, nil, nil)
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	return l.Index
}

func renderers(index *manifest.DiscoveryIndex, id manifest.NamedResource) []manifest.NamedResource {
	r, _ := index.Lookup(id)
	return testutil.Owners(r.Productions)
}

func filesForTest(index *manifest.DiscoveryIndex) map[manifest.NamedResource]string {
	files := map[manifest.NamedResource]string{}
	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for id, r := range index.Files() {
		files[id] = r.File
	}
	return files
}

func ownersForTest(index *manifest.DiscoveryIndex, file string) []manifest.NamedResource {
	owners := index.OwnersOfFile(file).Owners
	return owners
}

func declarationOwnersForTest(index *manifest.DiscoveryIndex, id manifest.NamedResource) []manifest.NamedResource {
	r, _ := index.Lookup(id)
	return slices.Clone(testutil.Owners(r.Productions))
}

func emissionParentForTest(index *manifest.DiscoveryIndex, file string) (manifest.NamedResource, bool) {
	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for _, r := range index.Files() {
		if r.File == file && r.Parent != (manifest.NamedResource{}) {
			return r.Parent, true
		}
	}
	return manifest.NamedResource{}, false
}

func snapshotIndexForTest(index *manifest.DiscoveryIndex) manifest.DiscoveryIndex {
	snapshot := *index
	snapshot.Records = maps.Clone(index.Records)
	for id := range snapshot.Records {
		r := snapshot.Records[id]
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

func assertIndexForTest(t *testing.T, got, want *manifest.DiscoveryIndex) {
	t.Helper()
	{
		diff := gocmp.Diff(want, got, gocmp.Comparer(manifest.Equal))
		assert.ErrorIf(t, diff != "", "discovery index differs (-want +got):\n%s", diff)
	}
}

func TestFinalizeIndex_Productions(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, namespace, kind string
	}{
		{"raw namespace bridge", "", manifest.KindConfigMap},
		{"file-backed explicit identity", "apps", manifest.KindConfigMap},
		{"projected renderer only", "other", manifest.KindConfigMap},
		{"secret raw namespace bridge", "", manifest.KindSecret},
		{"secret explicit identity", "apps", manifest.KindSecret},
		{"secret projected renderer only", "other", manifest.KindSecret},
		{"non-data identity", "apps", manifest.KindHelmRelease},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"raw/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "raw", Resources: []string{"input.yaml"}}),
			)
			testutil.WriteFile(
				t,
				root,
				"overlay/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"../raw"}}),
			)
			config := manifesttest.ConfigMap(tc.namespace, "input", map[string]string{"value": "fixture"})
			// The non-data control deliberately keeps its kind in the core API group.
			config.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(tc.kind))
			var input runtime.Object = config
			if tc.kind == manifest.KindSecret {
				input = &corev1.Secret{
					Name:      "input",
					Namespace: tc.namespace,
					Data:      map[string][]byte{"value": []byte("fixture")},
				}
			}
			testutil.WriteManifests(t, root, "raw/input.yaml", input)
			id := manifest.NamedResource{Kind: tc.kind, Name: "input", Namespace: tc.namespace}
			overlay := &manifest.Kustomization{Name: "overlay", Namespace: "flux-system", Path: "./overlay"}
			newLoader := func() *Loader {
				st := store.New()
				st.AddObject(&manifest.Kustomization{Name: "raw", Namespace: "flux-system", Path: "./raw"})
				st.AddObject(overlay.Clone())
				return loaderFixture(st, map[manifest.NamedResource]string{id: "raw/input.yaml"})
			}
			l := newLoader()
			rendererFixture(t, l, root)
			assert.FatalIf(t, l.Store.GetObject(id) != nil, "%s", "indexed data must remain absent from the store")
			projected := id
			projected.Namespace = "apps"
			r, _ := l.Index.Lookup(projected)
			want := []manifest.NamedResource{overlay.Named()}
			{
				got := testutil.Owners(r.Productions)
				assert.FatalIf(t, !slices.Equal(got, want), "projected materializers: %v", got)
			}
			assert.Diff(t, r.Productions, []manifest.Production{
				{
					Owner:    overlay.Named(),
					Authored: id,
					Path: filepath.Join(
						root,
						"raw",
						"input.yaml",
					),
					File:   "raw/input.yaml",
					Source: manifest.BootstrapSourceID,
				},
			})
			snapshot := snapshotIndexForTest(l.Index)
			{
				err := l.FinalizeIndex(t.Context(), root, true)
				assert.NoError(t, err)
			}
			assertIndexForTest(t, l.Index, &snapshot)
			fresh := newLoader()
			rendererFixture(t, fresh, root)
			assertIndexForTest(t, fresh.Index, &snapshot)
		})
	}
}

func TestFinalizeIndex_RecordCompletion(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "input", Namespace: "apps"}
	first := testutil.KustomizationID("flux-system", "a")
	last := testutil.KustomizationID("flux-system", "z")
	source := manifest.NamedResource{Kind: manifest.KindGitRepository, Namespace: "flux-system", Name: "source"}
	a := manifest.Production{
		Owner:       first,
		Declaration: id,
		Authored:    id,
		Path:        "declared.yaml",
		File:        "declared.yaml",
		Source:      source,
	}
	z := manifest.Production{
		Owner:       last,
		Declaration: id,
		Authored:    id,
		Path:        "declared.yaml",
		File:        "declared.yaml",
		Source:      source,
	}
	root := a
	root.Owner, root.Declaration = manifest.NamedResource{}, manifest.NamedResource{}
	otherSource := root
	otherSource.Source.Name = "other"
	otherFile := root
	otherFile.Path = "other.yaml"
	otherCoordinate := root
	otherCoordinate.File = "other.yaml"
	otherAuthored := root
	otherAuthored.Authored.Namespace = "other"
	generatorRoot := root
	generatorRoot.Path = ""
	generatorOwner := a
	generatorOwner.Path = ""
	for _, tc := range []struct {
		name         string
		record, want manifest.DiscoveryRecord
	}{
		{
			name:   "supplied pathless",
			record: manifest.DiscoveryRecord{Origin: manifest.SuppliedDeclaration},
			want:   manifest.DiscoveryRecord{Origin: manifest.SuppliedDeclaration},
		},
		{
			name: "authored fallback", record: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml", File: "raw.yaml"},
			want: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml", File: "raw.yaml", Productions: []manifest.Production{{Authored: id, Path: "raw.yaml", File: "raw.yaml", Source: manifest.BootstrapSourceID}}},
		},
		{
			name: "empty path is file backed", record: manifest.DiscoveryRecord{Authored: id, File: "generator.yaml"},
			want: manifest.DiscoveryRecord{Authored: id, File: "generator.yaml", Productions: []manifest.Production{{Authored: id, File: "generator.yaml", Source: manifest.BootstrapSourceID}}},
		},
		{
			name: "no authored identity", record: manifest.DiscoveryRecord{Path: "raw.yaml", File: "raw.yaml"},
			want: manifest.DiscoveryRecord{Path: "raw.yaml", File: "raw.yaml"},
		},
		{
			name: "non file authored record", record: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml"},
			want: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml"},
		},
		{
			name: "existing file evidence is sorted", record: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml", File: "raw.yaml", Refs: []manifest.NamedResource{source}, Parent: first, Pinned: true, Productions: []manifest.Production{z, a}},
			want: manifest.DiscoveryRecord{Authored: id, Path: "raw.yaml", File: "raw.yaml", Refs: []manifest.NamedResource{source}, Parent: first, Pinned: true, Productions: []manifest.Production{a, z}},
		},
		{
			name: "existing non file evidence is sorted", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{z, a}},
			want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{a, z}},
		},
		{name: "file origin gains owner", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{root, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{a}}},
		{name: "file origin follows owners", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{z, root, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{a, z}}},
		{name: "independent source survives", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherSource, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherSource, a}}},
		{name: "independent path survives", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherFile, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherFile, a}}},
		{name: "independent file coordinate survives", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherCoordinate, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherCoordinate, a}}},
		{name: "independent authored identity survives", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherAuthored, a}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{otherAuthored, a}}},
		{name: "generator origin remains", record: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{generatorRoot, generatorOwner}}, want: manifest.DiscoveryRecord{Authored: id, Productions: []manifest.Production{generatorRoot, generatorOwner}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			newLoader := func() *Loader {
				l := New(store.New())
				r := tc.record
				r.Productions = slices.Clone(r.Productions)
				r.Refs = slices.Clone(r.Refs)
				l.Index.Records[id] = r
				return l
			}
			l := newLoader()
			{
				err := l.FinalizeIndex(t.Context(), "", true)
				assert.NoError(t, err)
			}
			{
				diff := gocmp.Diff(tc.want, l.Index.Records[id], gocmp.Comparer(manifest.Equal))
				assert.ErrorIf(t, diff != "", "discovery record differs (-want +got):\n%s", diff)
			}
			snapshot := snapshotIndexForTest(l.Index)
			{
				err := l.FinalizeIndex(t.Context(), "", true)
				assert.NoError(t, err)
			}
			assertIndexForTest(t, l.Index, &snapshot)
			fresh := newLoader()
			{
				err := fresh.FinalizeIndex(t.Context(), "", true)
				assert.NoError(t, err)
			}
			assertIndexForTest(t, fresh.Index, &snapshot)
		})
	}
}

func TestFinalizeIndex_UnobservedBootstrap(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	l := New(store.New())
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	assert.FatalIf(
		t,
		l.Index.CompleteSources[manifest.BootstrapSourceID],
		"%s",
		"unobserved bootstrap census is complete",
	)
	assert.Equal(t, l.SourceRoot, root)
	facts := l.SourceFacts(manifest.BootstrapSourceID, nil)
	assert.Equal(t, facts.Origin, root)
	coordinate, known := facts.Input.IndexPath(facts.Context.Root, ".")
	assert.Equal(t, coordinate, ".")
	assert.Equal(t, known, true)
}

func TestFinalizeIndex_PathlessCompactReconstruction(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	configureSelection(t, l, selection.Request{Changed: true})
	objects := []manifest.BaseManifest{
		&manifest.RawObject{
			Kind:       "Widget",
			APIVersion: "example.io/v1",
			Name:       "supplied",
			Namespace:  "apps",
		},
		&manifest.GitRepository{
			Name:      "supplied",
			Namespace: "apps",
			URL:       "https://fixture.invalid/repo",
		},
	}
	for _, obj := range objects {
		l.AdmitDeclarations([]store.Declaration{{Obj: obj, Role: store.SuppliedDeclaration}})
	}
	for range 2 {
		l.construction++
		assert.NoError(t, l.FinalizeIndex(t.Context(), "", false))
		for _, obj := range objects {
			r, ok := l.Index.Lookup(obj.Named())
			if !ok || r.Declaration != obj {
				t.Fatalf("pathless declaration: %+v", r)
			}
			if r.Path != "" || r.File != "" || len(r.Productions) != 0 || r.Parent != (manifest.NamedResource{}) {
				t.Fatalf("pathless record: %+v", r)
			}
			assert.Equal(t, selection.Root(rootAtForTest(l, obj, "")).Admitted, false)
		}
	}
}
