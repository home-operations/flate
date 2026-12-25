package loader

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_PreferExistingIndexedObject(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "first/kustomization.yaml", manifesttest.Resources("ks.yaml"))
	for _, dir := range []string{"first", "second"} {
		testutil.WriteManifests(t, root, dir+"/ks.yaml", manifesttest.Kustomization("apps", "child", "./"+dir))
	}
	l := New(store.New())
	l.SourceRoot, l.PreferExisting = root, true
	for _, dir := range []string{"first", "second"} {
		_, err := l.Load(t.Context(), filepath.Join(root, dir), manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	id := testutil.KustomizationID("apps", "child")
	record, _ := l.Index.Lookup(id)
	if record.Path != filepath.Join(root, "first", "ks.yaml") || len(l.Kustomizations()) != 1 ||
		l.Kustomizations()[0].Obj.(*manifest.Kustomization).Path != "./first" {
		t.Fatalf("first indexed object was replaced: %+v, %+v", record, l.Kustomizations())
	}
}

func TestLoader_PreferExistingPreparedSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("apps", "source", "https://fixture.invalid/raw"),
		),
	)
	st := store.New()
	source := &manifest.GitRepository{Name: "source", Namespace: "apps"}
	st.AddObject(source)
	artifact := &store.SourceArtifact{LocalPath: root, FS: os.DirFS(root), Provider: store.ProviderAlias}
	st.SetArtifact(source.Named(), artifact)
	l := New(st)
	l.SourceRoot, l.PreferExisting = root, true
	record := manifest.DiscoveryRecord{Declaration: source, Builder: "kustomization.yaml"}
	l.Index.Records[source.Named()] = record
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	assert.Equal(t, st.GetDeclaration(source.Named()), manifest.BaseManifest(source))
	assert.Equal(t, st.GetArtifact(source.Named(), store.ArtifactContent), store.Artifact(artifact))
	got, ok := l.Index.Lookup(source.Named())
	assert.Equal(t, ok, true)
	assert.Diff(t, got, record)
}

func TestLoader_RetireBootstrapDeclaration(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	source := &manifest.GitRepository{Name: "flux-system", Namespace: "flux-system"}
	id := source.Named()
	file := filepath.Join(root, "source.yaml")
	mounted := &store.SourceArtifact{
		LocalPath: root, FS: os.DirFS(root), Provider: store.ProviderAlias, Content: "before",
	}
	st := store.New()
	l := New(st)
	l.SourceRoot, l.PreferExisting, l.Options.ConfiguredInput = root, true, mounted
	l.mountSources()
	st.AddObject(source)
	st.SetArtifact(id, mounted)

	assert.Equal(t, l.acceptObject(id), true)
	assert.Equal(t, st.GetObject(id), manifest.BaseManifest(source))
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent), store.Artifact(mounted))
	l.Index.Records[id] = manifest.DiscoveryRecord{Declaration: source, Path: file}
	l.DiscardOccurrence(id)
	_, indexed := l.Index.Lookup(id)
	assert.Equal(t, indexed, false)
	assert.Equal(t, st.GetObject(id), manifest.BaseManifest(source))
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent), store.Artifact(mounted))
	l.mountSources()
	assert.Equal(t, l.documents.artifacts[root], mounted)

	replacement := *mounted
	replacement.Content = "after"
	st.SetArtifact(id, &replacement)
	l.Index.Records[id] = manifest.DiscoveryRecord{Declaration: source, Path: file}
	l.DiscardOccurrence(id)
	_, indexed = l.Index.Lookup(id)
	assert.Equal(t, indexed, false)
	assert.Equal(t, st.GetObject(id), nil)
	assert.Equal(t, st.GetArtifact(id, store.ArtifactContent), nil)
}

func TestLoader_ProjectedEvidence(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "apps", Resources: []string{"objects.yaml"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"objects.yaml",
		manifesttest.Manifests(
			manifesttest.Kustomization("", "child", "./leaf"),
			manifesttest.GitRepository("", "source", "https://fixture.invalid/source"),
		),
	)
	l := New(store.New())
	l.SourceRoot = root
	l.Store.AddObject(&manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "."})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	for _, cached := range []bool{true, false} {
		if !cached {
			l.candidates = nil
		}
		sources := 0
		for child := range l.Sources(t.Context()) {
			source := child.Obj
			sources++
			assert.Equal(t, source.Named().Namespace, "apps")
		}
		assert.Equal(t, sources, 1)
		owners := l.Kustomizations()
		assert.Equal(t, len(owners), 2)
		for _, owner := range owners {
			assert.Equal(t, owner.Obj.Named().Namespace, "apps")
		}
	}
	for _, obj := range l.documents.cache[filepath.Join(root, "objects.yaml")].objects {
		assert.Equal(t, obj.Obj.Named().Namespace, "")
	}
}

func TestWalkReferences_DeclarationAuthority(t *testing.T) {
	t.Parallel()
	authored := &manifest.Kustomization{
		Name: "workload", Namespace: "apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "authored"},
	}
	current := authored.Clone()
	current.SourceRef.Name = "current"
	id := authored.Named()

	t.Run("captured absence", func(t *testing.T) {
		t.Parallel()
		l := New(store.New())
		t.Cleanup(l.Close)
		var reads store.ReadSet
		reads.Init(l.Store, manifest.BootstrapSourceID, nil)
		t.Cleanup(reads.Close)
		declaration := reads.GetDeclaration(id)
		assert.Equal(t, declaration, nil)
		l.AdmitDeclarations([]store.Declaration{{Obj: current, Role: store.SuppliedDeclaration}})
		l.WalkReferences(id, selection.ReferenceEvidence{Declaration: declaration, ReadAuthored: true},
			func(ref manifest.Reference) bool {
				t.Errorf("read %s after capturing declaration absence", ref.NamedResource)
				return true
			})
	})

	expected := []manifest.NamedResource{(&manifest.GitRepository{Name: "current", Namespace: "apps"}).Named()}
	for _, tc := range []struct {
		name             string
		index, candidate manifest.BaseManifest
		eager, build     bool
		projected        bool
	}{
		{name: "eager catalog", eager: true, index: current},
		{name: "build-required catalog", build: true},
		{name: "projected catalog with stale authored facts", projected: true, index: current, candidate: authored},
		{name: "projected catalog with a newer declaration", eager: true, projected: true, index: authored},
		{name: "projected candidate without an indexed declaration", projected: true, candidate: current},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := New(store.New())
			t.Cleanup(l.Close)
			evidence := selection.ReferenceEvidence{ReadAuthored: true}
			configureSelection(t, l, selection.Request{Changed: !tc.eager})
			l.configureDocuments()
			occurrence := new(occurrenceFacts).compactOccurrence(authored, manifest.TemplateProjection{})
			occurrence.requiresBuild = tc.build
			if tc.eager {
				occurrence.object = authored
			}
			l.locations = map[manifest.NamedResource]authoredOccurrence{id: occurrence}
			record := manifest.DiscoveryRecord{Declaration: tc.index, Authored: id}
			if tc.projected {
				record.Builder = "kustomization.yaml"
			}
			l.Index.Records[id] = record
			if tc.candidate != nil {
				l.candidates = map[manifest.NamedResource]store.Child{id: {Obj: tc.candidate}}
			}
			if !tc.projected || tc.index != nil {
				l.Store.AddObject(current)
				evidence.Declaration = l.Store.GetDeclaration(id)
			}
			var got []manifest.NamedResource
			l.WalkReferences(id, evidence, func(ref manifest.Reference) bool {
				got = append(got, ref.NamedResource)
				return true
			})
			assert.Diff(t, got, expected)
		})
	}
}

func TestOccurrence_IndexOnlyReferences(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	t.Cleanup(l.Close)
	object := &manifest.Kustomization{
		Name: "workload", Namespace: "apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: manifest.KindGitRepository, Name: "content"},
	}
	l.AdmitDeclarations([]store.Declaration{{Obj: object, Role: store.SuppliedDeclaration}})
	occurrence, known := l.Occurrence(object.Named())
	assert.Equal(t, known, true)
	assert.Equal(t, occurrence.CatalogKnown, false)
	assert.Equal(t, occurrence.Object, nil)
	want := (&manifest.GitRepository{Name: "content", Namespace: "apps"}).Named()
	refs := slices.Collect(occurrence.References(manifest.ReferenceRelations))
	assert.FatalIf(t, len(refs) != 1, "got %d references from index-only evidence, want 1", len(refs))
	assert.Equal(t, refs[0].NamedResource, want)
}
