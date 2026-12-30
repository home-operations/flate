package loader

import (
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_InputInventory(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body, file string
	}{
		//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
		{"normalized base", manifesttest.YAML(types.Kustomization{Bases: []string{"../shared"}}), "shared/cm.yaml"},
		{"component", manifesttest.YAML(types.Kustomization{Components: []string{"../component"}}), "component/value.txt"},
		//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
		{"JSON patch", manifesttest.YAML(types.Kustomization{PatchesJson6902: []types.Patch{{Path: "../inputs/value"}}}), "inputs/value"},
		//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
		{"strategic patch", manifesttest.YAML(types.Kustomization{PatchesStrategicMerge: []types.PatchStrategicMerge{"../inputs/value"}}), "inputs/value"},
		{"replacement", manifesttest.YAML(types.Kustomization{Replacements: []types.ReplacementField{{Path: "../inputs/value"}}}), "inputs/value"},
		{"configuration", manifesttest.YAML(types.Kustomization{Configurations: []string{"../inputs/value"}}), "inputs/value"},
		{"CRD", manifesttest.YAML(types.Kustomization{Crds: []string{"../inputs/value"}}), "inputs/value"},
		{"schema", manifesttest.YAML(types.Kustomization{OpenAPI: map[string]string{"path": "../inputs/value"}}), "inputs/value"},
		{"inline configuration", manifesttest.YAML(types.Kustomization{Generators: []string{manifesttest.YAML(manifesttest.Builtin("input", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"key=../inputs/value"}}))}}), "inputs/value"},
		{"file configuration", manifesttest.YAML(types.Kustomization{Validators: []string{"../plugin.yaml"}}), "inputs/value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "apps/kustomization.yaml", tc.body)
			testutil.WriteFile(t, root, "shared/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteManifests(t, root, "shared/cm.yaml", manifesttest.ConfigMap("", "input", nil))
			testutil.WriteFile(
				t,
				root,
				"component/kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						APIVersion:      types.ComponentVersion,
						Kind:            types.ComponentKind,
						SecretGenerator: []types.SecretArgs{{Name: "input", FileSources: []string{"value.txt"}}},
					},
				),
			)
			testutil.WriteFile(t, root, "component/value.txt", "component data")
			testutil.WriteFile(t, root, "inputs/value", "terminal data")
			testutil.WriteManifests(
				t,
				root,
				"plugin.yaml",
				manifesttest.Builtin("input", &builtins.SecretGeneratorPlugin{EnvSources: []string{"../inputs/value"}}),
			)
			s := store.New()
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./apps"}
			s.AddObject(owner)
			idx := rendererFixture(t, New(s), root)
			assert.Diff(
				t,
				idx.Readers[tc.file],
				[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
			)
			assert.Diff(t, ownersForTest(idx, tc.file), []manifest.NamedResource{owner.Named()})
			assert.FatalIf(t, len(idx.Readers["inputs/unrelated"]) != 0, "%s", "unrelated sibling gained readers")
		})
	}
}

func TestFinalizeIndex_DirectoryReaderAuthority(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "forecast/kustomization.yaml", manifesttest.Resources())
	st := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "."}
	factory := &manifest.Kustomization{Name: "factory", Namespace: "apps"}
	forecast := &manifest.Kustomization{Name: "forecast", Namespace: "apps", Path: "./forecast"}
	st.AddObject(owner)
	l := New(st)
	l.Index.Records[forecast.Named()] = manifest.DiscoveryRecord{
		File: "factory.yaml", Parent: factory.Named(), Productions: []manifest.Production{{Owner: factory.Named()}},
	}
	st.SetDiscoveryIndex(l.Index)
	for _, object := range []manifest.BaseManifest{factory, forecast} {
		st.AddObject(object)
	}
	assert.Equal(t, st.GetDeclaration(owner.Named()) == owner, true)
	assert.Equal(t, st.GetObject(forecast.Named()) == forecast, true)
	assert.Equal(t, st.GetDeclaration(forecast.Named()) == nil, true)
	admitForTest(st, root)
	l.SourceRoot = root
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Diff(
		t, l.Index.Readers["."],
		[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.Equal(t, len(l.Index.Readers["forecast"]), 0)
	assert.Equal(t, st.GetDeclaration(forecast.Named()) == nil, true)
	st.DeleteObject(owner.Named())
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	assert.Equal(t, len(l.Index.Readers["."]), 0)
	assert.Equal(t, len(l.Index.Readers["forecast"]), 0)
}

func TestFinalizeIndex_InputCoordinatesAndAdmission(t *testing.T) {
	t.Parallel()
	for _, filename := range manifest.KustomizeBuilderFilenames {
		t.Run(filename, func(t *testing.T) {
			t.Parallel()
			testFinalizeIndexInputCoordinatesAndAdmissionCase(
				t,
				&filename,
			)
		},
		)
	}
}

func TestLoader_InputRolesDualResourceOutside(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.Resources()+manifesttest.YAML(
			types.Kustomization{Patches: []types.Patch{{Path: "../inputs/dual.yaml"}}},
		),
	)
	testutil.WriteFile(t, root, "inputs/kustomization.yaml", manifesttest.Resources("dual.yaml"))
	testutil.WriteManifests(t, root, "inputs/dual.yaml", manifesttest.Kustomization("authored", "dual", "./hidden"))
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	{
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	id := testutil.KustomizationID("authored", "dual")
	{
		_, ok := l.Index.Lookup(
			id,
		)
		assert.FatalIf(t, !ok || l.candidates[id].Obj == nil || st.GetObject(id) == nil ||
			len(
				l.documents.cache[filepath.Join(root, "inputs", "dual.yaml")].objects,
			) != 1, "%s", "terminal role suppressed a separately declared resource")
	}
	file := filepath.Join(root, "inputs", "dual.yaml")
	admitted := selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, file)).Admitted
	assert.Equal(t, admitted, true)
	assert.Equal(t, l.terminalInput(file), false)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.Equal(
		t,
		selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, file)).Admitted,
		admitted,
	)
	assert.Equal(t, l.terminalInput(file), false)
}

func TestFinalizeIndex_AdmissionAndConcurrentQueries(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("target"))
	testutil.WriteFile(
		t,
		root,
		"target/kustomization.yaml",
		manifesttest.Resources("../declarations", "../missing", "broken.yaml"),
	)
	testutil.WriteFile(t, root, "target/broken.yaml", "invalid: [\n")
	testutil.WriteFile(t, root, "declarations/kustomization.yaml", manifesttest.Resources("peer.yaml"))
	testutil.WriteManifests(t, root, "declarations/peer.yaml", manifesttest.Kustomization("apps", "peer", "./target"))
	st := store.New()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "./target"}
	st.AddObject(parent)
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	_, err := loadForTest(t.Context(), t, l, root)
	assert.NoError(t, err)
	peer, missing := testutil.KustomizationID("apps", "peer"), testutil.HelmReleaseID("apps", "missing")
	peerFile, missingFile := filepath.Join(
		root,
		"declarations",
		"peer.yaml",
	), filepath.Join(
		root,
		"missing",
		"release.yaml",
	)
	l.Index.Records[missing] = manifest.DiscoveryRecord{
		Authored: missing,
		File:     "missing/release.yaml",
		Path:     missingFile,
	}
	l.Index.Readers = map[string][]manifest.FileReader{
		"missing": {{Reader: parent.Named(), Source: manifest.BootstrapSourceID}},
	}
	before := map[manifest.NamedResource]bool{
		peer: selection.Root(rootAtForTest(l, l.IndexedObject(peer, l.Index.Records[peer]).Obj, peerFile)).Admitted,
		missing: selection.Root(
			rootAtForTest(l, l.IndexedObject(missing, l.Index.Records[missing]).Obj, missingFile),
		).Admitted,
	}
	assert.Equal(t, before[peer], true)
	assert.Equal(t, before[missing], false)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.Diff(t, l.Index.Claims["target/"], []manifest.NamedResource{parent.Named(), peer})
	assert.Diff(
		t,
		l.Index.Readers["missing"],
		[]manifest.FileReader{
			{Reader: parent.Named(), Source: manifest.BootstrapSourceID},
			{Reader: peer, Source: manifest.BootstrapSourceID},
		},
	)
	assert.Equal(t, len(retainedErrorsForTest(l)), 1)
	assert.Equal(t, l.scopes == nil, true)
	frozen := snapshotIndexForTest(l.Index)
	for id, record := range frozen.Records {
		record.Inputs = slices.Clone(record.Inputs)
		record.ContentRoots = maps.Clone(record.ContentRoots)
		for source, roots := range record.ContentRoots {
			record.ContentRoots[source] = slices.Clone(roots)
		}
		frozen.Records[id] = record
	}
	type queryResult struct {
		admitted          map[manifest.NamedResource]bool
		owners, ancestors []manifest.NamedResource
		readers           []manifest.FileReader
	}
	ready := make(chan struct{}, 2)
	start := make(chan struct{})
	results := make(chan queryResult, 2)
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			ready <- struct{}{}
			<-start
			ownership := l.Index.OwnersOfFile("target/deleted.yaml")
			owners, ancestors := ownership.Owners, ownership.Ancestors
			var readers []manifest.FileReader
			for reader := range l.Index.ReadersOfFile("missing/release.yaml") {
				readers = append(readers, reader)
			}
			results <- queryResult{admitted: map[manifest.NamedResource]bool{peer: selection.Root(rootAtForTest(l, l.IndexedObject(peer, l.Index.Records[peer]).Obj, peerFile)).Admitted, missing: selection.Root(rootAtForTest(l, l.IndexedObject(missing, l.Index.Records[missing]).Obj, missingFile)).Admitted}, owners: owners, ancestors: ancestors, readers: readers}
		})
	}
	for range 2 {
		<-ready
	}
	close(start)
	workers.Wait()
	close(results)
	for result := range results {
		assert.Diff(t, result.admitted, before)
		assert.Diff(t, result.owners, []manifest.NamedResource{parent.Named(), peer})
		assert.Equal(t, len(result.ancestors), 0)
		assert.Diff(t, result.readers, frozen.Readers["missing"])
	}
	{
		diff := cmp.Diff(frozen, *l.Index, cmpopts.EquateErrors(), cmp.Comparer(manifest.Equal))
		assert.FatalIf(t, diff != "", "frozen index changed (-want +got): %s", diff)
	}
}

func TestOccurrences_InputSourceViews(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"mounted", "alias", "pinned"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			local := filepath.Join(root, ".artifacts", mode)
			input := fstest.MapFS{
				"entry/nested/kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{
								NamePrefix: "pre-",
								NameSuffix: "-post",
								Resources:  []string{"../../shared"},
							},
						),
					),
				},
				"shared/kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{
								Resources: []string{"resource.yaml"},
								Patches:   []types.Patch{{Path: "../inputs/patch"}},
							},
						),
					),
				},
				"shared/resource.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "mounted", nil)),
			}
			testutil.WriteFile(
				t,
				local,
				"shared/kustomization.yaml",
				manifesttest.YAML(types.Kustomization{Patches: []types.Patch{{Path: "../inputs/host-only"}}}),
			)
			s := store.New()
			source := &manifest.GitRepository{Name: "cluster", Namespace: "flux-system"}
			s.AddObject(source)
			owner := &manifest.Kustomization{
				Name:      "owner",
				Namespace: "apps",
				Path:      "./entry",
				SourceRef: kustomizev1.CrossNamespaceSourceReference{
					Kind:      manifest.KindGitRepository,
					Name:      source.Name,
					Namespace: source.Namespace,
				},
			}
			s.AddObject(owner)
			art := &store.SourceArtifact{LocalRoot: local, LocalPath: local, FS: input}
			if mode == "alias" {
				art.Provider, art.LocalRoot = store.ProviderAlias, filepath.Join(root, "subtree")
			}
			if mode == "pinned" {
				art.Key, art.Content = "pinned", "pinned"
			}
			s.SetArtifact(source.Named(), art)
			l := New(s)
			l.SourceRoot = root
			admitForTest(s, root)
			_, err := l.Load(t.Context(), filepath.Join(local, "entry"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			occurrences, err := l.Occurrences(t.Context(), filepath.Join(local, "entry"), "projected")
			assert.NoError(t, err)
			assert.FatalIf(t, len(occurrences) != 1 || occurrences[0].Identity.Name != "pre-mounted-post" ||
				occurrences[0].Identity.Namespace != "projected", "source-view occurrence projection: %+v", occurrences)
			wantSource, wantFile := local, "shared/resource.yaml"
			if mode == "alias" {
				wantSource, wantFile = root, "subtree/shared/resource.yaml"
			}
			assert.Equal(
				t,
				occurrences[0].Declaration,
				selection.OccurrenceID{Source: wantSource, File: wantFile, Document: 0},
			)
			assert.Equal(t, occurrences[0].Object.Named().Namespace, "")
			assert.Equal(t, occurrences[0].Object.Named().Name, "mounted")
			repeated, err := l.Occurrences(t.Context(), filepath.Join(local, "entry"), "projected")
			assert.NoError(t, err)
			assert.Equal(t, snapshotDiff(occurrences, repeated), "")
			assert.Equal(t, len(l.scopes.projections[0])+len(l.scopes.projections[1]), 1)
			repeated[0].Declaration.File = "caller-owned"
			assert.Equal(t, occurrences[0].Declaration.File, wantFile)
		})
	}
}

func testFinalizeIndexInputCoordinatesAndAdmissionCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	parent := t.TempDir()
	root := filepath.Join(parent, "source")
	testutil.WriteManifests(t, parent, "outside.yaml", manifesttest.Kustomization("authored", "outside", "./hidden"))
	testutil.WriteManifests(
		t,
		root,
		"inputs/absolute.yaml",
		manifesttest.Kustomization("authored", "absolute", "./hidden"),
	)
	testutil.WriteManifests(
		t,
		root,
		"inputs/escaped.yaml",
		manifesttest.Kustomization("authored", "escaped", "./hidden"),
	)
	body := manifesttest.YAML(
		types.Kustomization{
			Resources: []string{
				filepath.ToSlash(filepath.Join(root, "inputs", "absolute.yaml")),
				"../inputs/escaped.yaml",
				"../../outside.yaml",
			},
			Patches: []types.Patch{{Path: "../inputs/missing"}, {Path: "patch.yaml"}},
		},
	)
	testutil.WriteFile(t, root, "apps/"+(*testCaseInput), body)
	s := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./apps"}
	s.AddObject(owner)
	sibling := &manifest.Kustomization{Name: "sibling", Namespace: "apps", Path: "./hidden"}
	s.AddObject(sibling)
	testutil.WriteManifests(t, root, "apps/patch.yaml", manifesttest.Kustomization("apps", "sibling", "./hidden"))
	l := New(s)
	l.Index.Records[sibling.Named()] = manifest.DiscoveryRecord{
		File: "apps/patch.yaml",
		Path: filepath.Join(root, "apps", "patch.yaml"),
	}
	l.SourceRoot = root
	admitForTest(s, root)
	assert.NoError(t, l.Admit(t.Context(), root))
	admitted := selection.Root(
		rootAtForTest(
			l,
			l.IndexedObject(sibling.Named(), l.Index.Records[sibling.Named()]).Obj,
			filepath.Join(root, "apps", "patch.yaml"),
		),
	).Admitted
	assert.Equal(t, admitted, false)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	idx := l.Index
	assert.Equal(
		t,
		selection.Root(
			rootAtForTest(
				l,
				l.IndexedObject(sibling.Named(), l.Index.Records[sibling.Named()]).Obj,
				filepath.Join(root, "apps", "patch.yaml"),
			),
		).Admitted,
		admitted,
	)
	assert.FatalIf(
		t,
		selection.Root(
			rootAtForTest(
				l,
				l.IndexedObject(sibling.Named(), l.Index.Records[sibling.Named()]).Obj,
				filepath.Join(root, "apps", "patch.yaml"),
			),
		).Admitted,
		"%s",
		"file-role input counted as a listed structural resource",
	)
	for _, file := range []string{"apps/" + (*testCaseInput), "inputs/absolute.yaml", "inputs/escaped.yaml", "inputs/missing", "apps/patch.yaml"} {
		assert.Diff(
			t,
			idx.Readers[file],
			[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
		)
	}
	for _, name := range []string{"absolute", "escaped", "outside"} {
		assert.FatalIf(t, s.GetObject(testutil.KustomizationID("authored", name)) != nil ||
			len(
				idx.Records[testutil.KustomizationID("authored", name)].Productions,
			) != 0, "dependency coordinate broadened object admission: %s", name)
	}
	assert.FatalIf(t, len(idx.Readers["../outside.yaml"]) != 0, "%s", "out-of-source resource gained a reader")
}
