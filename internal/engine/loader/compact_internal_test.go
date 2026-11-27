package loader

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/kyaml/filesys"

	internalkustomize "github.com/home-operations/flate/internal/engine/kustomize/krusty"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestLoader_CompactOwnedDataAuthority(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	input := fstest.MapFS{
		"owner.yaml": {
			Data: []byte(
				testutil.KustomizationYAML(
					"owner",
					"apps",
					"  path: ./payload\n  sourceRef: {kind: GitRepository, name: cluster}\n",
				),
			),
		},
		"payload/kustomization.yaml": {Data: []byte("resources: [cm.yaml]\n")},
		"payload/cm.yaml":            {Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: data}\n")},
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	source := &manifest.GitRepository{Name: "cluster", Namespace: "apps"}
	st.AddObject(source)
	st.SetArtifact(
		source.Named(),
		&store.SourceArtifact{
			LocalPath: filepath.Join(root, "mounted"),
			LocalRoot: root,
			Provider:  store.ProviderAlias,
			FS:        input,
		},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	l.PreferExisting = true
	_, err = l.Load(t.Context(), filepath.Join(root, "mounted", "payload"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "data"}
	record, found := l.Index.Lookup(id)
	assert.Equal(t, found, true)
	assert.Equal(t, selection.Root(rootAtForTest(l, l.CatalogObject(id), record.Path)).Admitted, false)
	assert.Diff(
		t,
		testutil.Owners(record.Productions),
		[]manifest.NamedResource{testutil.KustomizationID("apps", "owner")},
	)
}

func TestLoader_ConstructionReplacesDerivedRecords(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	first := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "first", Namespace: "apps"}
	for _, name := range []string{"first", "second"} {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				"kustomization.yaml": {
					Data: []byte(
						"namespace: apps\nconfigMapGenerator: [{name: " + name + ", literals: ['KEY=value']}]\n",
					),
				},
			}},
		)
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
		_, found := l.Index.Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: name})
		assert.Equal(t, found, true)
	}
	_, stale := l.Index.Lookup(first)
	assert.Equal(t, stale, false)
	snapshot := snapshotIndexForTest(l.Index)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	assert.Diff(t, *l.Index, snapshot)
}

func TestLoader_CompactSourceHydrationSurvivesAdmission(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	files := fstest.MapFS{
		"source.yaml": {
			Data: []byte(
				"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: https://example.test/first.git, secretRef: {name: first-auth}}\n",
			),
		},
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	var first manifest.BaseManifest
	for child, err := range l.Sources(t.Context()) {
		assert.NoError(t, err)
		first = child.Obj
	}
	assert.FatalIf(t, first == nil, "%s", "source declaration was not hydrated")
	assert.NoError(t, l.Admit(t.Context(), root))
	for child, err := range l.Sources(t.Context()) {
		assert.NoError(t, err)
		assert.Equal(t, child.Obj, first)
	}
	assert.Equal(t, st.GetObject(first.Named()), nil)
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"source.yaml": {
				Data: []byte(
					"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: https://example.test/second.git, secretRef: {name: second-auth}}\n",
				),
			},
		}},
	)
	_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	for child, err := range l.Sources(t.Context()) {
		assert.NoError(t, err)
		assert.Equal(t, child.Obj == first, false)
		assert.Equal(t, child.Obj.(*manifest.GitRepository).URL, "https://example.test/second.git")
		assert.Equal(
			t,
			slices.ContainsFunc(
				l.locations[child.Obj.Named()].facts.refs,
				func(ref manifest.Reference) bool { return ref.Name == "second-auth" },
			),
			true,
		)
	}
}

func TestLoader_CompactOccurrenceCoordinates(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	file := filepath.Join(root, "bundle.yaml")
	input := fstest.MapFS{"bundle.yaml": {Data: []byte(`{}
---
apiVersion: v1
kind: List
items:
- apiVersion: v1
  kind: ConfigMap
  metadata: {name: same, namespace: apps}
  data: {VALUE: first}
- apiVersion: v1
  kind: ConfigMap
  metadata: {name: same, namespace: apps}
  data: {VALUE: second}
- apiVersion: helm.toolkit.fluxcd.io/v2
  kind: HelmRelease
  metadata: {name: unrelated, namespace: apps}
  spec:
    interval: 1m
    chart: {spec: {chart: example, sourceRef: {kind: HelmRepository, name: charts}}}
    values: {unrelated: value}
`)}}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	facts := l.documents.cache[file].objects
	assert.Equal(t, len(facts), 3)
	for i, fact := range facts {
		assert.FatalIf(
			t,
			fact.Obj != nil || fact.Doc != nil || fact.fact == nil,
			"census retained a payload: %+v",
			fact,
		)
		assert.Equal(t, fact.fact.Declaration.Document, 1)
		assert.Equal(t, fact.fact.Declaration.item, i)
	}
	assert.Equal(t, len(st.Objects()), 0)
	reader := l.documents
	reader.cache = nil
	reader.coordinate = &occurrenceID{Document: 1, item: 1}
	children, err := reader.parseFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.Equal(t, len(children), 1)
	assert.Equal(t, children[0].Obj.(*manifest.ConfigMap).Data["VALUE"], "second")
	id := children[0].Obj.Named()
	assert.Equal(t, l.IsFileIndexed(id), true)
	delete(l.Index.Records, id)
	assert.Equal(t, l.IsFileIndexed(id), false)
}

func TestLoader_CompactUncertaintyBeforeDiscard(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	file := filepath.Join(root, "producer.yaml")
	input := fstest.MapFS{"producer.yaml": {Data: []byte(`apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata: {name: "${CLUSTER_NAME:=biohazard}-vars", namespace: apps}
spec:
  target: {name: rendered-secret}
`)}}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	facts := l.documents.cache[file].objects
	assert.Equal(t, len(facts), 1)
	fact := facts[0].fact
	assert.FatalIf(
		t,
		fact == nil || !fact.facts.uncertain || fact.Identity.Name != "" || fact.Identity.Namespace != "apps",
		"uncertainty lost before retention: %+v",
		fact,
	)
	assert.Equal(t, len(fact.facts.targets), 1)
	assert.Equal(t, fact.facts.targets[0].Name, "rendered-secret")
	assert.Equal(t, len(l.Index.Records), 0)
	assert.Equal(t, len(st.Objects()), 0)
}

func TestLoader_CompactContextualNamespace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, field, namespace string }{
		{"replacement", "spec.targetNamespace", "apps"},
		{"unrelated_field", "spec.path", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := fstest.MapFS{
				"entry/kustomization.yaml": {
					Data: []byte(
						"namespace: apps\nresources: [owner.yaml, namespace.yaml]\nreplacements: [{path: ../replacement.yaml}]\n",
					),
				},
				"entry/owner.yaml": {
					Data: []byte(
						testutil.KustomizationYAML(
							"owner",
							"",
							"  path: ./payload\n  sourceRef: {kind: GitRepository, name: cluster, namespace: apps}\n",
						),
					),
				},
				"entry/namespace.yaml": {
					Data: []byte("apiVersion: v1\nkind: Namespace\nmetadata: {name: apps}\n"),
				},
				"replacement.yaml": {
					Data: []byte(strings.ReplaceAll(nsReplacementRule, "spec.targetNamespace", tc.field)),
				},
				"payload/kustomization.yaml": {Data: []byte("resources: [source.yaml]\n")},
				"payload/source.yaml": {
					Data: []byte(
						"apiVersion: source.toolkit.fluxcd.io/v1\nkind: OCIRepository\nmetadata: {name: chart}\nspec: {url: oci://example.test/chart, ref: {tag: v1}}\n",
					),
				},
			}
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			)
			source := &manifest.GitRepository{Name: "cluster", Namespace: "apps"}
			st.AddObject(source)
			st.SetArtifact(
				source.Named(),
				&store.SourceArtifact{
					LocalPath: filepath.Join(root, "mounted"),
					LocalRoot: root,
					Provider:  store.ProviderAlias,
					FS:        input,
				},
			)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})
			_, err := l.Load(t.Context(), filepath.Join(root, "entry"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.Admit(t.Context(), root))
			assert.Equal(t, len(l.Kustomizations()), 0)
			id := testutil.KustomizationID("apps", "owner")
			predicted, ok := l.CatalogObject(id).(*manifest.Kustomization)
			assert.FatalIf(t, !ok, "missing namespace prediction")
			assert.Equal(t, predicted.TargetNamespace, tc.namespace)
			paths := l.PathObjects()
			pathIndex := slices.IndexFunc(paths, func(o selection.OccurrenceFacts) bool { return o.Identity == id })
			assert.FatalIf(t, pathIndex < 0, "missing path prediction")
			assert.Equal(t, paths[pathIndex].RequiresBuild, true)
			fs := filesys.MakeFsInMemory()
			for name, file := range input {
				target := filepath.Join(root, name)
				assert.NoError(t, fs.MkdirAll(filepath.Dir(target)))
				assert.NoError(t, fs.WriteFile(target, file.Data))
			}
			internalkustomize.BuildMutex.Lock()
			result, buildErr := internalkustomize.Build(fs, filepath.Join(root, "entry"), false)
			internalkustomize.BuildMutex.Unlock()
			assert.NoError(t, buildErr)
			data, err := result.AsYaml()
			assert.NoError(t, err)
			children := builtObjectsForTest(t, string(data))
			native := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{})
			_, _, registrationErr := l.RegisterBuilt(t.Context(), supportedBuiltInputForTest(l, &BuiltInput{
				Root: filepath.Join(root, "entry"), Owner: native.Named(), Source: manifest.BootstrapSourceID,
			}), children)
			assert.NoError(t, registrationErr)
			defer l.Retire()
			owners := l.Kustomizations()
			assert.Equal(t, len(owners), 1)
			owner := owners[0].Obj.(*manifest.Kustomization)
			assert.Equal(t, owner.TargetNamespace, tc.namespace)
			wantPath := "./payload"
			if tc.field == "spec.path" {
				wantPath = "apps"
			}
			assert.Equal(t, owner.Path, wantPath)
			paths = l.PathObjects()
			pathIndex = slices.IndexFunc(paths, func(o selection.OccurrenceFacts) bool { return o.Identity == id })
			assert.FatalIf(t, pathIndex < 0, "missing prepared path")
			assert.Equal(t, paths[pathIndex].RequiresBuild, false)
			_, preparedPath, applies := paths[pathIndex].SourcePath()
			assert.Equal(t, applies, true)
			assert.Equal(t, preparedPath, wantPath)

			l.PreferExisting = true
			_, err = l.Load(t.Context(), filepath.Join(root, "mounted", "payload"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
			id = manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: tc.namespace,
				Name:      "chart",
			}
			_, found := l.Index.Lookup(id)
			assert.Equal(t, found, true)
		})
	}
}

func TestLoader_FreezeIncludesLateProducer(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"kustomization.yaml": {Data: []byte("resources: [cm.yaml]\n")},
			"cm.yaml": {
				Data: []byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: data, namespace: apps}\n"),
			},
		}},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.Path = "."
	owner.SourceRef.Kind, owner.SourceRef.Name, owner.SourceRef.Namespace = manifest.BootstrapSourceID.Kind, manifest.BootstrapSourceID.Name, manifest.BootstrapSourceID.Namespace
	st.AddObject(owner)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	owners := l.Index.OwnersOfFile("cm.yaml").Owners
	assert.Diff(t, owners, []manifest.NamedResource{owner.Named()})
}

func TestLoader_CompactPinnedDeclaration(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "owner.yaml", testutil.KustomizationYAML("owner", "apps",
		"  path: ./apps\n  sourceRef: {kind: GitRepository, name: pin, namespace: apps}\n"))
	st := store.New()
	admitForTest(st, root)
	source := &manifest.GitRepository{Name: "pin", Namespace: "apps"}
	st.AddObject(source)
	st.SetArtifact(source.Named(), &store.SourceArtifact{
		Provider:  store.ProviderCommit,
		LocalPath: filepath.Join(root, "pin"), LocalRoot: root, Content: "pin", FS: fstest.MapFS{},
	})
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	id := testutil.KustomizationID("apps", "owner")
	assert.Equal(t, st.GetObject(id), nil)
	l.refreshIndexParents(root)
	assert.Equal(t, l.Index.Records[id].Pinned, true)
}

func TestLoader_CompactSourceAuthority(t *testing.T) {
	t.Parallel()
	id := (&manifest.GitRepository{Name: "cluster", Namespace: "apps"}).Named()
	for _, tc := range []struct {
		name                                   string
		root                                   manifest.NamedResource
		hiddenOwner, selfSource, wantAuthority bool
		outside, transformed                   bool
	}{
		{name: "covered"},
		{name: "hidden owner", hiddenOwner: true, wantAuthority: true},
		{name: "self source", selfSource: true, wantAuthority: true},
		{name: "named root", root: id, wantAuthority: true},
		{name: "kind-only root", root: manifest.NamedResource{Group: id.Group, Kind: id.Kind}},
		{name: "covered outside inventory", outside: true, wantAuthority: true},
		{name: "transformed outside inventory", outside: true, transformed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
				Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
					"source.yaml": {
						Data: []byte(
							"apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: https://example.test/cluster.git}\n",
						),
					},
				},
			})
			l := New(st)
			l.SourceRoot = root
			if tc.outside {
				l.EntryReachPath = root
				l.setEntry(filepath.Join(root, "inventory"), "kustomization.yaml")
			}
			request := selection.Request{Changed: true}
			if tc.root != (manifest.NamedResource{}) {
				request.Roots = []manifest.NamedResource{tc.root}
			}
			configureSelection(t, l, request)
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			if tc.outside {
				entryContext := l.selectionContext()
				assert.Equal(t, entryContext.EntryPath, root)
				assert.Equal(t, entryContext.PlainEntry, true)
				assert.Equal(t, entryContext.NativeEntry, false)
			}
			record, found := l.Index.Lookup(id)
			assert.FatalIf(t, !found, "source file missing from index")
			owner := testutil.KustomizationID("apps", "sync")
			if tc.hiddenOwner {
				owner = manifest.NewEntryKustomization(manifest.BootstrapSourceID, ".", manifest.NamedResource{}).
					Named()
			}
			source := manifest.BootstrapSourceID
			if tc.selfSource {
				source = id
			}
			coverage := manifest.Production{
				Owner:    owner,
				Authored: id,
				Source:   source,
				Path:     record.Path,
				File:     record.File,
			}
			if tc.transformed {
				coverage.Declaration = owner
			}
			record.Productions = []manifest.Production{coverage}
			l.Index.Records[id] = record
			rf := readerFinalizer{loader: l}
			rf.admitRecord(id, &record)
			rf.compactOrigins(id, &record)
			l.Index.Records[id] = record
			assert.Equal(t, slices.Contains(record.Productions, coverage), true)
			assert.Equal(t, store.RawDeclarationAuthority(l.Index, id, false), tc.wantAuthority)
		})
	}
}

func TestLoader_CompactOutsideInventoryCoverage(t *testing.T) {
	t.Parallel()
	const input = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\nmetadata: {name: cluster, namespace: apps}\nspec: {url: https://example.test/cluster.git}\n"
	const firstFile = "first/source.yaml"
	id := (&manifest.GitRepository{Name: "cluster", Namespace: "apps"}).Named()
	for _, tc := range []struct {
		name, recordFile, authoredNamespace string
		sameFile                            bool
	}{
		{name: "different files", recordFile: "second/source.yaml", authoredNamespace: "apps"},
		{name: "same file", recordFile: firstFile, authoredNamespace: "other", sameFile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, "inventory/first.yaml",
				testutil.KustomizationYAML("first", "apps", "  path: ./first\n"))
			if tc.sameFile {
				testutil.WriteFile(t, root, "first/kustomization.yaml", "namespace: apps\nresources: [source.yaml]\n")
				testutil.WriteFile(t, root, firstFile,
					input+"---\n"+strings.Replace(input, "namespace: apps", "namespace: other", 1))
			} else {
				testutil.WriteFile(t, root, "inventory/second.yaml",
					testutil.KustomizationYAML("second", "apps", "  path: ./second\n"))
				testutil.WriteFile(t, root, firstFile, input)
				testutil.WriteFile(t, root, tc.recordFile, input)
			}

			st := store.New()
			admitForTest(st, root)
			l := New(st)
			l.SourceRoot, l.EntryReachPath = root, root
			configureSelection(t, l, selection.Request{Changed: true})
			_, err := l.Load(t.Context(), filepath.Join(root, "inventory"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			_, err = l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))

			record, ok := l.Index.Lookup(id)
			assert.FatalIf(t, !ok, "source missing from the index")
			assert.Equal(t, record.Path, filepath.Join(root, tc.recordFile))
			authored := id
			authored.Namespace = tc.authoredNamespace
			assert.Equal(t, record.Authored, authored)
			evidence := l.RootEvidence(id, nil)
			assert.Equal(t, evidence.Scope.OutsideInventorySource(id), true)

			mismatch := manifest.Production{
				Owner: testutil.KustomizationID("apps", "first"), Authored: id,
				Source: manifest.BootstrapSourceID, File: firstFile,
			}
			if tc.sameFile {
				mismatch.Path = record.Path
			}
			assert.FatalIf(t, !slices.Contains(record.Productions, mismatch), "missing owned production: %+v", mismatch)
			mismatch.Owner = manifest.NamedResource{}
			assert.FatalIf(
				t,
				slices.Contains(record.Productions, mismatch),
				"unexpected ownerless production: %+v",
				mismatch,
			)
			assert.Equal(t, store.RawDeclarationAuthority(l.Index, id, false), true)

			l.EntryReachPath = ""
			view := l.physicalView()
			unsplit := view.rootScope(nil, &rootScopeInput{identity: id, record: record})
			assert.Equal(t, unsplit.scope.OutsideInventory, false)
		})
	}
}
