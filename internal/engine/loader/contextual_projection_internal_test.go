package loader

import (
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestProjectOccurrence_StructuralIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, namespace string }{
		{name: "inherited"}, {name: "authored", namespace: "apps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			namespace := tc.namespace
			t.Parallel()
			l := New(store.New())
			l.scopes = &scopeConstruction{}
			child := &manifest.Kustomization{Name: "child", Namespace: namespace}
			child.Path = "./work"
			original := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
			predicted := *child
			predicted.TargetNamespace = "apps"
			structured := withAuthoredStructure(&original, &predicted)
			visit := graphVisit{
				file: "child.yaml", owner: testutil.KustomizationID("apps", "parent"),
				namespace: "apps",
			}
			got, err := l.projectOccurrence(&structured, &visit, "v1")
			assert.NoError(t, err)
			assert.Equal(t, got.facts.structural.Namespace, "apps")
			assert.Equal(t, got.facts.structural.TargetNamespace, "apps")
			assert.Equal(t, got.facts.policy.Namespace, "apps")
			assert.Equal(t, &got.facts.roots[0] == &original.facts.roots[0], true)
			assert.Equal(t, child.Namespace, namespace)
			assert.Equal(t, predicted.TargetNamespace, "apps")
			l.locations = map[manifest.NamedResource]authoredOccurrence{got.Identity: got}
			repeated := predicted
			structured = withAuthoredStructure(&original, &repeated)
			again, err := l.projectOccurrence(&structured, &visit, "v1")
			assert.NoError(t, err)
			assert.Equal(t, again.facts.structural == got.facts.structural, true)
			physical, err := l.projectOccurrence(&original, &visit, "v1")
			assert.NoError(t, err)
			assert.Equal(t, physical.facts.structural == got.facts.structural, true)
			assert.Equal(t, physical.facts.structural.TargetNamespace, "apps")
			assert.Equal(t, physical.facts.policy.Namespace, "apps")
			if namespace == "" {
				resolution := substitutionResolution{loader: l}
				again, err = resolution.resolveOccurrence(t.Context(), &original, &visit, "v1")
				assert.NoError(t, err)
				key := occurrenceContext{
					original.Declaration, visit.owner, visit.source, visit.graphContext, visit.file,
				}
				l.scopes.contextual = map[occurrenceContext]authoredOccurrence{key: again}
				again, err = l.projectOccurrence(&structured, &visit, "v1")
				assert.NoError(t, err)
				assert.Equal(t, again.facts.structural == got.facts.structural, true)
				assert.Equal(t, again.facts.policy.Namespace, "apps")
			}
			l.scopes.contextual = nil
			updated := &manifest.Kustomization{Name: child.Name, Namespace: namespace}
			updated.Path, updated.Components = child.Path, []string{"./other"}
			fresh := new(occurrenceFacts).compactOccurrence(updated, manifest.TemplateProjection{})
			changedPrediction := *updated
			changedPrediction.TargetNamespace = "apps"
			structured = withAuthoredStructure(&fresh, &changedPrediction)
			changed, err := l.projectOccurrence(&structured, &visit, "v1")
			assert.NoError(t, err)
			assert.Diff(t, changed.facts.structural.Components, []string{"./other"})
			assert.Equal(t, changed.facts.structural == got.facts.structural, false)
			unpredicted, err := l.projectOccurrence(&fresh, &visit, "v1")
			assert.NoError(t, err)
			assert.Equal(t, unpredicted.facts.structural.TargetNamespace, "")
			assert.Equal(t, unpredicted.facts.policy.Namespace, "")
		})
	}
	t.Run("source-qualified", func(t *testing.T) {
		t.Parallel()
		l := New(store.New())
		l.documents.compact = true
		l.scopes = &scopeConstruction{}
		child := &manifest.Kustomization{Name: "child", Path: "./work"}
		original := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
		original.Declaration = occurrenceID{Source: "mounted", File: "shared/child.yaml"}
		source := manifest.BootstrapSourceID
		otherSource := source
		otherSource.Name = "other"
		visits := []graphVisit{
			{file: "shared/child.yaml", owner: testutil.KustomizationID("red", "parent"), source: source},
			{file: "shared/child.yaml", owner: testutil.KustomizationID("blue", "other"), source: source},
			{file: "shared/child.yaml", owner: testutil.KustomizationID("red", "parent"), source: otherSource},
		}
		resolution := substitutionResolution{loader: l}
		for i := range visits {
			visits[i].namespace = visits[i].owner.Namespace
			assert.NoError(
				t,
				resolution.resolveContextualObject(
					t.Context(),
					&parsedObject{fact: &original, version: "v1"},
					&visits[i],
				),
			)
		}
		assert.Equal(t, len(resolution.contextual), len(visits))
		l.scopes.contextual = resolution.contextual
		for i := range visits {
			visit := &visits[i]
			key := occurrenceContext{original.Declaration, visit.owner, visit.source, visit.graphContext, visit.file}
			projected, known := l.scopes.contextual[key]
			assert.Equal(t, known, true)
			assert.Equal(t, projected.Identity, testutil.KustomizationID(visit.namespace, "child"))
			assert.Equal(t, projected.Authored, child.Named())
			assert.Equal(t, projected.Declaration, original.Declaration)
			again, err := l.projectOccurrence(&original, visit, "v1")
			assert.NoError(t, err)
			assert.Equal(t, again.Identity, projected.Identity)
			assert.Equal(t, again.facts.structural == projected.facts.structural, true)
		}
		assert.Equal(t, child.Namespace, "")
		assert.Equal(t, child.Path, "./work")
		assert.Equal(t, original.facts.structural.Namespace, "")
	})
	t.Run("full declaration", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		childOwner := manifesttest.KustomizationFrom("authored", "child", "./work", manifesttest.GitSource("", "repo"))
		childOwner.Spec.Interval.Duration = time.Minute
		childOwner.Spec.Prune = true
		input := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: root,
			FS: fstest.MapFS{
				"child.yaml": manifesttest.ManifestFile(childOwner),
			},
		}
		l := New(store.New())
		l.SourceRoot = root
		l.documents.setSources(map[string]*store.SourceArtifact{root: input})
		file := filepath.Join(root, "child.yaml")
		parsed, err := l.documents.fileObjects(t.Context(), file, manifest.ParseDocOptions{})
		assert.NoError(t, err)
		assert.FatalIf(t, len(parsed) != 1, "expected one declaration, got %d", len(parsed))
		assert.Equal(t, parsed[0].fact == nil, true)
		visit := graphVisit{file: file, namespace: "apps"}
		count := 0
		assert.NoError(t, l.visitOccurrences(&visit, func(projected authoredOccurrence) {
			count++
			assert.Equal(t, projected.Identity, testutil.KustomizationID("apps", "child"))
			source, path, present := projected.SourcePath()
			assert.Equal(t, present, true)
			assert.Equal(t, source, manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "repo",
			})
			assert.Equal(t, path, "./work")
			assert.Equal(t, projected.object.Named().Namespace, "authored")
		}))
		assert.Equal(t, count, 1)
	})
}

func TestSubstitutionResolution_RestoredCoverage(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	l.SourceRoot = t.TempDir()
	l.documents.compact = true
	l.scopes = &scopeConstruction{}
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": "known"}}
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
	child := &manifest.Kustomization{Name: "${VALUE}", Namespace: "apps"}
	child.Path = "./work"
	fact := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	fact.Declaration = occurrenceID{Source: l.SourceRoot, File: "child.yaml"}
	file := filepath.Join(l.SourceRoot, "child.yaml")
	inputFS := &declarationReadFS{FS: fstest.MapFS{}}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: l.SourceRoot, FS: inputFS}
	l.documents.setSources(map[string]*store.SourceArtifact{l.SourceRoot: input})
	l.documents.parsed = &ParsedInputs{
		compact: true,
		sources: map[string]parsedSource{
			l.SourceRoot: {
				binding: new(parsedBindingFor(input)),
				documents: map[string]*parsedDocument{
					file: {
						coverage: manifest.ApplicationDocuments,
						objects:  []parsedObject{{fact: &fact}},
					},
				},
			},
		},
	}
	visit := graphVisit{file: file, owner: owner.Named(), source: manifest.BootstrapSourceID, readable: true}
	resolution := substitutionResolution{loader: l}
	assert.NoError(t, resolution.resolveVisit(t.Context(), &visit))
	assert.Equal(t, inputFS.opens.Load(), int64(0))
	assert.Equal(t, l.documents.cache[file].coverage, manifest.ApplicationDocuments)
	assert.Equal(t, len(resolution.contextual), 1)
	for _, projected := range resolution.contextual {
		assert.Equal(t, projected.Identity.Name, "known")
	}
}

func TestProjectAuthored_UnownedStructure(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	l.SourceRoot = t.TempDir()
	l.documents.compact = true
	l.ensureScopes()
	child := &manifest.Kustomization{Name: "child"}
	child.Path = "./work"
	original := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	predicted := *child
	predicted.TargetNamespace = "apps"
	structured := withAuthoredStructure(&original, &predicted)
	file := filepath.Join(l.SourceRoot, "child.yaml")
	l.documents.cache[file] = document{objects: []parsedObject{{fact: &original, version: "v1"}}}
	record := manifest.DiscoveryRecord{Path: file, Authored: child.Named()}
	authored := store.Child{Obj: &predicted}
	state := authoredState{
		records: map[manifest.NamedResource]manifest.DiscoveryRecord{},
		objects: map[manifest.NamedResource]store.Child{},
	}
	assert.Equal(t, l.projectAuthoredOccurrence(&state, &record, &authored, ""), true)
	first := l.locations[child.Named()]
	repeated := predicted
	authored.Obj = &repeated
	assert.Equal(t, l.projectAuthoredOccurrence(&state, &record, &authored, ""), true)
	again := l.locations[child.Named()]
	assert.Equal(t, first.facts.structural == again.facts.structural, true)
	assert.Equal(t, again.facts.structural.TargetNamespace, "apps")
	assert.Equal(t, again.facts.policy.Namespace, "apps")
	assert.Equal(t, child.TargetNamespace, "")
	assert.Equal(t, structured.facts.structural == &predicted, true)
}

func TestAuthoredNamespace_UnchangedStructure(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	child.Path = "./work"
	for _, target := range []string{"", "apps"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			authored := *child
			authored.TargetNamespace = target
			original := new(occurrenceFacts).compactOccurrence(&authored, manifest.TemplateProjection{})
			projected := l.inAuthoredNamespace(&original, "apps")
			assert.Equal(t, projected.facts == original.facts, true)
			assert.Equal(t, projected.facts.structural == original.facts.structural, true)
		})
	}
}

func TestPublishAuthoredLocation_CatalogIdentity(t *testing.T) {
	t.Parallel()
	l := New(store.New())
	child := &manifest.Kustomization{Name: "child", Path: "./work"}
	original := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	projected := original
	projected.setIdentity(testutil.KustomizationID("apps", child.Name))
	l.publishAuthoredLocation(&projected)
	first := l.CatalogObject(projected.Identity)
	second := l.CatalogObject(projected.Identity)
	assert.Equal(t, first == second, true)
	assert.Equal(t, first.Named(), projected.Identity)
	assert.Equal(t, original.facts.catalog.Named(), child.Named())

	again := original
	again.setIdentity(projected.Identity)
	l.publishAuthoredLocation(&again)
	assert.Equal(t, l.CatalogObject(projected.Identity) == first, true)
	assert.Equal(t, again.facts == projected.facts, true)

	updated := *child
	updated.Path = "./updated"
	fresh := new(occurrenceFacts).compactOccurrence(&updated, manifest.TemplateProjection{})
	fresh.setIdentity(projected.Identity)
	l.publishAuthoredLocation(&fresh)
	changed := l.CatalogObject(fresh.Identity)
	_, path, _ := changed.SourcePath()
	assert.Equal(t, path, "./updated")
	assert.Equal(t, changed == first, false)
	assert.Equal(t, child.Namespace, "")
	assert.Equal(t, child.Path, "./work")
}

func TestProjectedSyncDeclaration_NonRawObjects(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		object manifest.BaseManifest
	}{
		{name: "nil object"},
		{name: "kustomization", object: &manifest.Kustomization{Name: "apps"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := ProjectedSyncDeclaration(new(selection.OccurrenceFacts), tc.object)
			assert.Equal(t, got, tc.object)
		})
	}
}

func TestSubstitutionResolution_ProjectedSyncPath(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, authoredName, authoredPath, resolvedPath, sourceName, movedSourceName string
		literal, uncertain                                                          bool
		contextualRecords                                                           int
	}{
		{
			name: "path only", authoredPath: "${SYNC_PATH}", resolvedPath: "./workloads",
			sourceName: "apps", movedSourceName: "target", contextualRecords: 1,
		},
		{
			name: "name only", authoredName: "${SYNC_NAME}", authoredPath: "./clusters", resolvedPath: "./clusters",
			sourceName: "repo", movedSourceName: "repo", contextualRecords: 1,
		},
		{name: "empty path", authoredPath: "${SYNC_PATH}"},
		{
			name: "literal path", authoredPath: "./workloads", resolvedPath: "./workloads",
			sourceName: "apps", movedSourceName: "target", literal: true,
		},
		{name: "unresolved identity", authoredName: "repo", authoredPath: "./workloads", uncertain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			l := New(st)
			l.SourceRoot = root
			l.ensureScopes()
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			owner.PostBuild = &kustomizev1.PostBuild{
				Substitute: map[string]string{"SYNC_PATH": tc.resolvedPath, "SYNC_NAME": "repo"},
			}
			st.AddObject(owner)
			l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
			fields := map[string]any{
				"kind": manifest.KindGitRepository, "url": "https://fixture.invalid/repo",
				"ref": "refs/heads/main", "path": tc.authoredPath,
			}
			if tc.authoredName != "" {
				fields["name"] = tc.authoredName
			}
			object := &manifest.RawObject{
				APIVersion: manifest.FluxOperatorDomain + "/v1",
				Kind:       fluxopv1.FluxInstanceKind,
				Name:       "installer",
				Spec:       map[string]any{"sync": fields},
			}
			if tc.uncertain {
				object.Name = "${INSTALLER:-installer}"
				owner.PostBuild.SubstituteFrom = []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: "missing", Optional: true},
				}
			}
			before := manifest.DeepCopyMap(object.Spec)
			original := new(occurrenceFacts).compactOccurrence(object, manifest.TemplateProjection{})
			original.Declaration = occurrenceID{Source: root, File: "installer.yaml"}
			visit := graphVisit{
				owner: owner.Named(), namespace: owner.Namespace, file: filepath.Join(root, "installer.yaml"),
			}
			resolution := substitutionResolution{loader: l}
			assert.NoError(t, resolution.resolveContextualObject(
				t.Context(), &parsedObject{fact: &original, version: object.APIVersion}, &visit,
			))
			assert.Equal(t, len(resolution.contextual) == 0, tc.literal)

			l.scopes.contextual = resolution.contextual
			assert.Equal(t, len(l.indexAuthoredRecords()), tc.contextualRecords)
			projected, err := l.projectOccurrence(&original, &visit, object.APIVersion)
			assert.NoError(t, err)
			assert.Equal(t, projected.facts.uncertain, tc.uncertain)
			if tc.uncertain {
				assert.Equal(t, projected.hasPath, true)
				return
			}
			l.publishAuthoredLocation(&projected)
			indexed, known := l.Occurrence(projected.Identity)
			assert.Equal(t, known, true)
			wantSource := manifest.NamedResource{}
			wantPath := tc.resolvedPath != ""
			if wantPath {
				wantSource = manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindGitRepository,
					Name:      tc.sourceName,
					Namespace: "apps",
				}
			}
			source, path, hasPath := indexed.SourcePath()
			assert.Equal(t, hasPath, wantPath)
			assert.Equal(t, source, wantSource)
			assert.Equal(t, path, tc.resolvedPath)
			application, applies := indexed.EntryApplication()
			assert.Equal(t, applies, wantPath)
			assert.Equal(t, application, manifest.EntryApplication{Source: wantSource, Path: tc.resolvedPath})
			assert.Equal(t, indexed.Authored, object.Named())
			assert.Equal(t, indexed.Declaration.File, "installer.yaml")
			assert.Equal(t, indexed.Retained, wantPath || original.facts.retained)
			assert.Equal(t, original.facts.catalog.Named().Namespace, "")
			_, _, authoredPath := original.SourcePath()
			assert.Equal(t, authoredPath, tc.authoredName != "")

			target := indexed.Identity
			target.Namespace = "target"
			setViewIdentity(&indexed, target)
			if wantPath {
				wantSource.Name, wantSource.Namespace = tc.movedSourceName, target.Namespace
			}
			source, path, hasPath = indexed.SourcePath()
			assert.Equal(t, hasPath, wantPath)
			assert.Equal(t, source, wantSource)
			assert.Equal(t, path, tc.resolvedPath)
			if wantPath {
				declaration := ProjectedSyncDeclaration(&indexed, indexed.EffectiveObject())
				recipe, err := manifest.GeneratedObjects(declaration)
				assert.NoError(t, err)
				assert.FatalIf(t, len(recipe.Objects) != 2, "expected two sync children, got %d", len(recipe.Objects))
				assert.Equal(t, recipe.Objects[0].Named(), wantSource)
				_, generatedPath, _ := recipe.Objects[1].SourcePath()
				assert.Equal(t, generatedPath, tc.resolvedPath)
			}
			assert.Diff(t, object.Spec, before)
		})
	}
}

func TestSubstitutionResolution_EmptyApplicationPath(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	l := New(st)
	l.SourceRoot = root
	l.ensureScopes()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"APP_PATH": ""}}
	st.AddObject(owner)
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
	child := &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "${APP_PATH}"}
	original := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	original.Declaration = occurrenceID{Source: root, File: "child.yaml"}
	visit := graphVisit{owner: owner.Named(), namespace: owner.Namespace, file: filepath.Join(root, "child.yaml")}

	resolution := substitutionResolution{loader: l}
	assert.NoError(t, resolution.resolveContextualObject(
		t.Context(), &parsedObject{fact: &original, version: "v1"}, &visit,
	))
	l.scopes.contextual = resolution.contextual
	projected, err := l.projectOccurrence(&original, &visit, "v1")
	assert.NoError(t, err)
	view := occurrenceView(&projected)
	_, path, known := view.SourcePath()
	assert.Equal(t, known, true)
	assert.Equal(t, path, "")
	_, applies := view.EntryApplication()
	assert.Equal(t, applies, false)
	assert.Equal(t, original.application, true)
}
