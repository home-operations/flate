package loader

import (
	"context"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_RepeatedContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, expression, value, childName string
		published, uncertain               bool
		from                               []kustomizev1.SubstituteReference
		visits, publications               int
	}{
		{name: "changed", expression: "${VALUE}", value: "work", childName: "child", published: true, visits: 4, publications: 5},
		{name: "unchanged", expression: "${VALUE}", value: "${VALUE}", childName: "child", visits: 1},
		{
			name: "uncertain", expression: "${UNKNOWN}", value: "work", childName: "${UNKNOWN}", published: true,
			uncertain: true, visits: 4, publications: 5, from: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "unread", Optional: true},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := New(store.New())
			l.SourceRoot = t.TempDir()
			l.scopes = &scopeConstruction{}
			l.documents.compact = true
			owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			owner.PostBuild = &kustomizev1.PostBuild{
				Substitute: map[string]string{"VALUE": tc.value}, SubstituteFrom: tc.from,
			}
			l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
			child := &manifest.Kustomization{Name: tc.childName, Namespace: "apps", Path: tc.expression}
			fact := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
			fact.Declaration = occurrenceID{Source: l.SourceRoot, File: "child.yaml"}
			file := filepath.Join(l.SourceRoot, "child.yaml")
			visit := graphVisit{file: file, owner: owner.Named(), source: manifest.BootstrapSourceID}
			qualified, transformed, anotherFile := visit, visit, visit
			qualified.source.Name = "another-source"
			transformed.namePrefix = "pre-"
			anotherFile.file = filepath.Join(l.SourceRoot, "copy.yaml")
			visits := []graphVisit{visit, qualified, transformed, anotherFile}[:tc.visits]
			anotherDeclaration := fact
			anotherDeclaration.Declaration.Document++
			l.documents.cache[file] = document{objects: []parsedObject{
				{fact: &fact, version: manifest.FluxKustomizeDomain + "/v1"},
			}}
			l.documents.cache[visits[len(visits)-1].file] = document{objects: []parsedObject{
				{fact: &fact, version: manifest.FluxKustomizeDomain + "/v1"},
				{fact: &anotherDeclaration, version: manifest.FluxKustomizeDomain + "/v1"},
			}}
			for pass := range 2 {
				resolution := substitutionResolution{loader: l}
				for i := range visits {
					assert.NoError(t, resolution.resolveVisit(t.Context(), &visits[i]))
					assert.NoError(t, resolution.resolveVisit(t.Context(), &visits[i]))
				}
				assert.Equal(t, len(resolution.visited), len(visits))
				assert.Equal(t, len(resolution.contextual), tc.publications)
				assert.Equal(t, resolution.contextualChanged, tc.published && pass == 0)
				for key, projected := range resolution.contextual {
					assert.Equal(t, projected.facts.uncertain, tc.uncertain)
					assert.Equal(t, projected.Authored, fact.Authored)
					assert.Equal(t, projected.Declaration, key.declaration)
					assert.Equal(t, key.declaration.Source, fact.Declaration.Source)
					assert.Equal(t, key.declaration.File, fact.Declaration.File)
					if tc.uncertain {
						continue
					}
					assert.Equal(t, projected.Identity.Name, key.context.namePrefix+"child")
					assert.Equal(t, projected.path, "work")
				}
				l.scopes.contextual = resolution.contextual
			}
			assert.Equal(t, fact.path, tc.expression)
		})
	}
}

func TestFinalizeIndex_ApplicationInputProducer(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	producer2 := manifesttest.ExternalSecret("apps", "vars", "vars")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"extract": map[string]any{"key": "vars"}}},
			"spec",
			"dataFrom",
		),
	)
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"root/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml"))},
			"root/owner.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "owner",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path: "./children",
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars"}},
						},
					},
				},
			),
			"children/kustomization.yaml": {Data: []byte(manifesttest.Resources("objects.yaml"))},
			"children/objects.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("apps", "child", "./${VALUE}"),
				producer2,
			),
		}},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), filepath.Join(root, "root"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	_, err = l.Load(t.Context(), filepath.Join(root, "children"), testutil.KustomizationID("apps", "owner"), nil)
	assert.NoError(t, err)
	assert.NoError(t, l.Admit(t.Context(), root))
	file := filepath.Join(root, "children", "objects.yaml")
	assert.Equal(t, l.documents.cache[file].coverage, manifest.ApplicationDocuments)
	producer := manifest.NamedResource{
		Group: "external-secrets.io", Kind: "ExternalSecret", Namespace: "apps", Name: "vars",
	}
	_, found := l.Index.Lookup(producer)
	assert.Equal(t, found, false)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	_, found = l.Index.Lookup(producer)
	assert.Equal(t, found, true)
	assert.Equal(t, l.documents.cache[file].coverage, manifest.IncidentalDocuments)
}

func TestSubstitutionResolution_ApplicationBindings(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"owner.yaml": manifesttest.ManifestFile(
				&kustomizev1.Kustomization{
					Name:      "owner",
					Namespace: "apps",
					Spec: kustomizev1.KustomizationSpec{
						Path:      "./work",
						PostBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": "known"}},
					},
				},
			),
		}},
	)
	l := New(st)
	l.SourceRoot = root
	l.documents.compact = true
	l.mountSources()
	reader := l.documents
	reader.intent = manifest.ApplicationDocuments
	file := filepath.Join(root, "owner.yaml")
	objects, err := reader.censusFile(t.Context(), file, manifest.ParseDocOptions{})
	assert.NoError(t, err)
	assert.Equal(t, len(objects), 1)
	occurrence := objects[0].fact
	owner := occurrence.Identity
	l.locations = map[manifest.NamedResource]authoredOccurrence{owner: *occurrence}
	l.Index.Records[owner] = manifest.DiscoveryRecord{Authored: owner, Path: file, File: "owner.yaml"}
	assert.Equal(t, occurrence.facts.structural.PostBuild == nil, true)
	resolution := substitutionResolution{loader: l}
	got, known := resolution.resolveValue(t.Context(), owner, "${VALUE}")
	assert.Equal(t, got, "known")
	assert.Equal(t, known, true)
	assert.Equal(t, resolution.needsInputs, false)
	assert.Equal(t, occurrence.facts.structural.PostBuild == nil, true)
}

func TestSubstitutionResolution_InheritedBindings(t *testing.T) {
	t.Parallel()
	ancestor := &manifest.Kustomization{Name: "ancestor", Namespace: "apps"}
	ancestor.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{"FIRST_VALUE": "one", "SECOND_VALUE": "two"},
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "unread", Optional: true},
		},
	}
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{
			"FIRST": "${FIRST_VALUE}", "SECOND": "${SECOND_VALUE}", "UNUSED": "${UNREAD}",
		},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "${SETTINGS}"}},
	}
	l := New(store.New())
	l.Index.Records[ancestor.Named()] = manifest.DiscoveryRecord{Declaration: ancestor}
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner, Parent: ancestor.Named()}
	bindings := []struct {
		expression, want string
		known            bool
	}{
		{"${FIRST}", "one", true},
		{"${SECOND}", "two", true},
		{"${UNUSED}", "${UNUSED}", false},
		{"${FIRST}/${SECOND}", "one/two", true},
		{"${FIRST}", "one", true},
		{"${MISSING:-default}", "default", false},
	}
	for _, order := range []string{"inline first", "unknown first"} {
		t.Run(order, func(t *testing.T) {
			t.Parallel()
			reader := &substitutionDataReader{lookups: make(map[manifest.NamedResource]int)}
			resolution := substitutionResolution{
				loader: l, provider: values.NewStoreProvider(reader, manifest.NamedResource{}),
			}
			cases := bindings
			if order == "unknown first" {
				cases = slices.Clone(bindings)
				slices.Reverse(cases)
			}
			for _, tc := range cases {
				got, known := resolution.resolveValue(t.Context(), owner.Named(), tc.expression)
				assert.Equal(t, got, tc.want)
				assert.Equal(t, known, tc.known)
			}
			assert.Equal(t, resolution.catalogs[owner.Named()].PostBuild.SubstituteFrom[0].Name, "${SETTINGS}")
			assert.Equal(t, reader.lookups[manifest.NamedResource{
				Kind: manifest.KindConfigMap, Namespace: "apps", Name: "${SETTINGS}",
			}], 0)
		})
	}
	t.Cleanup(func() {
		assert.Equal(t, owner.PostBuild.SubstituteFrom[0].Name, "${SETTINGS}")
		assert.Diff(t, owner.PostBuild.Substitute, map[string]string{
			"FIRST": "${FIRST_VALUE}", "SECOND": "${SECOND_VALUE}", "UNUSED": "${UNREAD}",
		})
	})
}

func TestSubstitutionResolution_RecursiveOwner(t *testing.T) {
	t.Parallel()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{
		"FIXED": "known", "LINK": "${UPSTREAM}",
	}}
	ancestor := &manifest.Kustomization{Name: "ancestor", Namespace: "apps"}
	ancestor.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"UPSTREAM": "${LINK}"}}
	l := New(store.New())
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner, Parent: ancestor.Named()}
	l.Index.Records[ancestor.Named()] = manifest.DiscoveryRecord{Declaration: ancestor, Parent: owner.Named()}
	resolution := substitutionResolution{loader: l}
	got, known := resolution.resolveValue(t.Context(), owner.Named(), "${FIXED}")
	assert.Equal(t, got, "known")
	assert.Equal(t, known, true)
	resolution.resolving[owner.Named()] = true
	got, known = resolution.resolveValue(t.Context(), owner.Named(), "${FIXED}")
	assert.Equal(t, got, "${FIXED}")
	assert.Equal(t, known, false)
	delete(resolution.resolving, owner.Named())
	got, known = resolution.resolveValue(t.Context(), owner.Named(), "${LINK}")
	assert.Equal(t, got, "${LINK}")
	assert.Equal(t, known, false)
	assert.Equal(t, len(resolution.resolving), 0)
	got, known = resolution.resolveValue(t.Context(), owner.Named(), "${FIXED}")
	assert.Equal(t, got, "known")
	assert.Equal(t, known, true)
}

func TestSubstitutionResolution_ReusedCancellation(t *testing.T) {
	t.Parallel()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	owner.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"VALUE": "work"}}
	l := New(store.New())
	l.scopes = &scopeConstruction{}
	l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{Declaration: owner}
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	child.Path = "./${VALUE}"
	fact := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	parsed := parsedObject{fact: &fact}
	visit := &graphVisit{owner: owner.Named()}
	resolution := substitutionResolution{loader: l}
	assert.NoError(t, resolution.resolveContextualObject(t.Context(), &parsed, visit))
	got, known := resolution.resolveValue(t.Context(), owner.Named(), "./${VALUE}")
	assert.Equal(t, got, "./work")
	assert.Equal(t, known, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, known = resolution.resolveValue(ctx, owner.Named(), "./${VALUE}")
	assert.Equal(t, got, "./${VALUE}")
	assert.Equal(t, known, false)
	assert.Equal(t, resolution.resolveContextualObject(ctx, &parsed, visit), ctx.Err())
}

func TestSubstitutionResolution_PassLifetime(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	ownerOwner := manifesttest.Kustomization("apps", "ancestor-red", "./children")
	ownerOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"UPSTREAM": "red"}}
	files := fstest.MapFS{
		"root/kustomization.yaml": {Data: []byte(manifesttest.Resources("red.yaml", "blue.yaml"))},
		"root/red.yaml":           manifesttest.ManifestFile(ownerOwner),
		"root/blue.yaml": manifesttest.ManifestFile(
			&kustomizev1.Kustomization{
				Name:      "ancestor-blue",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Path:      "./empty",
					PostBuild: &kustomizev1.PostBuild{Substitute: map[string]string{"UPSTREAM": "blue"}},
				},
			},
		),
		"empty/kustomization.yaml": {Data: []byte(manifesttest.Resources())},
		"children/owner.yaml": manifesttest.ManifestFile(
			&kustomizev1.Kustomization{
				Name:      "owner",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Path: "./work",
					PostBuild: &kustomizev1.PostBuild{
						Substitute: map[string]string{"COLOR": "${UPSTREAM}"},
						SubstituteFrom: []kustomizev1.SubstituteReference{
							{Kind: "ConfigMap", Name: "vars", Optional: true},
						},
					},
				},
			},
		),
		"work/cm.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "out", nil)),
	}
	st := store.New()
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	l := New(st)
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{Changed: true})
	l.Options.Changes = detectChanges(t, []string{"work/cm.yaml"}, []string{"work/cm.yaml"})
	_, err := l.Load(t.Context(), filepath.Join(root, "root"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	owner := testutil.KustomizationID("apps", "owner")
	first := substitutionResolution{loader: l}
	got, known := first.resolveValue(t.Context(), owner, "${COLOR}")
	assert.Equal(t, got, "red")
	assert.Equal(t, known, true)
	_, known = first.resolveValue(t.Context(), owner, "./${DIR}")
	assert.Equal(t, known, false)
	borrowed := first.catalogs[owner]
	assert.Equal(t, borrowed.PostBuild.Substitute["COLOR"], "red")
	files = maps.Clone(files)
	files["root/red.yaml"] = &fstest.MapFile{
		Data: []byte(strings.ReplaceAll(string(files["root/red.yaml"].Data), "./children", "./empty")),
	}
	files["root/blue.yaml"] = &fstest.MapFile{
		Data: []byte(strings.ReplaceAll(string(files["root/blue.yaml"].Data), "./empty", "./children")),
	}
	files["root/vars.yaml"] = manifesttest.ManifestFile(
		manifesttest.ConfigMap("apps", "vars", map[string]string{"DIR": "work"}),
	)
	files["root/kustomization.yaml"] = &fstest.MapFile{
		Data: []byte(manifesttest.Resources("red.yaml", "blue.yaml", "vars.yaml")),
	}
	st.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: files},
	)
	_, err = l.Load(t.Context(), filepath.Join(root, "root"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	record, found := l.Index.Lookup(owner)
	assert.Equal(t, found, true)
	assert.Equal(t, record.Parent, testutil.KustomizationID("apps", "ancestor-blue"))
	current := substitutionResolution{loader: l}
	got, known = current.resolveValue(t.Context(), owner, "${COLOR}")
	assert.Equal(t, got, "blue")
	assert.Equal(t, known, true)
	got, known = current.resolveValue(t.Context(), owner, "./${DIR}")
	assert.Equal(t, got, "./work")
	assert.Equal(t, known, true)
	assert.Equal(t, borrowed.PostBuild.Substitute["COLOR"], "red")
	assert.Equal(t, l.CatalogObject(owner).(*manifest.Kustomization).PostBuild.Substitute["COLOR"], "${UPSTREAM}")
}

func TestFinalizeIndex_ProducedChildPath(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		postbuild *kustomizev1.PostBuild
		known     bool
	}{
		{name: "inline", postbuild: &kustomizev1.PostBuild{Substitute: map[string]string{"ROOT": "apps/red"}}, known: true},
		{name: "reference", postbuild: manifesttest.SubstituteFrom(manifest.KindConfigMap, "settings"), known: true},
		{name: "unknown", postbuild: manifesttest.SubstituteFrom(manifest.KindConfigMap, "missing")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			st := store.New()
			declaration := manifesttest.Kustomization("apps", "owner", "./producers")
			declaration.Spec.TargetNamespace = "apps"
			declaration.Spec.PostBuild = tc.postbuild
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
					"flux/kustomization.yaml": {Data: []byte(manifesttest.Resources("owner.yaml", "settings.yaml"))},
					"flux/owner.yaml":         manifesttest.ManifestFile(declaration),
					"flux/settings.yaml": manifesttest.ManifestFile(
						manifesttest.ConfigMap("apps", "settings", map[string]string{"ROOT": "apps/red"}),
					),
					"producers/kustomization.yaml": {Data: []byte(manifesttest.Resources("child.yaml"))},
					"producers/child.yaml": manifesttest.ManifestFile(
						manifesttest.Kustomization("apps", "child", "./${ROOT}"),
					),
					"apps/red/kustomization.yaml": {Data: []byte(manifesttest.Resources("vars.yaml"))},
					"apps/red/vars.yaml": manifesttest.ManifestFile(
						manifesttest.ConfigMap("apps", "vars", map[string]string{"VALUE": "selected"}),
					),
				}},
			)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})
			l.Options.Changes = detectChanges(t, []string{"apps/red/cm.yaml"}, []string{"apps/red/cm.yaml"})

			_, err := l.Load(t.Context(), filepath.Join(root, "flux"), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
			child := manifest.NamedResource{
				Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization, Namespace: "apps", Name: "child",
			}
			owner := child
			owner.Name = "owner"
			record, _ := l.Index.Lookup(child)
			want := []string{"apps/red"}
			if !tc.known {
				want = []string{""}
			}
			assert.Diff(t, record.ContentRoots[manifest.BootstrapSourceID], want)
			assert.Equal(t, l.CatalogObject(child).(*manifest.Kustomization).Path, "./${ROOT}")
			parent, _ := l.Index.Lookup(owner)
			assert.Equal(t, parent.StaticOutput, tc.known)
			if tc.known {
				assert.Equal(t, slices.ContainsFunc(l.scopes.contributions, func(c scopeContribution) bool {
					return c.owner == child && c.context.dir == "apps/red" &&
						slices.ContainsFunc(c.visits, func(v graphVisit) bool {
							return v.file == filepath.Join(root, "apps", "red", "vars.yaml")
						})
				}), true)
				vars := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "vars"}
				produced, found := l.Index.Lookup(vars)
				assert.Equal(t, found, true)
				assert.Equal(t, slices.ContainsFunc(produced.Productions, func(p manifest.Production) bool {
					return p.Owner == child && p.File == "apps/red/vars.yaml"
				}), true)
			}
			assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
			proposal, err := prepareSelection(
				t.Context(),
				t,
				l,
				selection.PrepareRequest{Changes: l.Options.Changes, Invocation: true},
			)
			assert.NoError(t, err)
			assert.Equal(t, slices.Contains(proposal.Needed, child), true)
			assert.Equal(t, slices.Contains(proposal.Needed, owner), true)
		})
	}
}

func TestSubstitutionResolution_ProjectionReads(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		changed, available bool
		prefix             string
		reads              int64
	}{
		{name: "missing input", changed: true},
		{name: "build", available: true},
		{name: "unknown names", changed: true, available: true, prefix: "generated-"},
		{name: "diff", changed: true, available: true, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			input := &declarationReadFS{FS: fstest.MapFS{
				"work/cm.yaml": manifesttest.ManifestFile(
					manifesttest.ConfigMap("", "output", map[string]string{"VALUE": "${VALUE}"}),
				),
			}}
			st := store.New()
			st.SetArtifact(
				manifest.BootstrapSourceID,
				&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
			)
			provider := &substitutionConfigMap{ConfigMap: &manifest.ConfigMap{
				Name: "vars", Namespace: "apps", Data: map[string]any{"VALUE": "blue"},
			}}
			if tc.available {
				st.AddObject(provider)
			}
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: tc.changed})
			owner := &manifest.Kustomization{
				Name: "reader", Namespace: "apps", Path: "./work",
				NamePrefix: tc.prefix,
				PostBuild:  manifesttest.SubstituteFrom(manifest.KindConfigMap, "vars"),
			}
			l.Index.Records[owner.Named()] = manifest.DiscoveryRecord{
				Declaration:  owner,
				ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"work/cm.yaml"}},
			}
			assert.NoError(t, l.resolvePaths(t.Context()))
			assert.Equal(t, input.opens.Load(), int64(0))
			assert.Equal(t, provider.reads, 0)
			plan := l.InputContent[owner.Named()].Substitutions
			assert.Equal(t, plan != nil, tc.reads != 0)
			if plan != nil {
				content, err := l.SubstitutionContent(t.Context(), plan)
				assert.NoError(t, err)
				assert.Equal(t, content != nil, true)
				delete(l.Index.Records, owner.Named())
				assert.NoError(t, l.resolvePaths(t.Context()))
				withdrawn, err := l.SubstitutionContent(t.Context(), plan)
				assert.NoError(t, err)
				assert.Equal(t, withdrawn == nil, true)
			}
			assert.Equal(t, input.opens.Load(), tc.reads)
			assert.Equal(t, int64(provider.reads), tc.reads)
		})
	}
}
