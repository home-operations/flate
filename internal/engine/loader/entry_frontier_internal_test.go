package loader

import (
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestEntryFrontier_ApplicationEvidence(t *testing.T) {
	t.Parallel()
	syncInstance := &fluxopv1.FluxInstance{
		Name:      "instance",
		Namespace: "authored",
		Spec: fluxopv1.FluxInstanceSpec{
			Sync: &fluxopv1.Sync{
				Kind: sourcev1.GitRepositoryKind,
				URL:  "https://example.test/repo",
				Ref:  "refs/heads/main",
				Path: "./entry",
			},
		},
	}
	for _, tc := range []struct {
		name     string
		builder  string
		files    map[string]string
		possible bool
	}{
		{name: "empty", builder: manifesttest.Resources()},
		{name: "ordinary", builder: manifesttest.Resources("object.yaml"), files: map[string]string{
			"object.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "ordinary", nil)),
		}},
		{name: "application", builder: manifesttest.Resources("object.yaml"), files: map[string]string{
			"object.yaml": manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./entry")),
		}, possible: true},
		{name: "FluxInstance application", builder: manifesttest.Resources("object.yaml"), files: map[string]string{
			"object.yaml": manifesttest.YAML(syncInstance),
		}, possible: true},
		{name: "nested application", builder: manifesttest.Resources("nested"), files: map[string]string{
			"nested/kustomization.yaml": manifesttest.Resources("object.yaml"),
			"nested/object.yaml":        manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./entry")),
		}, possible: true},
		{name: "HelmRelease continuation", builder: manifesttest.Resources("object.yaml"), files: map[string]string{
			"object.yaml": manifesttest.YAML(&helmv2.HelmRelease{Name: "generator", Namespace: "apps", Spec: helmv2.HelmReleaseSpec{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"}}}),
		}, possible: true},
		{name: "ResourceSet continuation", builder: manifesttest.Resources("object.yaml"), files: map[string]string{
			"object.yaml": manifesttest.YAML(&fluxopv1.ResourceSet{Name: "generator", Namespace: "apps", Spec: fluxopv1.ResourceSetSpec{}}),
		}, possible: true},
		{name: "missing resource", builder: manifesttest.Resources("missing.yaml"), possible: true},
		{name: "remote resource", builder: manifesttest.Resources("https://example.test/resource.yaml"), possible: true},
		{name: "generator", builder: manifesttest.YAML(types.Kustomization{Generators: []string{"generator.yaml"}}), possible: true},
		{name: "remote generator input", builder: manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", EnvSources: []string{"https://example.test/data.env"}}}}), possible: true},
		{name: "missing generator input", builder: manifesttest.YAML(types.Kustomization{ConfigMapGenerator: []types.ConfigMapArgs{{Name: "data", FileSources: []string{"missing.txt"}}}}), possible: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{"kustomization.yaml": {Data: []byte(tc.builder)}}
			for name, body := range tc.files {
				files[name] = &fstest.MapFile{Data: []byte(body)}
			}
			l := New(store.New())
			input := &store.SourceArtifact{LocalPath: t.TempDir(), FS: files}
			match, err := l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
			assert.NoError(t, err)
			assert.Equal(t, match == selection.EntryPossible, tc.possible)
			if _, exists := tc.files["object.yaml"]; exists {
				physical := New(store.New())
				physical.documents.setSources(map[string]*store.SourceArtifact{input.LocalPath: input})
				physical.documents.intent = manifest.IncidentalDocuments
				_, err = physical.documents.censusFile(
					t.Context(),
					filepath.Join(input.LocalPath, "object.yaml"),
					manifest.ParseDocOptions{},
				)
				assert.NoError(t, err)
				match, err = physical.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
				assert.NoError(t, err)
				assert.Equal(t, match == selection.EntryPossible, tc.possible)
			}
		})
	}

	for _, tc := range []struct {
		name                  string
		compact, patched      bool
		repeatSourceNamespace string
	}{
		{name: "parsed", repeatSourceNamespace: "authored"},
		{name: "parsed with sync patches", patched: true, repeatSourceNamespace: "projected"},
		{name: "indexed", compact: true, repeatSourceNamespace: "projected"},
		{name: "indexed with sync patches", compact: true, patched: true, repeatSourceNamespace: "projected"},
	} {
		t.Run("FluxInstance repeat visit/"+tc.name, func(t *testing.T) {
			t.Parallel()
			instance := syncInstance.DeepCopy()
			if tc.patched {
				patch := []fluxpatch.JSON6902{{Op: "replace", Path: "/spec/interval", Value: manifesttest.JSON("2m")}}
				instance.Spec.Kustomize = &fluxopv1.Kustomize{
					Patches: []fluxpatch.Patch{
						{
							Target: &fluxpatch.Selector{Kind: sourcev1.GitRepositoryKind},
							Patch:  string(manifesttest.JSON(patch).Raw),
						},
					},
				}
			}
			const objectFile = "object.yaml"
			root := t.TempDir()
			consumerOwner := manifesttest.KustomizationFrom(
				"projected",
				"consumer",
				"./payload",
				manifesttest.GitSource("", "projected"),
			)
			consumerOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "projected"}}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
				objectFile:      manifesttest.ManifestFile(instance),
				"consumer.yaml": manifesttest.ManifestFile(consumerOwner),
			}}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, input)
			l := New(st)
			l.SourceRoot, l.entryPath = root, filepath.Join(root, "entry")
			l.ensureScopes()
			l.documents.compact = tc.compact
			l.documents.intent = manifest.IncidentalDocuments
			l.documents.setSources(map[string]*store.SourceArtifact{root: input})
			b := selfProduceBuilder{idx: l.Index, store: st, reader: l.documents, locations: l.locations}
			entry := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).
				Named()
			authored := manifest.NamedResource{
				Group:     manifest.FluxOperatorDomain,
				Kind:      fluxopv1.FluxInstanceKind,
				Namespace: "authored",
				Name:      "instance",
			}
			projected := authored
			projected.Namespace = "projected"
			targetSource := manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "projected",
				Name:      "projected",
			}
			targetRoot := testutil.KustomizationID("projected", "projected")
			consumer := graphVisit{file: filepath.Join(root, "consumer.yaml"), readable: true}
			want := make([]manifest.Production, 0, 2)
			for i, namespace := range []string{"projected", tc.repeatSourceNamespace} {
				source := targetSource
				source.Namespace, source.Name = namespace, namespace
				// Only the expected source can resolve ./entry to the bootstrap entry on this visit.
				st.SetArtifact(source, input)
				owner := testutil.KustomizationID("owners", []string{"first", "repeat"}[i])
				visit := graphVisit{
					namespace:  projected.Namespace,
					file:       filepath.Join(root, objectFile),
					coordinate: objectFile,
					owner:      owner,
					source:     manifest.BootstrapSourceID,
				}
				declarations, err := b.recordProduced(t.Context(), &visit, nil, l)
				assert.NoError(t, err)
				b.joinProductions(t.Context(), declarations, []graphVisit{consumer})
				st.SetArtifact(source, nil)
				want = append(want, manifest.Production{
					Owner:       owner,
					Declaration: projected,
					Authored:    authored,
					Source:      manifest.BootstrapSourceID,
					File:        objectFile,
				})
				assert.Equal(t, l.Index.Records[projected].Authored, authored)
				assert.Diff(t, l.Index.Records[entry].Productions, want)
				if tc.patched {
					assert.Diff(t, l.Index.Records[targetSource].Productions, want)
					assert.Diff(t, l.Index.Records[targetRoot].Productions, want)
				}
			}
		})
	}
}

func TestEntryFrontier_ReadIntentReuse(t *testing.T) {
	t.Parallel()
	for _, physicalFirst := range []bool{false, true} {
		name := "application first"
		if physicalFirst {
			name = "physical first"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			supplierOwner := manifesttest.Kustomization("apps", "supplier", "")
			supplierOwner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"PREFIX": "prod-"}}
			files := fstest.MapFS{
				"kustomization.yaml": {
					Data: []byte(manifesttest.Resources("objects.yaml", "negative.yaml", "empty.yaml")),
				},
				"objects.yaml": {
					Data: []byte(
						manifesttest.Manifests(
							manifesttest.Kustomization("apps", "entry", "./entry"),
							supplierOwner,
							manifesttest.List(manifesttest.List(manifesttest.ConfigMap("", "data", nil))),
							&fluxopv1.ResourceSet{
								Name:      "producer",
								Namespace: "apps",
								Spec: fluxopv1.ResourceSetSpec{
									ResourcesTemplate: manifesttest.YAML(
										manifesttest.Kustomization("apps", "projected", "./entry"),
									),
								},
							},
						),
					),
				},
				"negative.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "negative", nil)),
				"empty.yaml":    {Data: []byte("# empty\n")},
			}
			reads := map[string]*atomic.Int64{}
			for file := range files {
				reads[file] = &atomic.Int64{}
			}
			var directories atomic.Int64
			input := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				FS:        parsedReadFS{FS: files, reads: reads, directories: &directories},
			}
			st := store.New()
			st.SetArtifact(manifest.BootstrapSourceID, input)
			l := New(st)
			l.SourceRoot = root
			configureSelection(t, l, selection.Request{Changed: true})

			owner := testutil.KustomizationID("apps", "owner")
			load := func() { _, err := l.Load(t.Context(), root, owner, nil); assert.NoError(t, err) }
			if physicalFirst {
				_, committed, commitErr := requireSelection(t, l, []manifest.NamedResource{owner}, false)
				assert.NoError(t, commitErr)
				assert.Equal(t, committed, true)
				load()
			}
			if !physicalFirst {
				load()
			}
			count := reads["objects.yaml"].Load()
			listings := directories.Load()
			match, err := l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
			assert.NoError(t, err)
			assert.Equal(t, match, selection.EntryPossible)
			load()
			assert.Equal(t, reads["objects.yaml"].Load(), count)
			assert.Equal(t, directories.Load(), listings)
			if !physicalFirst {
				cached := l.documents.cache[filepath.Join(root, "objects.yaml")]
				assert.Equal(t, cached.coverage, manifest.ApplicationDocuments)
				assert.Equal(t, len(cached.objects), 1)
				assert.Equal(t, cached.declarations.Complete, false)
				assert.Equal(t, len(cached.objects[0].fact.facts.targets), 0)
				assert.Equal(t, len(l.inputVisibility()), 0)
				assert.Equal(t, l.documents.cache[filepath.Join(root, "negative.yaml")].objects != nil, true)
				assert.Equal(t, l.documents.cache[filepath.Join(root, "empty.yaml")].objects != nil, true)
				_, committed, commitErr := requireSelection(t, l, []manifest.NamedResource{owner}, false)
				assert.NoError(t, commitErr)
				assert.Equal(t, committed, true)
				load()
				assert.Equal(t, reads["objects.yaml"].Load(), count+1)
			}
			assert.Equal(t, directories.Load(), listings)
			cached := l.documents.cache[filepath.Join(root, "objects.yaml")]
			assert.Equal(t, cached.coverage, manifest.IncidentalDocuments)
			assert.Equal(t, len(cached.objects), 4)
			supplier := l.CatalogObject(testutil.KustomizationID("apps", "supplier")).(*manifest.Kustomization)
			assert.Equal(t, supplier.PostBuild.Substitute["PREFIX"], "prod-")
			count = reads["objects.yaml"].Load()
			load()
			assert.Equal(t, reads["objects.yaml"].Load(), count)
			assert.Equal(t, directories.Load(), listings)
		})
	}
}

func TestEntryFrontier_RequiredDocumentCoverage(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	var reads, directories atomic.Int64
	files := fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources("objects.yaml"))},
		"objects.yaml": {Data: []byte(
			manifesttest.Manifests(
				manifesttest.Kustomization("apps", "application", "./entry"),
				&sourcev1.GitRepository{
					Name:      "pinned",
					Namespace: "apps",
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example.test/repo",
						Reference: &sourcev1.GitRepositoryRef{Tag: "pin"},
					},
				},
			),
		)},
	}
	input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: parsedReadFS{
		FS: files, reads: map[string]*atomic.Int64{"objects.yaml": &reads}, directories: &directories,
	}}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := New(st)
	l.documents.intent = manifest.RequiredDocuments
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	before := reads.Load()
	match, err := l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
	assert.NoError(t, err)
	assert.Equal(t, match, selection.EntryPossible)
	assert.Equal(t, reads.Load(), before)
	cached := l.documents.cache[filepath.Join(root, "objects.yaml")]
	assert.Equal(t, cached.coverage, manifest.RequiredDocuments)
	assert.Equal(t, len(cached.objects), 2)
	child := l.authoredObject(
		filepath.Join(root, "objects.yaml"),
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      "pinned",
		},
	)
	assert.FatalIf(t, child.Obj == nil, "required source declaration disappeared")
	assert.Equal(t, child.Obj.(*manifest.GitRepository).Reference.Tag, "pin")
}

func TestEntryFrontier_ChangedInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, namespace, values string
		missing, want           bool
	}{
		{name: "inline", namespace: "apps"},
		{name: "reader", namespace: "apps", values: "settings", want: true},
		{name: "different name", namespace: "apps", values: "other"},
		{name: "different namespace", namespace: "other", values: "settings"},
		{name: "missing resource", missing: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{"kustomization.yaml": {Data: []byte(manifesttest.Resources("release.yaml"))}}
			if !tc.missing {
				release := testutil.HelmRelease("app", tc.namespace, "./chart", manifest.BootstrapSourceID)
				release.Spec.Values = manifesttest.JSON(map[string]string{"color": "blue"})
				if tc.values != "" {
					release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: tc.values}}
				}
				files["release.yaml"] = manifesttest.ManifestFile(release)
			}
			input := &store.SourceArtifact{Provider: store.ProviderGenerator, LocalPath: t.TempDir(), FS: files}
			changed := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
			query := selection.EntryFilter{Inputs: []manifest.NamedResource{changed}}
			l := New(store.New())
			match, err := l.EntryFrontier(t.Context(), input, ".", query)
			assert.NoError(t, err)
			want := selection.EntryNoMatch
			if tc.want {
				want = selection.EntryPossible
			}
			assert.Equal(t, match, want)
			match, err = l.EntryFrontier(t.Context(), input, ".", selection.EntryFilter{})
			assert.NoError(t, err)
			assert.Equal(t, match, selection.EntryPossible)
		})
	}
}

func TestEntryFrontier_SourceLifetime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		provider  store.SourceProvider
		filter    selection.EntryFilter
		wantReads int64
	}{
		{name: "mounted", provider: store.ProviderInput, wantReads: 2},
		{name: "generated", provider: store.ProviderGenerator, wantReads: 1, filter: selection.EntryFilter{
			SourceOwner: &manifest.Kustomization{Name: "owner", Namespace: "apps"},
			Inputs:      []manifest.NamedResource{{Kind: manifest.KindExternalArtifact, Namespace: "apps", Name: "target"}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			var reads atomic.Int64
			input := &store.SourceArtifact{Provider: tc.provider, LocalPath: root, FS: parsedReadFS{
				FS: fstest.MapFS{
					"kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
					"object.yaml":        manifesttest.ManifestFile(manifesttest.ConfigMap("", "ordinary", nil)),
				},
				reads: map[string]*atomic.Int64{"object.yaml": &reads},
			}}
			l := New(store.New())
			defer l.Close()
			l.ensureScopes()
			dispatchPair(l, func() {
				match, err := l.EntryFrontier(t.Context(), input, ".", tc.filter)
				assert.ErrorIf(t, err != nil, "entry frontier: %v", err)
				assert.Equal(t, match, selection.EntryNoMatch)
			})
			assert.Equal(t, reads.Swap(0), int64(2))
			for range 2 {
				match, err := l.EntryFrontier(t.Context(), input, ".", tc.filter)
				assert.NoError(t, err)
				assert.Equal(t, match, selection.EntryNoMatch)
				l.refreshSources(input)
			}
			assert.Equal(t, reads.Load(), int64(1))
			replacement := &store.SourceArtifact{Provider: tc.provider, LocalPath: root, FS: fstest.MapFS{
				"kustomization.yaml": {Data: []byte(manifesttest.Resources("object.yaml"))},
				"object.yaml": manifesttest.ManifestFile(
					manifesttest.Kustomization("apps", "applier", "./entry"),
				),
			}}
			match, err := l.EntryFrontier(t.Context(), replacement, ".", tc.filter)
			assert.NoError(t, err)
			assert.Equal(t, match, selection.EntryPossible)
			match, err = l.EntryFrontier(t.Context(), input, ".", tc.filter)
			assert.NoError(t, err)
			assert.Equal(t, match, selection.EntryNoMatch)
			assert.Equal(t, reads.Load(), tc.wantReads)
		})
	}
}

func TestEntryFrontier_FrozenOwnership(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	file := filepath.Join(root, "source.yaml")
	input := &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS: fstest.MapFS{
			"source.yaml": manifesttest.ManifestFile(&sourcev1.OCIRepository{Name: "chart", Namespace: "apps"}),
		},
	}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, input)
	l := New(st)
	l.documents.setSources(map[string]*store.SourceArtifact{root: input})
	owners := []selection.RootOwnerFacts{{Identity: testutil.KustomizationID("apps", "blocked")}}
	l.documents.cache[file] = document{eligible: selection.RootEligible, rootOwners: owners, rootKnown: true}
	l.frozen = true
	replacement := &store.SourceArtifact{
		Provider: store.ProviderAlias, LocalPath: root,
		FS: fstest.MapFS{
			"kustomization.yaml": {Data: []byte(manifesttest.Resources("entry.yaml"))},
			"entry.yaml":         manifesttest.ManifestFile(manifesttest.Kustomization("apps", "entry", "./cluster")),
		},
	}

	match, err := l.EntryFrontier(t.Context(), replacement, ".", selection.EntryFilter{})
	assert.NoError(t, err)
	assert.Equal(t, match, selection.EntryPossible)
	assert.Equal(t, l.documents.artifacts[root], input)
	frozen := l.documents.cache[file]
	assert.Equal(t, frozen.eligible, selection.RootEligible)
	assert.Diff(t, frozen.rootOwners, owners)
}

func TestEnclosingPackages_DeclarationCandidates(t *testing.T) {
	t.Parallel()
	target := testutil.KustomizationID("requested", "")
	matchKind := func(id manifest.NamedResource) bool { return id.Group == target.Group && id.Kind == target.Kind }
	matchGenerator := manifest.NamedResource.CanDeclareGeneratedEntry
	foreignInstance := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: "example.invalid/v1",
				Kind:       "FluxInstance",
				Name:       "cluster",
				Namespace:  "flux-system",
			},
		),
	}
	foreignInstance.Object["spec"] = map[string]any{
		"sync": map[string]any{
			"kind": "GitRepository",
			"url":  "https://example.invalid/repo",
			"ref":  "main",
			"path": "./apps",
		},
	}
	for _, tc := range []struct {
		name, declaration, prefix string
		match                     func(manifest.NamedResource) bool
		want                      []string
	}{
		{
			name: "ordinary declaration in another namespace", match: matchKind, want: []string{"apps"},
			declaration: manifesttest.YAML(manifesttest.Kustomization("different", "app", "./workload")),
		},
		{
			name:        "ordinary declaration without a predicate",
			declaration: manifesttest.YAML(manifesttest.Kustomization("requested", "app", "./workload")),
		},
		{
			name: "opaque ancestor without a predicate", prefix: "install-", want: []string{"apps"},
			declaration: manifesttest.YAML(manifesttest.Kustomization("requested", "app", "./workload")),
		},
		{
			name: "same kind in a different group", match: matchGenerator,
			declaration: manifesttest.YAML(foreignInstance),
		},
		{
			name: "FluxInstance without sync", match: matchGenerator, want: []string{"apps"},
			declaration: manifesttest.YAML(&fluxopv1.FluxInstance{Name: "cluster", Namespace: "flux-system"}),
		},
		{
			name: "FluxInstance with sync", match: matchGenerator, want: []string{"apps"},
			declaration: manifesttest.YAML(&fluxopv1.FluxInstance{Name: "cluster", Namespace: "flux-system", Spec: fluxopv1.FluxInstanceSpec{Sync: &fluxopv1.Sync{Kind: sourcev1.GitRepositoryKind, URL: "https://example.invalid/repo", Ref: "main", Path: "./apps"}}}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &store.SourceArtifact{LocalPath: t.TempDir(), FS: fstest.MapFS{
				"apps/kustomization.yaml": {
					Data: []byte(
						manifesttest.YAML(
							types.Kustomization{Resources: []string{"candidate.yaml", "entry"}, NamePrefix: tc.prefix},
						),
					),
				},
				"apps/candidate.yaml":           {Data: []byte(tc.declaration)},
				"apps/entry/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
				"apps/entry/cm.yaml":            manifesttest.ManifestFile(manifesttest.ConfigMap("", "entry", nil)),
			}}
			l := New(store.New())
			got, err := l.EnclosingPackages(t.Context(), input, "apps/entry", tc.match)
			assert.NoError(t, err)
			assert.Diff(t, got, tc.want)
		})
	}
}

func TestEnclosingApplications_ResourceMembership(t *testing.T) {
	t.Parallel()
	const definition = "clusters/app"
	const entry = definition + "/leaf"
	reference := manifesttest.GitSource("", "example")
	for _, tc := range []struct {
		name          string
		extra         map[string]string
		paths         []string
		requiresBuild bool
	}{
		{
			name: "listed reach",
			extra: map[string]string{
				"kustomization.yaml":                     manifesttest.Resources("clusters/app", "clusters/management"),
				"clusters/management/kustomization.yaml": manifesttest.Resources("../app/listed.yaml"),
			},
			paths: []string{"."},
		},
		{
			name: "configuration changes the enclosing recipe",
			extra: map[string]string{
				"kustomization.yaml":                            manifesttest.Resources("clusters/app", "clusters/management"),
				"clusters/management/kustomization.yaml":        manifesttest.Resources("../app/listed.yaml", "config"),
				"clusters/management/config/kustomization.yaml": manifesttest.Resources() + manifesttest.YAML(types.Kustomization{Configurations: []string{"config.yaml"}}),
			},
			paths:         []string{"."},
			requiresBuild: true,
		},
		{
			name: "separate enclosing build contexts for one resource",
			extra: map[string]string{
				"clusters/first/kustomization.yaml":  manifesttest.Resources("../app/listed.yaml"),
				"clusters/second/kustomization.yaml": manifesttest.Resources("../app/listed.yaml"),
			},
			paths: []string{"clusters/first", "clusters/second"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := fstest.MapFS{
				definition + "/kustomization.yaml": {Data: []byte(manifesttest.Resources("leaf/release.yaml"))},
				definition + "/listed.yaml": {
					Data: []byte(
						manifesttest.YAML(
							manifesttest.KustomizationFrom("flux-system", "listed", "./"+definition, reference),
						),
					),
				},
				definition + "/unlisted.yaml": {
					Data: []byte(
						manifesttest.YAML(
							manifesttest.KustomizationFrom("flux-system", "unlisted", "./"+definition, reference),
						),
					),
				},
				entry + "/release.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "leaf", nil)),
			}
			for name, body := range tc.extra {
				files[name] = &fstest.MapFile{Data: []byte(body)}
			}
			input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files}
			l := New(store.New())
			standalone, recipes, err := l.ApplicationPackages(t.Context(), input, ApplicationPackageScope{
				Root: ".", Exclude: entry, IncludeStandalone: true,
			})
			assert.NoError(t, err)
			assert.Equal(t, len(standalone), 0)
			assert.FatalIf(t, len(recipes) != len(tc.paths), "enclosing recipes = %v", recipes)
			for i, pkg := range recipes {
				assert.Equal(t, pkg.Path, tc.paths[i])
				assert.Equal(t, pkg.RequiresBuild, tc.requiresBuild)
				assert.FatalIf(t, len(pkg.Owners) != 1, "enclosing applications = %v", pkg.Owners)
				assert.Equal(t, pkg.Owners[0].Obj.Named(), testutil.KustomizationID("flux-system", "listed"))
			}
		})
	}
	t.Run("one occurrence does not cover the whole file", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"kustomization.yaml": {Data: []byte(manifesttest.Resources("owners.yaml"))},
			"owners.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("apps", "first", "./entry"),
				manifesttest.Kustomization("apps", "second", "./other"),
			),
		}}
		l := New(store.New())
		l.documents.setSources(map[string]*store.SourceArtifact{root: input})
		second := testutil.KustomizationID("apps", "second")
		child, err := l.OccurrenceObject(t.Context(), &selection.OccurrenceFacts{
			Declaration: selection.OccurrenceID{Source: root, File: "owners.yaml", Document: 1},
			Identity:    second, Authored: second,
		}, input)
		assert.NoError(t, err)
		assert.FatalIf(t, child.Obj == nil || child.Obj.Named() != second, "selected owner = %v", child.Obj)

		_, packages, err := l.ApplicationPackages(t.Context(), input, ApplicationPackageScope{Root: "."})
		assert.NoError(t, err)
		assert.FatalIf(t, len(packages) != 1 || len(packages[0].Owners) != 2, "packages = %v", packages)
		assert.Equal(t, packages[0].Owners[0].Obj.Named(), testutil.KustomizationID("apps", "first"))
		assert.Equal(t, packages[0].Owners[1].Obj.Named(), second)
	})
	t.Run("reuse only complete owners from the same source", func(t *testing.T) {
		t.Parallel()
		var reads atomic.Int64
		root := t.TempDir()
		files := fstest.MapFS{
			"kustomization.yaml": {Data: []byte(manifesttest.Resources("owners.yaml"))},
			"owners.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("apps", "listed", "./entry"),
				manifesttest.Kustomization("apps", "${NAME}", "./entry"),
				manifesttest.List(manifesttest.Kustomization("apps", "nested", "./entry")),
			),
		}
		input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: parsedReadFS{
			FS: files, reads: map[string]*atomic.Int64{"owners.yaml": &reads},
		}}
		st := store.New()
		st.SetArtifact(manifest.BootstrapSourceID, input)
		l := New(st)
		l.SourceRoot = root
		configureSelection(t, l, selection.Request{Changed: true})
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)

		owner := func(input *store.SourceArtifact) manifest.NamedResource {
			t.Helper()
			_, packages, err := l.ApplicationPackages(t.Context(), input, ApplicationPackageScope{Root: "."})
			assert.NoError(t, err)
			assert.FatalIf(t, len(packages) != 1 || len(packages[0].Owners) != 1, "packages = %v", packages)
			return packages[0].Owners[0].Obj.Named()
		}
		before := reads.Load()
		assert.Equal(t, owner(input), testutil.KustomizationID("apps", "listed"))
		assert.Equal(t, reads.Load(), before)
		replacement := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: fstest.MapFS{
			"kustomization.yaml": files["kustomization.yaml"],
			"owners.yaml": manifesttest.ManifestFile(
				manifesttest.Kustomization("apps", "replacement", "./entry"),
			),
		}}
		assert.Equal(t, owner(replacement), testutil.KustomizationID("apps", "replacement"))
	})
	t.Run("standalone declarations only when requested", func(t *testing.T) {
		t.Parallel()
		files := &declarationReadFS{FS: fstest.MapFS{
			"standalone.yaml": {
				Data: []byte(
					manifesttest.YAML(
						manifesttest.KustomizationFrom("flux-system", "standalone", "./"+definition, reference),
					),
				),
			},
		}}
		input := &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files}
		scope := ApplicationPackageScope{Root: ".", Exclude: entry, IncludeStandalone: true}
		l := New(store.New())
		children, _, err := l.ApplicationPackages(t.Context(), input, scope)
		assert.NoError(t, err)
		assert.FatalIf(t, len(children) != 1, "standalone applications = %v", children)
		assert.Equal(t, children[0].Obj.Named(), testutil.KustomizationID("flux-system", "standalone"))

		lookupReads := files.opens.Swap(0)
		scope.IncludeStandalone = false
		children, _, err = l.ApplicationPackages(t.Context(), input, scope)
		assert.NoError(t, err)
		assert.Equal(t, len(children), 0)
		assert.Equal(t, files.opens.Load() < lookupReads, true)
	})
}
