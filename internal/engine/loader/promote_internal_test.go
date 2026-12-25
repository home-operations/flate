package loader

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"sigs.k8s.io/kustomize/kyaml/filesys"

	"github.com/home-operations/flate/internal/engine/change"
	internalkustomize "github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func builtObjectsForTest(t *testing.T, data string) []store.Child {
	t.Helper()
	docs, err := manifest.DecodeDocs(strings.NewReader(data), manifest.RequiredDocuments)
	assert.NoError(t, err)
	objects := make([]store.Child, 0, len(docs))
	for _, doc := range docs {
		child, outcome, _ := Prepare(doc, manifest.ParseDocOptions{})
		assert.NoError(t, outcome.Err)
		if child.Obj != nil {
			objects = append(objects, child)
		} else {
			manifest.ReleaseDoc(outcome.Document)
		}
	}
	return objects
}

//nolint:paralleltest // Kustomize builds write process-global OpenAPI data.
func TestRegisterBuilt_TransformedEvidence(t *testing.T) {
	root := t.TempDir()
	for file, data := range map[string]string{
		"entry/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Resources: []string{"bundle.yaml", "selected.yaml"}, Namespace: "apps", NameSuffix: "-dev", Patches: []types.Patch{{Path: "version.yaml"}, {Target: &types.Selector{Kind: fluxopv1.ResourceSetKind, Name: "selected"}, Patch: manifesttest.JSONPatch("replace", "/spec/dependsOn/0/apiVersion", "v1")}}, ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", FileSources: []string{"value.txt"}}}}),
		"entry/bundle.yaml":                    manifesttest.Manifests(&helmv2.HelmRelease{Name: "podinfo", UID: "built-release", Spec: helmv2.HelmReleaseSpec{Interval: metav1.Duration{Duration: time.Hour}, Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "podinfo", Version: "1.0.0", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.HelmRepositoryKind, Name: "charts"}}}, DependsOn: []fluxmeta.DependencyReference{{Name: "dependency"}}, ValuesFrom: []fluxmeta.ValuesReference{{Kind: "ConfigMap", Name: "values"}, {Kind: "Secret", Name: "credentials", Optional: true}}}}, manifesttest.ConfigMap("", "settings", map[string]string{"mode": "base"}), manifesttest.GitRepository("", "source", "https://example.test/source.git"), &metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Widget", Name: "foreign"}),
		"entry/version.yaml":                   manifesttest.YAML(&helmv2.HelmRelease{Name: "podinfo", Spec: helmv2.HelmReleaseSpec{Chart: &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Version: "2.0.0"}}}}),
		"entry/selected.yaml":                  manifesttest.YAML(&fluxopv1.ResourceSet{Name: "selected", Spec: fluxopv1.ResourceSetSpec{DependsOn: []fluxopv1.Dependency{{APIVersion: "bad/group/version", Kind: "ConfigMap", Name: "settings-dev", Namespace: "apps"}}}}),
		"entry/independent/invalid.yaml":       manifesttest.YAML(&fluxopv1.ResourceSet{Name: "independent", Spec: fluxopv1.ResourceSetSpec{DependsOn: []fluxopv1.Dependency{{APIVersion: "bad/group/version", Kind: "ConfigMap", Name: "missing"}}}}),
		"entry/value.txt":                      "fixture",
		"entry/independent/kustomization.yaml": manifesttest.Resources("separate.yaml", "invalid.yaml"),
		"entry/independent/separate.yaml":      manifesttest.YAML(manifesttest.ConfigMap("apps", "separate", nil)),
	} {
		testutil.WriteFile(t, root, file, data)
	}
	entry := filepath.Join(root, "entry")
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	for _, dir := range []string{entry, filepath.Join(entry, "independent")} {
		{
			_, err := l.Load(t.Context(), dir, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
	}
	selectedFile := "entry/selected.yaml"
	independentFile := "entry/independent/invalid.yaml"
	for _, file := range []string{selectedFile, independentFile} {
		{
			err := retainedErrorsForTest(l)[file]
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "raw error for %s = %v, want ErrInput", file, err)
		}
	}
	independentError := retainedErrorsForTest(l)[independentFile]
	selected := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain,
		Kind:  manifest.KindResourceSet,
		Name:  "selected",
	}
	{
		_, exists := l.Index.Lookup(selected)
		assert.FatalIf(t, exists, "%s", "invalid selected resource produced a raw record")
	}
	rawSource := manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Name: "source"}
	st.AddObject(candidateForTest(t, l, rawSource))
	internalkustomize.BuildMutex.Lock()
	result, err := internalkustomize.Build(filesys.MakeFsOnDisk(), entry, false)
	internalkustomize.BuildMutex.Unlock()
	assert.NoError(t, err)
	data, err := result.AsYaml()
	assert.NoError(t, err)
	docs := builtObjectsForTest(t, string(data))
	_, _, registrationErr := l.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(
			l,
			&BuiltInput{
				Root:   entry,
				Source: manifest.BootstrapSourceID,
				Owner:  testutil.KustomizationID("apps", "entry"),
			},
		),
		docs,
	)
	assert.NoError(t, registrationErr)
	{
		err := retainedErrorsForTest(l)[selectedFile]
		assert.FatalIf(t, err != nil, "selected raw error survived successful built registration: %v", err)
	}
	assert.FatalIf(
		t,
		!errors.Is(retainedErrorsForTest(l)[independentFile], independentError),
		"%s",
		"successful built registration replaced an unselected raw error",
	)
	assert.FatalIf(t, st.GetObject(rawSource) != nil, "%s", "selected raw source survived built registration")
	separate := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "separate"}
	{
		_, exists := l.Index.Lookup(separate)
		assert.FatalIf(t, !exists, "%s", "independently loaded evidence under the entry prefix was removed")
	}
	{
		acquired, err := Promote(t.Context(), st, docs[0].Obj.Named(), PromoteOptions{Documents: docs})
		assert.NoError(t, err)
		for i := range acquired {
			child := &acquired[i]
			record, known := l.Index.Lookup(child.Obj.Named())
			assert.Equal(t, known, true)
			assert.Equal(t, record.Parent, testutil.KustomizationID("apps", "entry"))
			st.AddObject(child.Obj, child.Doc)
		}
		assert.FatalIf(t, len(acquired) != len(docs) || st.GetObject(docs[0].Obj.Named()) == nil,
			"%s", "built promotion failed")
	}
	selected.Namespace, selected.Name = "apps", "selected-dev"
	rs, ok := st.GetObject(selected).(*manifest.ResourceSet)
	assert.FatalIf(
		t,
		!ok || len(rs.DependsOn) != 1 || rs.DependsOn[0].APIVersion != "v1",
		"corrected built ResourceSet unavailable: %+v",
		rs,
	)
	for range 2 {
		assert.NoError(t, l.Admit(t.Context(), root))
	}
	extra := &manifest.GitRepository{Name: "external", Namespace: "apps"}
	st.AddObject(extra)
	view := filepath.Join(root, "source-view")
	st.SetArtifact(extra.Named(), &store.SourceArtifact{LocalPath: view, FS: fstest.MapFS{
		"extra.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "extra", nil)),
		"collision.yaml": manifesttest.ManifestFile(
			&helmv2.HelmRelease{
				Name:      "podinfo-dev",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart:   "podinfo",
							Version: "0.0.0",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind: sourcev1.HelmRepositoryKind,
								Name: "charts",
							},
						},
					},
				},
			},
		),
	}})
	{
		_, err := l.Load(t.Context(), view, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	assert.FatalIf(
		t,
		len(l.documents.cache[filepath.Join(view, "collision.yaml")].objects) != 1,
		"%s",
		"colliding source document was not loaded",
	)
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	assert.FatalIf(t, retainedErrorsForTest(l)[selectedFile] != nil ||
		!errors.Is(retainedErrorsForTest(l)[independentFile], independentError),
		"admission and finalization changed replacement errors: %v", retainedErrorsForTest(l))

	admitForTest(st, root)
	for _, dir := range []string{entry, filepath.Join(entry, "independent")} {
		{
			_, err := l.Load(t.Context(), dir, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
	}
	independentError = retainedErrorsForTest(l)[independentFile]
	assert.FatalIf(
		t,
		!errors.Is(independentError, manifest.ErrInput),
		"reloaded independent raw error = %v, want ErrInput",
		independentError,
	)
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	assert.FatalIf(t, retainedErrorsForTest(l)[selectedFile] != nil ||
		!errors.Is(retainedErrorsForTest(l)[independentFile], independentError),
		"remount and finalization changed replacement errors: %v", retainedErrorsForTest(l))

	testRegisterBuiltTransformedEvidenceCompletion(
		t,
		&testRegisterBuiltTransformedEvidenceCompletionState{
			st:           &st,
			l:            &l,
			selectedFile: &selectedFile,
			data:         &data,
			docs:         &docs,
		},
	)
}

func TestRegisterBuilt_SharedInputs(t *testing.T) {
	t.Parallel()
	t.Run("typed", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources:          []string{"release.yaml"},
					ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", FileSources: []string{"value.txt"}}},
				},
			),
		)
		retained := testutil.HelmRelease(
			"retained",
			"apps",
			"demo",
			manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "charts"},
		)
		retained.Spec.Interval.Duration = 0
		release := manifesttest.YAML(retained)
		testutil.WriteFile(t, root, "release.yaml", release)
		testutil.WriteFile(t, root, "value.txt", "input")
		st := store.New()
		admitForTest(st, root)
		l := New(st)
		l.SourceRoot = root
		{
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
		docs := builtObjectsForTest(
			t,
			release+"---\n"+manifesttest.YAML(
				manifesttest.ConfigMap("apps", "generated-hash", map[string]string{"value.txt": "input"}),
			),
		)
		_, _, registrationErr := l.RegisterBuilt(t.Context(),
			supportedBuiltInputForTest(l, &BuiltInput{
				Root:   root,
				Source: manifest.BootstrapSourceID,
				Owner:  testutil.KustomizationID("apps", "entry"),
			}),
			docs,
		)
		assert.NoError(t, registrationErr)
		hr, _ := l.Index.Lookup(docs[0].Obj.Named())
		generated, _ := l.Index.Lookup(docs[1].Obj.Named())
		assert.Equal(t, hr.File, "release.yaml")
		assert.Diff(t, hr.Inputs, []string{"kustomization.yaml", "value.txt"})
		assert.Equal(t, generated.File, "kustomization.yaml")
		assert.Diff(t, generated.Inputs, []string{"kustomization.yaml", "release.yaml", "value.txt"})
		_, _, registrationErr2 := l.RegisterBuilt(t.Context(),
			supportedBuiltInputForTest(l, &BuiltInput{
				Root: root, Source: manifest.BootstrapSourceID,
				Owner: testutil.KustomizationID("apps", "entry"),
			}),
			docs,
		)
		assert.NoError(t, registrationErr2)
		generated, _ = l.Index.Lookup(docs[1].Obj.Named())
		assert.Diff(t, generated.Inputs, []string{"kustomization.yaml", "release.yaml", "value.txt"})
		assert.Diff(
			t,
			hr.Refs,
			[]manifest.NamedResource{
				{Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "apps-retained"},
				{Group: manifest.SourceDomain, Kind: manifest.KindHelmRepository, Namespace: "apps", Name: "charts"},
			},
		)
	})
	for _, tc := range []struct {
		name   string
		value  string
		file   string
		inputs []string
	}{
		{"raw equal content", "app", "generator.yaml", []string{"kustomization.yaml", "value.txt"}},
		{"raw changed nested content", "other", "kustomization.yaml", []string{"generator.yaml", "kustomization.yaml", "value.txt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(
				t,
				root,
				"kustomization.yaml",
				manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"generator.yaml"},
						ConfigMapGenerator: []types.ConfigMapArgs{
							{Name: "generated", FileSources: []string{"value.txt"}},
						},
					},
				),
			)
			generator := &watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec:      watcherv1.ArtifactGeneratorSpec{OutputArtifacts: []watcherv1.OutputArtifact{{Name: "app"}}},
			}
			testutil.WriteFile(t, root, "generator.yaml", manifesttest.YAML(generator))
			testutil.WriteFile(t, root, "value.txt", "input")
			st := store.New()
			admitForTest(st, root)
			l := New(st)
			l.SourceRoot = root
			{
				_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
				assert.NoError(t, err)
			}
			generator.Spec.OutputArtifacts[0].Name = tc.value
			docs := builtObjectsForTest(t, manifesttest.YAML(generator))
			raw := docs[0].Obj.(*manifest.RawObject)
			_, _, registrationErr3 := l.RegisterBuilt(t.Context(),
				supportedBuiltInputForTest(l, &BuiltInput{
					Root:   root,
					Source: manifest.BootstrapSourceID,
					Owner:  testutil.KustomizationID("apps", "entry"),
				}),
				docs,
			)
			assert.NoError(t, registrationErr3)
			record, ok := l.Index.Lookup(raw.Named())
			assert.Equal(t, ok, true)
			assert.Equal(t, record.File, tc.file)
			assert.Diff(t, record.Inputs, tc.inputs)
		})
	}
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("mapping_failed=%t", failed), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			generator := &watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec:      watcherv1.ArtifactGeneratorSpec{OutputArtifacts: []watcherv1.OutputArtifact{{Name: "app"}}},
			}
			st := store.New()
			input := &store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: root,
				LocalRoot: root,
				FS: fstest.MapFS{
					"generator.yaml": manifesttest.ManifestFile(generator),
					"value.txt":      {Data: []byte("unchanged")},
				},
			}
			st.SetArtifact(manifest.BootstrapSourceID, input)
			l := New(st)
			l.SourceRoot = root
			_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			current := *input
			if failed {
				current.Provider, current.LocalRoot = store.ProviderAlias, "relative"
			}
			l.Options.Changes, err = change.Detect(t.Context(), input, &current, change.DetectConfig{})
			assert.NoError(t, err)
			st.SetArtifact(manifest.BootstrapSourceID, &current)
			l.documents.compact = true
			assert.Equal(t, l.SourceFacts(manifest.BootstrapSourceID, nil).Paired, true)
			generator.Spec.OutputArtifacts[0].Name = "other"
			docs := builtObjectsForTest(t, manifesttest.YAML(generator))
			record, _ := l.builtRecord(
				&BuiltInput{Root: root, Source: manifest.BootstrapSourceID},
				docs[0].Obj,
				&builtInputs{
					inputs: []string{"generator.yaml", "value.txt"},
					shared: []string{"value.txt"},
				},
				"kustomization.yaml",
			)
			want := "generator.yaml"
			if failed {
				want = "kustomization.yaml"
			}
			assert.Equal(t, record.File, want)
			if !failed {
				assert.Diff(t, record.Inputs, []string{"value.txt"})
			}
		})
	}
}

func TestRegisterBuilt_RemoteGenerator(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "remote", EnvSources: []string{"https://example.test/input.env"}},
				},
			},
		),
	)
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	{
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	docs := []store.Child{
		{Obj: &manifest.ConfigMap{Name: "remote-with-hash", Data: map[string]any{"VALUE": "fetched"}}},
	}
	_, _, registrationErr := l.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(
			l,
			&BuiltInput{
				Root:   root,
				Source: manifest.BootstrapSourceID,
				Owner:  testutil.KustomizationID("apps", "entry"),
			},
		),
		docs,
	)
	assert.NoError(t, registrationErr)
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.FatalIf(t, err != nil, "finalization fetched an already built remote generator: %v", err)
	}
	{
		_, exists := l.Index.Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "remote"})
		assert.FatalIf(t, exists, "%s", "raw remote generator declaration was indexed")
	}
	record, _ := l.Index.Lookup(docs[0].Obj.Named())
	assert.Diff(t, record.Inputs, []string{"kustomization.yaml"})
	assert.Equal(t, len(l.Index.Readers), 0)
}

//nolint:paralleltest // Kustomize builds write process-global OpenAPI data.
func TestRegisterBuilt_DeletedInvalidResource(t *testing.T) {
	root := t.TempDir()
	remove := manifesttest.Document(&fluxopv1.ResourceSet{Name: "selected"})
	remove["$patch"] = "delete"
	for file, data := range map[string]string{
		"kustomization.yaml": manifesttest.YAML(types.Kustomization{Resources: []string{"selected.yaml", "retained.yaml"}, Patches: []types.Patch{{Patch: manifesttest.YAML(remove)}}}),
		"selected.yaml":      manifesttest.YAML(&fluxopv1.ResourceSet{Name: "selected", Spec: fluxopv1.ResourceSetSpec{DependsOn: []fluxopv1.Dependency{{APIVersion: "bad/group/version", Kind: "ConfigMap", Name: "retained"}}}}),
		"retained.yaml":      manifesttest.YAML(manifesttest.ConfigMap("", "retained", nil)),
	} {
		testutil.WriteFile(t, root, file, data)
	}
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	{
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	selectedFile := filepath.ToSlash(filepath.Join(root, "selected.yaml"))
	{
		err := retainedErrorsForTest(l)[selectedFile]
		assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "absolute raw error = %v, want ErrInput", err)
	}
	selected := manifest.NamedResource{
		Group: manifest.FluxOperatorDomain,
		Kind:  manifest.KindResourceSet,
		Name:  "selected",
	}
	{
		_, exists := l.Index.Lookup(selected)
		assert.FatalIf(t, exists, "%s", "invalid selected resource produced a raw record")
	}
	internalkustomize.BuildMutex.Lock()
	result, err := internalkustomize.Build(filesys.MakeFsOnDisk(), root, false)
	internalkustomize.BuildMutex.Unlock()
	assert.NoError(t, err)
	data, err := result.AsYaml()
	assert.NoError(t, err)
	docs := builtObjectsForTest(t, string(data))
	assert.FatalIf(t, len(docs) != 1 ||
		docs[0].Obj.Named() != (manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "retained"}), "deletion patch did not leave only the retained ConfigMap: %v", docs)
	_, _, registrationErr := l.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(
			l,
			&BuiltInput{
				Root:   root,
				Source: manifest.BootstrapSourceID,
				Owner:  testutil.KustomizationID("apps", "entry"),
			},
		),
		docs,
	)
	assert.NoError(t, registrationErr)
	{
		err := retainedErrorsForTest(l)[selectedFile]
		assert.FatalIf(t, err != nil, "deleted resource raw error survived successful built registration: %v", err)
	}
	{
		promoted, err := promoteForTest(t.Context(), t,
			st,
			docs[0].Obj.Named(),
			PromoteOptions{Documents: docs},
		)
		assert.FatalIf(t, err != nil ||
			!promoted, "%s", "retained built promotion failed")
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	assert.FatalIf(t, len(retainedErrorsForTest(l)) != 0,
		"deleted resource raw errors resurrected: %v", retainedErrorsForTest(l))

	{
		_, exists := l.Index.Lookup(selected)
		assert.FatalIf(t, exists || st.GetObject(selected) != nil, "%s", "deleted raw resource resurrected")
	}
}

func TestRegisterBuilt_StandaloneRoots(t *testing.T) {
	t.Parallel()
	t.Run(
		"inactive package batch",
		func(t *testing.T) { t.Parallel(); testRegisterBuiltStandaloneRootsInactivePackageBatch(t) },
	)

	root := t.TempDir()
	for file, body := range map[string]string{
		"kustomization.yaml":                   manifesttest.Resources("entry"),
		"entry/kustomization.yaml":             manifesttest.YAML(types.Kustomization{Resources: []string{"../shared"}, Generators: []string{"../configuration"}}),
		"entry/independent/kustomization.yaml": manifesttest.Resources(),
		"shared/kustomization.yaml":            manifesttest.Resources("cm.yaml"),
		"shared/cm.yaml":                       manifesttest.YAML(manifesttest.ConfigMap("", "shared", nil)),
		"configuration/kustomization.yaml":     manifesttest.Resources(),
		"component/kustomization.yaml":         manifesttest.YAML(types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}),
	} {
		testutil.WriteFile(t, root, file, body)
	}
	st := store.New()
	admitForTest(st, root)
	l := New(st)
	l.SourceRoot = root
	entry := filepath.Join(root, "entry")
	{
		_, err := l.Load(t.Context(), entry, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	for _, dir := range []string{"entry/independent", "component", "configuration"} {
		{
			_, err := l.Load(t.Context(), filepath.Join(root, dir), manifest.NamedResource{}, nil)
			assert.NoError(t, err)
		}
	}
	_, _, registrationErr := l.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(
			l,
			&BuiltInput{
				Root:   entry,
				Source: manifest.BootstrapSourceID,
				Owner:  testutil.KustomizationID("apps", "entry"),
			},
		),
		nil,
	)
	assert.NoError(t, registrationErr)
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "shared"}
	{
		_, ok := l.Index.Lookup(id)
		assert.FatalIf(t, ok || l.PromotionDocuments(id) != nil, "%s", "empty output retained raw resource evidence")
	}
	independent := filepath.Join(root, "entry", "independent")
	independentOwner := testutil.KustomizationID("apps", "independent")
	_, _, registrationErr2 := l.RegisterBuilt(t.Context(),
		supportedBuiltInputForTest(l, &BuiltInput{
			Root:   independent,
			Source: manifest.BootstrapSourceID,
			Owner:  independentOwner,
		}),
		nil,
	)
	assert.NoError(t, registrationErr2)
	var reads store.ReadSet
	reads.Init(st, manifest.NamedResource{}, nil)
	t.Cleanup(reads.Retire)
	_, entryBuilt := l.BuiltChildren(entry, testutil.KustomizationID("apps", "entry"), &reads)
	_, independentBuilt := l.BuiltChildren(independent, independentOwner, &reads)
	assert.FatalIf(t, !entryBuilt || !independentBuilt, "%s", "empty builds did not retain completion evidence")
	for _, tc := range []struct {
		name, ownerPath string
		reader, scanned bool
		eligible        bool
	}{
		{name: "nested owner", ownerPath: "./entry/nested", eligible: true},
		{name: "nested reader", ownerPath: "./entry/nested", reader: true, eligible: true},
		{name: "same root owner", ownerPath: "./entry"},
		{name: "ancestor owner", ownerPath: "."},
		{name: "scanned nested owner", ownerPath: "./entry/nested", scanned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRegisterBuiltStandaloneRootsCase(t, &tc)
		},
		)
	}
}

func TestPromote_ContentOnlyBinding(t *testing.T) {
	t.Parallel()
	st := store.New()
	source := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "source",
	}
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	artifact := &store.SourceArtifact{
		Key:       "source",
		Content:   "generation",
		LocalPath: "/input",
		FS: fstest.MapFS{
			"settings.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("apps", "settings", map[string]string{"value": "selected"}),
			),
		},
	}
	st.SetArtifact(source, artifact)
	var reads store.ReadSet
	reads.Init(st, testutil.KustomizationID("apps", "reader"), nil)
	defer reads.Close()
	{
		promoted, err := promoteForTest(t.Context(), t,
			st,
			id,
			PromoteOptions{
				Record: manifest.Production{Source: source, Path: "/input/settings.yaml"},
				Reads:  &reads,
			},
		)
		assert.FatalIf(t, err != nil ||
			!promoted, "%s", "source document was not promoted")
	}
	var consumer store.ReadSet
	consumer.Init(st, testutil.KustomizationID("apps", "consumer"), nil)
	defer consumer.Close()
	consumer.GetObject(id)
	next := *artifact
	next.Revision = "next"
	next.Metadata = map[string]string{"org.opencontainers.image.revision": "next"}
	st.SetArtifact(source, &next)
	assert.FatalIf(
		t,
		!reads.Valid() || !consumer.Valid() || st.GetObject(id) == nil,
		"%s",
		"metadata invalidated the promoted content binding",
	)
	replacement := next
	replacement.Content = "replacement"
	st.SetArtifact(source, &replacement)
	assert.FatalIf(
		t,
		reads.Valid() || consumer.Valid() || st.GetObject(id) != nil,
		"%s",
		"replacement retained a stale promoted document",
	)
}

type testRegisterBuiltTransformedEvidenceCompletionState struct {
	st           **store.Store
	l            **Loader
	selectedFile *string
	data         *[]byte
	docs         *[]store.Child
}

func testRegisterBuiltTransformedEvidenceCompletion(
	t *testing.T,
	scope *testRegisterBuiltTransformedEvidenceCompletionState,
) {
	t.Helper()
	var generated manifest.NamedResource
	for i := range *scope.docs {
		child := &(*scope.docs)[i]
		obj := child.Obj
		id := obj.Named()
		record, exists := (*scope.l).Index.Lookup(id)
		assert.FatalIf(t, !exists || record.Path != "" || record.Authored != (manifest.NamedResource{}) ||
			record.File != "entry/kustomization.yaml", "built record %s lost authoritative evidence: %+v", id, record)
		assert.ErrorIf(
			t,
			(*scope.st).GetObject(id) != obj || candidateForTest(t, (*scope.l), id) != obj ||
				selection.Root(
					rootAtForTest((*scope.l), (*scope.l).IndexedObject(id, (*scope.l).Index.Records[id]).Obj, ""),
				).Admitted,
			"built identity %s did not survive admission and source mounts",
			id,
		)
		for _, file := range []string{"entry/kustomization.yaml", "entry/bundle.yaml", "entry/version.yaml", "entry/value.txt", (*scope.selectedFile)} {
			assert.ErrorIf(t, !slices.Contains(record.Inputs, file), "%s does not retain built input %s", id, file)
			assert.ErrorIf(
				t,
				slices.ContainsFunc(
					(*scope.l).Index.Readers[file],
					func(r manifest.FileReader) bool { return r.Reader == id },
				),
				"package input %s made %s a render owner",
				file,
				id,
			)
		}
		if strings.HasPrefix(id.Name, "generated-dev-") {
			generated = id
		}
		for i := range record.Productions {
			production := record.Productions[i]
			assert.ErrorIf(
				t,
				production.Path != "",
				"built %s advertises a raw lazy production: %+v",
				id,
				production,
			)
		}
	}
	assert.FatalIf(t, generated.Name == "",
		"upstream generated hash missing from built output: %s", bytes.TrimSpace((*scope.data)))

	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for id, record := range (*scope.l).Index.Files() {
		assert.ErrorIf(
			t,
			record.File == "entry/bundle.yaml" || id.Name == "generated" || id.Name == "generated-dev",
			"raw selected identity resurrected: %s %+v",
			id,
			record,
		)
	}
	hrID := testutil.HelmReleaseID("apps", "podinfo-dev")
	hr := (*scope.st).GetObject(hrID).(*manifest.HelmRelease)
	assert.Equal(t, hr.Chart.Version, "2.0.0")
	_, document, emission := (*scope.st).GetEmission(hrID)
	emission.Finish()
	assert.Equal(t, document["metadata"].(map[string]any)["uid"], any("built-release"))
	spec := document["spec"].(map[string]any)
	assert.Equal(t, spec["chart"].(map[string]any)["spec"].(map[string]any)["version"], any("2.0.0"))
	record, _ := (*scope.l).Index.Lookup(hrID)
	assert.Diff(t, record.Refs, []manifest.NamedResource{
		{Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "apps-podinfo-dev"},
		{Group: manifest.SourceDomain, Kind: manifest.KindHelmRepository, Namespace: "apps", Name: "charts"},
		{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "values"},
		{Kind: manifest.KindSecret, Namespace: "apps", Name: "credentials"},
	})
	var sources []store.Child
	for source, err := range (*scope.l).Sources(t.Context()) {
		assert.NoError(t, err)
		sources = append(sources, source)
	}
	assert.FatalIf(t, !slices.ContainsFunc(
		sources,
		func(child store.Child) bool { return child.Obj.Named().Name == "source-dev" && child.Doc != nil },
	), "%s", "built source is unavailable to discovery")
}

func supportedBuiltInputForTest(l *Loader, input *BuiltInput) BuiltInput {
	input.PrepareDocuments = func(parent manifest.BaseManifest, docs []manifest.DocOccurrence) {
		parent.EmissionPolicy().Stamp(docs)
	}
	input.Support = new(store.ReadSet)
	input.Support.Init(l.Store, input.Owner, nil)
	input.Support.GetDeclaration(input.Owner)
	input.Support.GetArtifact(input.Source, store.ArtifactContent)
	return *input
}
