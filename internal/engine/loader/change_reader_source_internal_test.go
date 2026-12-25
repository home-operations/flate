package loader

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"testing/fstest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func optionalSupplierPair(
	tb testing.TB,
	namespace string,
) (*change.Set, [2]*store.Store, [2]string, *manifest.GitRepository) {
	tb.Helper()
	var stores [2]*store.Store
	var roots [2]string
	var indexes [2]*manifest.DiscoveryIndex
	source := &manifest.GitRepository{Name: "supplier", Namespace: "infra"}
	for side := range stores {
		root := tb.TempDir()
		roots[side] = root
		st := store.New()
		stores[side] = st
		st.AddObject(source)
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: fstest.MapFS{
				"flux/consumer.yaml":      {Data: []byte("unchanged consumer")},
				"apps/kustomization.yaml": {Data: []byte(manifesttest.Resources("output.yaml"))},
				"apps/output.yaml":        {Data: []byte("unchanged output")},
			}},
		)
		files := fstest.MapFS{"inputs/kustomization.yaml": {Data: []byte(manifesttest.Resources())}}
		if side == 0 {
			files["inputs/kustomization.yaml"].Data = []byte(manifesttest.Resources("optional.yaml"))
			files["inputs/optional.yaml"] = &fstest.MapFile{
				Data: []byte(
					manifesttest.YAML(
						manifesttest.ConfigMap(namespace, "optional", map[string]string{"VALUE": "available"}),
					),
				),
			}
		}
		st.SetArtifact(
			source.Named(),
			&store.SourceArtifact{
				LocalPath: filepath.Join(root, ".supplier"),
				LocalRoot: root,
				Key:       strconv.Itoa(side),
				Content:   strconv.Itoa(side),
				FS:        files,
			},
		)
		observation := manifest.InputVisibility{Source: source.Named(), Root: "inputs", Complete: true}
		if side == 0 {
			observation.Inputs = map[manifest.NamedResource][]string{
				{Kind: manifest.KindConfigMap, Namespace: namespace, Name: "optional"}: {"inputs/optional.yaml"},
			}
		}
		indexes[side] = &manifest.DiscoveryIndex{Visibility: []manifest.InputVisibility{observation}}
	}
	changes, err := change.Qualify(
		tb.Context(),
		nil,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	if err != nil {
		tb.Fatal(err)
	}
	changes, err = changes.WithReaders(tb.Context(),
		[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
		[2]map[manifest.NamedResource]inputprojection.Projection{},
		manifest.WorkScope{},
	)
	if err != nil {
		tb.Fatal(err)
	}
	return changes, stores, roots, source
}

func TestFilter_CrossSourceOptionalInputPairedSides(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{
		"exact_removed", "deferred_consumer", "wrong_namespace", "unrelated_blank_namespace",
		"artifact_replaced", "declaration_replaced", "stale_bootstrap_alternative", "foreign_duplicate",
		"nested_removed", "nested_added",
	} {
		t.Run(
			mode,
			func(t *testing.T) {
				t.Parallel()
				testCrossSourceOptionalInputPair(t, mode)
			},
		)
	}
}

func TestFilter_ChangedInputUsesDeclarationSource(t *testing.T) {
	t.Parallel()
	for _, foreign := range []bool{false, true} {
		t.Run(strconv.FormatBool(foreign), func(t *testing.T) {
			t.Parallel()
			var stores [2]*store.Store
			var roots [2]string
			consumer := &manifest.HelmRelease{
				Name:      "consumer",
				Namespace: "apps",
				Chart: manifest.HelmChart{
					Source: manifest.NamedResource{
						Group:     manifest.SourceDomain,
						Kind:      manifest.KindOCIRepository,
						Name:      "chart",
						Namespace: "apps",
					},
				},
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:      manifest.KindOCIRepository,
					Name:      "chart",
					Namespace: "apps",
				},
				ValuesFrom: []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "settings"}},
			}
			var indexes [2]*manifest.DiscoveryIndex
			for side := range stores {
				root := t.TempDir()
				roots[side] = root
				st := store.New()
				stores[side] = st
				st.AddObject(consumer)
				files := fstest.MapFS{"consumer.yaml": {Data: []byte("unchanged consumer")}}
				if side == 1 {
					files["input.yaml"] = manifesttest.ManifestFile(
						manifesttest.ConfigMap("", "settings", map[string]string{"value": "changed"}),
					)
				}
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: files},
				)
				origin := manifest.BootstrapSourceID
				if foreign {
					source := &manifest.GitRepository{
						Name:      "foreign",
						Namespace: "infra",
						URL:       "https://fixture.invalid/foreign",
					}
					st.AddObject(source)
					origin = source.Named()
					st.SetArtifact(
						origin,
						&store.SourceArtifact{
							LocalPath: t.TempDir(),
							Content:   "foreign",
							Key:       "foreign",
							FS:        fstest.MapFS{},
						},
					)
				}
				indexes[side] = &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					consumer.Named(): {
						File: "consumer.yaml",
						Productions: []manifest.Production{
							{Authored: consumer.Named(), Source: origin, File: "consumer.yaml"},
						},
					},
				}}
				observation := manifest.InputVisibility{Source: manifest.BootstrapSourceID, Root: ".", Complete: true}
				if side == 1 {
					observation.Inputs = map[manifest.NamedResource][]string{
						{Kind: manifest.KindConfigMap, Name: "settings"}: {"input.yaml"},
					}
				}
				indexes[side].Visibility = []manifest.InputVisibility{observation}
			}
			changes, err := change.Qualify(
				t.Context(),
				nil, change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			changes, err = changes.WithReaders(t.Context(),
				[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
				[2]map[manifest.NamedResource]inputprojection.Projection{},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			for side, st := range stores {
				filter := newAdmission(
					t,
					admissionConfig{changes: changes, index: indexes[side], inventory: st, root: roots[side]},
				)
				assert.Equal(t, filter.Reconcile(consumer.Named()), !foreign)
			}
		})
	}
}

func TestFilter_DeferredSourceValuesPairedSides(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"deferred", "present", "unchanged_collision"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			stores, indexes, roots := deferredSourcePair(t, state)
			source := &manifest.GitRepository{Name: "values", Namespace: "apps"}
			parent := testutil.KustomizationID("flux-system", "parent")
			release := testutil.HelmReleaseID("apps", "demo")
			sibling := testutil.HelmReleaseID("apps", "sibling")
			bootstrap := detectChanges(t, nil, nil)
			if state == "unchanged_collision" {
				bootstrap = detectChanges(
					t,
					[]string{".selected/config/prod.yaml"},
					[]string{".selected/config/prod.yaml"},
				)
			}
			changes, err := change.Qualify(
				t.Context(),
				bootstrap, change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			want := state != "unchanged_collision"
			assert.Equal(t, sourceChanges(changes, source.Named()).Contains("config/prod.yaml"), want)
			assert.Equal(t, changes.Len(), bootstrap.Len())
			for side, st := range stores {
				filter := newAdmission(
					t,
					admissionConfig{changes: changes, index: indexes[side], inventory: st, root: roots[side]},
				)
				for _, id := range []manifest.NamedResource{release, parent} {
					if got := filter.Reconcile(id); got != want {
						t.Errorf("SELECTION side %d: %s selected=%t, want %t", side, id, got, want)
					}
				}
				assert.Equal(t, filter.Reconcile(sibling), false)
			}
		})
	}
}

func TestFilter_ReadSourceAlternatives(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"changed_first", "changed_last", "read_only_collision", "structural_collision"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			reader := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: ".selected"}
			stores, indexes, roots := readSourcePair(t, mode, reader)
			bootstrap := detectChanges(t, nil, nil)
			if mode == "read_only_collision" || mode == "structural_collision" {
				bootstrap = detectChanges(t, []string{".selected/input.yaml"}, []string{".selected/input.yaml"})
			}
			changes, err := change.Qualify(
				t.Context(),
				bootstrap, change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			for side, st := range stores {
				filter := newAdmission(
					t,
					admissionConfig{changes: changes, index: indexes[side], inventory: st, root: roots[side]},
				)
				assert.Equal(t, filter.Reconcile(reader.Named()), mode != "read_only_collision")
			}
		})
	}
}

func TestSet_WithReadersSelectedSource(t *testing.T) {
	t.Parallel()
	changes, stores, roots, source := optionalSupplierPair(t, "apps")
	reader := testutil.HelmReleaseID("apps", "reader")
	foreign := testutil.HelmReleaseID("apps", "foreign")
	opposite := testutil.HelmReleaseID("apps", "opposite")
	var indexes [2]*manifest.DiscoveryIndex
	for side := range indexes {
		indexes[side] = &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{},
			Readers: map[string][]manifest.FileReader{},
		}
		for _, id := range []manifest.NamedResource{reader, foreign, opposite} {
			indexes[side].Records[id] = manifest.DiscoveryRecord{
				File: "flux/" + id.Name + ".yaml",
				Refs: []manifest.NamedResource{source.Named()},
			}
		}
	}
	file := ".supplier/inputs/optional.yaml"
	indexes[0].Readers[file] = []manifest.FileReader{
		{Reader: reader, Source: source.Named(), Exact: true},
		{Reader: foreign, Source: manifest.BootstrapSourceID, Exact: true},
	}
	indexes[1].Readers[file] = []manifest.FileReader{{Reader: opposite, Source: source.Named(), Exact: true}}
	original := maps.Clone(inputMap(sourceChanges(changes, source.Named())))
	resolved, err := changes.WithReaders(t.Context(),
		[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
		[2]map[manifest.NamedResource]inputprojection.Projection{},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Equal(t, len(inputMap(resolved)), 0)
	assert.Equal(t, inputMap(sourceChanges(resolved, source.Named()))[reader], "inputs/optional.yaml")
	assert.Equal(t, inputMap(sourceChanges(resolved, source.Named()))[foreign], "")
	assert.Equal(t, inputMap(sourceChanges(resolved, source.Named()))[opposite], "")
	assert.Diff(t, inputMap(sourceChanges(changes, source.Named())), original)
	for side, st := range stores {
		filter := newAdmission(
			t,
			admissionConfig{changes: resolved, index: indexes[side], inventory: st, root: roots[side]},
		)
		assert.Equal(t, filter.Reconcile(reader), true)
		assert.Equal(t, filter.Reconcile(foreign), false)
		assert.Equal(t, filter.Reconcile(opposite), side == 1)
	}
}

func readSourcePair(t *testing.T, mode string, reader *manifest.Kustomization) (
	[2]*store.Store, [2]*manifest.DiscoveryIndex, [2]string,
) {
	t.Helper()
	var stores [2]*store.Store
	var indexes [2]*manifest.DiscoveryIndex
	var roots [2]string
	for side := range stores {
		root := t.TempDir()
		roots[side] = root
		st := store.New()
		stores[side] = st
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: os.DirFS(root)},
		)
		reads := make([]manifest.FileReader, 0, 2)
		for _, name := range []string{"unchanged", "changed"} {
			source := &manifest.GitRepository{Name: name, Namespace: "apps"}
			value := 0
			changed := name == "changed"
			if changed && (mode == "changed_first" || mode == "changed_last") {
				value = side
			}
			st.AddObject(source)
			st.SetArtifact(
				source.Named(),
				&store.SourceArtifact{
					Provider:  store.ProviderCommit,
					LocalPath: filepath.Join(root, ".selected"),
					LocalRoot: root,
					Key:       fmt.Sprintf("%s-%d", name, side),
					Content:   fmt.Sprintf("%s-%d", name, side),
					FS: fstest.MapFS{
						"input.yaml": {Data: []byte(manifesttest.YAML(map[string]any{"value": value}))},
					},
				},
			)
			reads = append(reads, manifest.FileReader{Reader: reader.Named(), Source: source.Named()})
		}
		if mode == "changed_first" {
			slices.Reverse(reads)
		}
		index := &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{reader.Named(): {File: "flux/reader.yaml"}},
			Readers: map[string][]manifest.FileReader{".selected/input.yaml": reads},
		}
		indexes[side] = index
		ownersOfFileResult := index.OwnersOfFile(".selected/input.yaml")
		owners := ownersOfFileResult.Owners
		assert.Diff(t, owners, []manifest.NamedResource{reader.Named()})
		if mode == "structural_collision" {
			st.AddObject(reader)
			index.Claims = map[string][]manifest.NamedResource{".selected/": {reader.Named()}}
		}
	}
	return stores, indexes, roots
}

func deferredSourcePair(t *testing.T, state string) ([2]*store.Store, [2]*manifest.DiscoveryIndex, [2]string) {
	t.Helper()
	var stores [2]*store.Store
	var indexes [2]*manifest.DiscoveryIndex
	var roots [2]string
	source := &manifest.GitRepository{Name: "values", Namespace: "apps"}
	parent := testutil.KustomizationID("flux-system", "parent")
	release := testutil.HelmReleaseID("apps", "demo")
	for side := range stores {
		root := t.TempDir()
		roots[side] = root
		owner := manifesttest.Kustomization("flux-system", "parent", "./apps")
		owner.Spec.TargetNamespace = "apps"
		testutil.WriteManifests(t, root, "flux/parent.yaml", owner)
		testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("hr.yaml", "sibling.yaml"))
		demo := testutil.HelmRelease(
			"demo",
			"apps",
			"charts/demo",
			manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "values"},
		)
		demo.Spec.Interval.Duration = 0
		demo.Spec.Chart.Spec.ValuesFiles = []string{"config/prod.yaml"}
		testutil.WriteManifests(t, root, "apps/hr.yaml", demo)
		testutil.WriteManifests(
			t,
			root,
			"apps/sibling.yaml",
			&helmv2.HelmRelease{
				Name:      "sibling",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					ChartRef: &helmv2.CrossNamespaceSourceReference{
						Kind: sourcev1.OCIRepositoryKind,
						Name: "unrelated",
					},
				},
			},
		)
		st := store.New()
		stores[side] = st
		st.AddObject(source)
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, LocalRoot: root, FS: os.DirFS(root)},
		)
		value := side
		if state == "unchanged_collision" {
			value = 0
		}
		st.SetArtifact(
			source.Named(),
			&store.SourceArtifact{
				Provider:  store.ProviderCommit,
				LocalPath: filepath.Join(root, ".selected"),
				LocalRoot: root,
				Key:       strconv.Itoa(side),
				Content:   strconv.Itoa(side),
				FS: fstest.MapFS{
					"config/prod.yaml": {Data: []byte(manifesttest.YAML(map[string]any{"value": value}))},
				},
			},
		)
		l := New(st)
		l.SourceRoot = root
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
		assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
		indexes[side] = l.Index
		r, ok := l.Index.Lookup(release)
		if !ok || r.Parent != parent || !slices.ContainsFunc(
			r.Productions,
			func(p manifest.Production) bool { return p.Owner == parent },
		) || st.GetObject(release) != nil {
			t.Fatalf(
				"SETUP side %d: release must be indexed with its contributing parent and absent from Store: %+v",
				side,
				r,
			)
		}
		if state == "present" {
			st.AddObject(
				&manifest.HelmRelease{
					Name:             release.Name,
					Namespace:        release.Namespace,
					Chart:            manifest.HelmChart{Source: source.Named()},
					ChartValuesFiles: []string{"config/prod.yaml"},
					HelmReleaseSpec: helmv2.HelmReleaseSpec{
						Chart: &helmv2.HelmChartTemplate{
							Spec: helmv2.HelmChartTemplateSpec{
								Chart:   "chart",
								Version: "",
								SourceRef: &helmv2.CrossNamespaceObjectReference{
									Kind:       source.Named().Kind,
									Name:       source.Named().Name,
									Namespace:  source.Named().Namespace,
									APIVersion: "",
								},
								ValuesFiles: []string{"config/prod.yaml"},
							},
						},
					},
				},
			)
		}
	}
	return stores, indexes, roots
}

func staleOptionalInputChanges(t *testing.T, stores [2]*store.Store, source, input manifest.NamedResource) *change.Set {
	t.Helper()
	var original [2]store.Artifact
	for side, st := range stores {
		original[side] = st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
		st.SetArtifact(
			manifest.BootstrapSourceID,
			st.GetArtifact(source, store.ArtifactContent).(*store.SourceArtifact),
		)
	}
	changes, err := change.Qualify(
		t.Context(),
		nil,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	before := manifest.InputVisibility{
		Source:   source,
		Root:     "inputs",
		Complete: true,
		Inputs:   map[manifest.NamedResource][]string{input: {"inputs/optional.yaml"}},
	}
	after := before
	after.Inputs = nil
	changes, err = changes.WithReaders(t.Context(),
		[2]*manifest.DiscoveryIndex{
			{Visibility: []manifest.InputVisibility{before}},
			{Visibility: []manifest.InputVisibility{after}},
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for side, st := range stores {
		st.SetArtifact(manifest.BootstrapSourceID, original[side].(*store.SourceArtifact))
	}
	return changes
}

func crossSourceSupplierPair(t *testing.T, namespace, mode string) (
	*change.Set, [2]*store.Store, [2]string, *manifest.GitRepository,
) {
	t.Helper()
	changes, stores, roots, source := optionalSupplierPair(t, namespace)
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: namespace, Name: "optional"}
	if mode == "nested_removed" || mode == "nested_added" {
		if mode == "nested_added" {
			stores[0], stores[1] = stores[1], stores[0]
			roots[0], roots[1] = roots[1], roots[0]
		}
		var indexes [2]*manifest.DiscoveryIndex
		for side, st := range stores {
			artifact := *st.GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
			artifact.LocalPath, artifact.LocalRoot = t.TempDir(), filepath.Join(roots[side], "nested")
			artifact.Provider = store.ProviderAlias
			st.SetArtifact(source.Named(), &artifact)
			observation := manifest.InputVisibility{Source: source.Named(), Root: "inputs", Complete: true}
			if (side == 0) == (mode == "nested_removed") {
				observation.Inputs = map[manifest.NamedResource][]string{input: {"inputs/optional.yaml"}}
			}
			indexes[side] = &manifest.DiscoveryIndex{Visibility: []manifest.InputVisibility{observation}}
		}
		var err error
		changes, err = change.Qualify(t.Context(), nil, change.SourcePair{Stores: stores}, manifest.WorkScope{})
		assert.NoError(t, err)
		changes, err = changes.WithReaders(t.Context(), indexes,
			[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
		assert.NoError(t, err)
	}
	if mode == "foreign_duplicate" {
		foreign := &manifest.GitRepository{Name: "foreign", Namespace: "infra"}
		var indexes [2]*manifest.DiscoveryIndex
		for side, st := range stores {
			st.AddObject(foreign)
			st.SetArtifact(
				foreign.Named(),
				&store.SourceArtifact{
					LocalPath: filepath.Join(roots[side], ".foreign"),
					Content:   "same",
					Key:       "same",
					FS:        fstest.MapFS{"inputs/optional.yaml": {Data: []byte("same")}},
				},
			)
			observation := manifest.InputVisibility{Source: source.Named(), Root: "inputs", Complete: true}
			if side == 0 {
				observation.Inputs = map[manifest.NamedResource][]string{input: {"inputs/optional.yaml"}}
			}
			indexes[side] = &manifest.DiscoveryIndex{
				Visibility: []manifest.InputVisibility{
					observation,
					{
						Source:   foreign.Named(),
						Root:     "inputs",
						Complete: true,
						Inputs:   map[manifest.NamedResource][]string{input: {"inputs/optional.yaml"}},
					},
				},
			}
		}
		var err error
		changes, err = change.Qualify(
			t.Context(),
			changes,
			change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
			manifest.WorkScope{},
		)
		assert.NoError(t, err)
		changes, err = changes.WithReaders(t.Context(),
			[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
			[2]map[manifest.NamedResource]inputprojection.Projection{},
			manifest.WorkScope{},
		)
		assert.NoError(t, err)
	}
	return changes, stores, roots, source
}

func testCrossSourceOptionalInputPair(t *testing.T, mode string) {
	t.Helper()

	namespace := "apps"
	switch mode {
	case "wrong_namespace":
		namespace = "other"
	case "unrelated_blank_namespace":
		namespace = ""
	}
	changes, stores, roots, source := crossSourceSupplierPair(t, namespace, mode)
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: namespace, Name: "optional"}
	assert.Equal(t, inputMap(sourceChanges(changes, source.Named()))[input], "inputs/optional.yaml")
	assert.Equal(t, len(inputMap(changes)), 0)
	assert.Equal(t, changes.Len(), 0)
	assert.Diff(
		t,
		sourceChanges(changes, source.Named()).Paths(),
		[]string{"inputs/kustomization.yaml", "inputs/optional.yaml"},
	)
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		Path:      "apps",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
			},
		},
	}
	sibling := consumer.Clone()
	sibling.Name = "sibling"
	sibling.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "unrelated", Optional: true},
		},
	}
	if mode == "stale_bootstrap_alternative" {
		changes = staleOptionalInputChanges(t, stores, source.Named(), input)
	}
	for side, st := range stores {
		index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			consumer.Named(): {
				File: "flux/consumer.yaml",
				Refs: []manifest.NamedResource{
					{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"},
				},
			},
			sibling.Named(): {File: "flux/sibling.yaml"},
		}}
		if mode != "deferred_consumer" {
			st.AddObject(consumer)
		}
		st.AddObject(sibling)
		if mode == "artifact_replaced" {
			art := *st.GetArtifact(source.Named(), store.ArtifactContent).(*store.SourceArtifact)
			art.Content, art.Revision = "replacement", "replacement"
			st.SetArtifact(source.Named(), &art)
		}
		if mode == "declaration_replaced" {
			replacement := *source
			replacement.URL = "https://example.test/replaced"
			st.AddObject(&replacement)
		}
		filter := newAdmission(
			t,
			admissionConfig{changes: changes, index: index, inventory: st, root: roots[side]},
		)
		removed := mode == "exact_removed" || mode == "deferred_consumer"
		nested := mode == "nested_removed" || mode == "nested_added"
		want := removed || mode == "stale_bootstrap_alternative" || mode == "foreign_duplicate" || nested
		if got := filter.Reconcile(consumer.Named()); got != want {
			t.Errorf("side %d consumer selected=%t, want %t: %v", side, got, want, filter.KeepNames())
		}
		assert.Equal(t, filter.Reconcile(sibling.Named()), false)
	}
}
