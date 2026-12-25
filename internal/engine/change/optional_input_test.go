package change_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/loader"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOptionalInput_CrossSourcePreparedStores(t *testing.T) {
	t.Parallel()
	roots := testutil.CrossSourceOptionalInputs(t)
	var stores [2]*store.Store
	var indexes [2]*manifest.DiscoveryIndex
	var selected [2]*store.SourceArtifact
	supplier := (&manifest.GitRepository{Name: "supplier", Namespace: "flux-system"}).Named()
	for side, root := range roots {
		stores[side] = store.New()
		result, err := runDiscovery(
			t.Context(),
			discovery.Config{
				Path:      filepath.Join(root, "flux"),
				Store:     stores[side],
				Selection: selection.Request{Changed: true},
			},
		)
		assert.NoError(t, err)
		indexes[side] = result.Index
		selected[side], _ = stores[side].GetArtifact(supplier, store.ArtifactContent).(*store.SourceArtifact)

		{
			input := selected[side]
			assert.FatalIf(
				t,
				input == nil || input.FS == nil || input.LocalPath == root || (input.Provider == store.ProviderAlias),
				"side %d did not prepare a distinct committed supplier: %+v",
				side,
				input,
			)
		}
	}
	bootstrap, err := change.Detect(
		t.Context(),
		stores[0].GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact),
		stores[1].GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact),
		change.DetectConfig{},
	)
	assert.NoError(t, err)
	assert.Equal(t, bootstrap.Len(), 0)
	delta, err := change.Detect(t.Context(), selected[0], selected[1], change.DetectConfig{})
	assert.NoError(t, err)
	assert.Diff(t, delta.Paths(), []string{"inputs/kustomization.yaml", "inputs/optional.yaml"})
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "optional", Namespace: "flux-system"}
	probe := store.New()
	probe.SetArtifact(manifest.BootstrapSourceID, selected[0])
	observations := [2]*manifest.DiscoveryIndex{}
	for side, index := range indexes {
		observations[side] = &manifest.DiscoveryIndex{}
		for _, observation := range index.Visibility {
			if observation.Source == supplier {
				observation.Source = manifest.BootstrapSourceID
				observations[side].Visibility = append(observations[side].Visibility, observation)
			}
		}
	}
	delta, err = delta.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			observations[0],
			observations[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Equal(
		t,
		admissiontest.Decision(t, admissiontest.Config{Changes: delta, Index: nil, Inventory: probe, Root: selected[0].LocalPath}).
			Reconcile(input),
		true,
	)
	assert.Equal(
		t,
		admissiontest.Decision(t, admissiontest.Config{Changes: bootstrap, Index: nil, Inventory: probe, Root: selected[0].LocalPath}).
			Reconcile(input),
		false,
	)
	changes, err := change.Qualify(
		t.Context(),
		bootstrap,
		change.SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	changes, err = changes.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			indexes[0],
			indexes[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(t, slices.Collect(changes.InputSources(input)), []manifest.NamedResource{supplier})
	for side, st := range stores {
		filter := admissiontest.Decision(
			t,
			admissiontest.Config{Changes: changes, Index: indexes[side], Inventory: st, Root: roots[side]},
		)
		assert.Equal(t, filter.Reconcile(testutil.KustomizationID("flux-system", "app")), true)
	}
}

func TestOptionalInput_AppearanceRoutes(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"directory", "committed"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			testOptionalInputAppearanceRoutesCase(t, &route)
		},
		)
	}
}

func writeOptionalInputCluster(t *testing.T, root, kind string, dependencies ...kustomizev1.DependencyReference) {
	t.Helper()
	app := manifesttest.KustomizationFrom("flux-system", "app", "./apps/app", manifesttest.GitSource("", "cluster"))
	app.Spec.DependsOn = dependencies
	app.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: kind, Name: "optional", Optional: true}},
	}
	testutil.WriteFile(
		t,
		root,
		"flux/cluster.yaml",
		manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "cluster", "https://example.test/cluster.git"),
			app,
		),
	)
	stable := manifesttest.KustomizationFrom(
		"flux-system",
		"stable",
		"./apps/stable",
		manifesttest.GitSource("", "cluster"),
	)
	stable.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "app"}}
	testutil.WriteManifests(t, root, "flux/stable.yaml", stable)
	testutil.WriteFile(t, root, "apps/app/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"apps/app/output.yaml",
		manifesttest.ConfigMap("flux-system", "rendered", map[string]string{"value": "${VALUE:-fallback}"}),
	)
}

func TestFilter_OptionalInputChanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind, beforeName, namespace, operation string
		want                                         bool
	}{
		{"configmap appears", "ConfigMap", "optional", "flux-system", "appear", true},
		{"secret appears", "Secret", "optional", "flux-system", "appear", true},
		{"configmap edits", "ConfigMap", "optional", "flux-system", "edit", true},
		{"secret edits", "Secret", "optional", "flux-system", "edit", true},
		{"configmap removes", "ConfigMap", "optional", "flux-system", "remove", true},
		{"secret removes", "Secret", "optional", "flux-system", "remove", true},
		{"unrelated removal", "ConfigMap", "unrelated", "flux-system", "remove", false},
		{"wrong namespace removal", "ConfigMap", "optional", "other", "remove", false},
		{"empty namespace removal", "ConfigMap", "optional", "", "remove", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testFilterOptionalInputChangesCase(t, &tc)
		},
		)
	}
}

func TestOptionalInput_PairedSides(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, inputName      string
		projected, committed bool
	}{
		{"optional", "optional", false, false},
		{"unrelated", "unrelated", false, false},
		{"projected namespace", "optional", true, false},
		{"committed optional", "optional", false, true},
		{"committed unrelated", "unrelated", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testOptionalInputPairedSidesCase(t, &tc)
		},
		)
	}
}

func TestFilter_OrderingSiblingAssessed(t *testing.T) {
	t.Parallel()
	before, after := t.TempDir(), t.TempDir()
	for _, root := range []string{before, after} {
		writeOptionalInputCluster(t, root, manifest.KindConfigMap, kustomizev1.DependencyReference{Name: "sibling"})
		testutil.WriteManifests(
			t,
			root,
			"flux/sibling.yaml",
			manifesttest.KustomizationFrom(
				"flux-system",
				"sibling",
				"./apps/sibling",
				manifesttest.GitSource("", "cluster"),
			),
		)
		testutil.WriteFile(t, root, "apps/sibling/kustomization.yaml", manifesttest.Resources())
	}
	sibling := manifesttest.KustomizationFrom(
		"flux-system",
		"sibling",
		"./apps/sibling",
		manifesttest.GitSource("", "cluster"),
	)
	sibling.Spec.Prune = true
	testutil.WriteManifests(t, after, "flux/sibling.yaml", sibling)
	inputs, err := baseline.ResolvePaths(t.Context(), after, before)
	assert.NoError(t, err)
	changes, err := change.Detect(t.Context(), inputs.BaseInput, inputs.Source, change.DetectConfig{})
	assert.NoError(t, err)
	filters, _ := optionalInputFilters(t, [2]*store.SourceArtifact{inputs.BaseInput, inputs.Source}, changes)
	f := filters[1].Snapshot()
	assert.Equal(t, f.Reconcile(testutil.KustomizationID("flux-system", "sibling")), true)
	assert.Equal(
		t,
		f.Reconcile(
			manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "cluster",
			},
		),
		true,
	)
	app := testutil.KustomizationID("flux-system", "app")
	assert.Equal(t, f.ReadinessDemand(app), true)
	assert.Equal(t, f.Output(app), false)
}

func optionalInputFilters(
	t *testing.T,
	inputs [2]*store.SourceArtifact,
	changes *change.Set,
) ([2]*selection.Session, [2]*loader.Loader) {
	t.Helper()
	var stores [2]*store.Store
	var indexes [2]*manifest.DiscoveryIndex
	var filters [2]*selection.Session
	var loaders [2]*loader.Loader
	for side, input := range inputs {
		st := store.New()
		stores[side] = st
		result, err := runDiscovery(
			t.Context(),
			discovery.Config{
				Input:     input,
				Store:     st,
				SelfURLs:  []string{"https://example.test/cluster.git"},
				Selection: selection.Request{Changed: true},
			},
		)
		assert.NoError(t, err)
		indexes[side] = result.Index
	}
	var err error
	changes, err = changes.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			indexes[0],
			indexes[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for side, input := range inputs {
		l, _ := admissiontest.New(
			t,
			admissiontest.Config{
				Changes:   changes,
				Index:     indexes[side],
				Inventory: stores[side],
				Root:      input.LocalPath,
			},
		)
		admissiontest.Execute(t, l, nil)
		filters[side], loaders[side] = l.Options.Session, l
	}
	return filters, loaders
}

func testOptionalInputAppearanceRoutesCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	root := t.TempDir()
	writeOptionalInputCluster(t, root, manifest.KindConfigMap)
	repo := testutil.GitInit(t, root)
	options := &git.CommitOptions{Author: &object.Signature{
		Name: "test", Email: "test@example.test", When: time.Unix(0, 0),
	}}
	base := testutil.GitCommitAll(t, repo, "base", options)
	testutil.WriteManifests(
		t,
		root,
		"flux/optional.yaml",
		manifesttest.ConfigMap("flux-system", "optional", map[string]string{"VALUE": "available"}),
	)
	var inputs *baseline.Result
	var err error
	if (*testCaseInput) == "directory" {
		before := t.TempDir()
		writeOptionalInputCluster(t, before, manifest.KindConfigMap)
		inputs, err = baseline.ResolvePaths(t.Context(), root, before)
	} else {
		testutil.GitCommitAll(t, repo, "optional input appears", options)
		cache := cachetest.New(t, t.TempDir(), sourcecache.New)
		inputs, err = baseline.AutoResolve(
			t.Context(),
			baseline.Config{Network: networktest.New(t), Path: root, Base: base.String(), Cache: cache},
		)
	}
	assert.NoError(t, err)
	{
		_, localErr := fs.ReadFile(
			inputs.BaseInput.FS,
			"flux/optional.yaml",
		)
		assert.FatalIf(t, !errors.Is(
			localErr,
			fs.ErrNotExist,
		), "baseline optional input: got %v, want not found", localErr)
	}
	changes := inputs.Changes
	if (*testCaseInput) == "directory" {
		changes, err = change.Detect(t.Context(), inputs.BaseInput, inputs.Source, change.DetectConfig{})
		assert.NoError(t, err)
	}

	assert.FatalIf(t, changes == nil, "%v", "resolver returned no change set")

	assert.Diff(t, changes.Paths(), []string{"flux/optional.yaml"})

	st := store.New()
	discovered, err := runDiscovery(t.Context(), discovery.Config{
		Input: inputs.Source, Path: inputs.ScanPath, Store: st,
		SelfURLs: []string{"https://example.test/cluster.git"}, Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	app := testutil.KustomizationID("flux-system", "app")
	cluster := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindGitRepository,
		Namespace: "flux-system", Name: "cluster",
	}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "optional"}

	assert.FatalIf(
		t,
		st.GetObject(app) == nil || st.GetObject(cluster) == nil,
		"%v",
		"discovery did not admit app and cluster",
	)

	record, ok := discovered.Index.Lookup(input)

	assert.FatalIf(
		t,
		!ok || record.File != "flux/optional.yaml",
		"optional input discovery record: %+v, found=%t",
		record,
		ok,
	)

	ownersOfFileResult := discovered.Index.OwnersOfFile(record.File)
	owners := ownersOfFileResult.Owners

	assert.FatalIf(
		t,
		slices.Contains(owners, app),
		"%v",
		"optional input is inside app's rendered ownership",
	)

	optional := false
	for ref := range manifest.References(st.GetObject(app), manifest.ReferenceRelations) {
		optional = optional || ref.NamedResource == input && ref.Use == "substituteFrom" && ref.Optional
	}

	assert.FatalIf(t, !optional, "%v", "app does not declare the optional substitution input")

	empty, err := change.Detect(t.Context(), inputs.Source, inputs.Source, change.DetectConfig{})
	assert.NoError(t, err)
	unchanged := admissiontest.Decision(
		t,
		admissiontest.Config{Changes: empty, Index: discovered.Index, Inventory: st, Root: ""},
	)

	assert.FatalIf(
		t,
		unchanged.Reconcile(app) || unchanged.Reconcile(cluster),
		"%v",
		"unchanged input selects app or cluster",
	)

	filters, _ := optionalInputFilters(t, [2]*store.SourceArtifact{inputs.BaseInput, inputs.Source}, changes)
	for side, session := range filters {
		filter := session.Snapshot()
		assert.ErrorIf(
			t,
			side == 1 && !filter.Reconcile(input),
			"%v",
			"changed optional input was not selected",
		)

		for _, id := range []manifest.NamedResource{app, cluster} {
			assert.ErrorIf(
				t,
				!filter.Reconcile(id),
				"side %d optional input appearance did not select %s",
				side,
				id,
			)
		}
		stable := testutil.KustomizationID("flux-system", "stable")
		assert.Equal(t, filter.Output(stable), false)
		assert.Equal(t, filter.ReadinessDemand(stable), true)
	}
}

func testFilterOptionalInputChangesCase(t *testing.T, testCaseInput *struct {
	name string

	kind       string
	beforeName string
	namespace  string
	operation  string
	want       bool
},
) {
	t.Helper()

	before, after := t.TempDir(), t.TempDir()
	writeOptionalInputCluster(t, before, testCaseInput.kind)
	writeOptionalInputCluster(t, after, testCaseInput.kind)
	writeInput := func(path string, immutable *bool) {
		t.Helper()
		var object runtime.Object
		if testCaseInput.kind == manifest.KindSecret {
			object = &corev1.Secret{
				Name:      testCaseInput.beforeName,
				Namespace: testCaseInput.namespace,
				Immutable: immutable,
				Data:      map[string][]byte{"VALUE": []byte("old")},
			}
		} else {
			object = &corev1.ConfigMap{
				Name:      testCaseInput.beforeName,
				Namespace: testCaseInput.namespace,
				Immutable: immutable,
				Data:      map[string]string{"VALUE": "b2xk"},
			}
		}
		testutil.WriteManifests(t, path, "flux/optional.yaml", object)
	}
	if testCaseInput.operation != "appear" {
		writeInput(before, nil)
	}
	if testCaseInput.operation != "remove" {
		writeInput(after, new(false))
	}
	inputs, err := baseline.ResolvePaths(t.Context(), after, before)
	assert.NoError(t, err)
	changes, err := change.Detect(t.Context(), inputs.BaseInput, inputs.Source, change.DetectConfig{})
	assert.NoError(t, err)
	filters, loaders := optionalInputFilters(
		t,
		[2]*store.SourceArtifact{inputs.BaseInput, inputs.Source},
		changes,
	)
	session, l := filters[1], loaders[1]
	f := session.Snapshot()
	index := l.Index
	app := testutil.KustomizationID("flux-system", "app")
	cluster := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "flux-system",
		Name:      "cluster",
	}
	for _, id := range []manifest.NamedResource{app, cluster} {
		assert.Equal(t, f.Reconcile(id), testCaseInput.want)
	}
	if testCaseInput.operation == "remove" {
		for _, name := range []string{"optional", "unrelated"} {
			_, present := index.Lookup(
				manifest.NamedResource{
					Kind:      testCaseInput.kind,
					Namespace: testCaseInput.namespace,
					Name:      name,
				},
			)
			assert.Equal(t, present, false)
		}
	}
	child := &manifest.Kustomization{Name: "emitted", Namespace: "flux-system"}
	proposal, err := l.Options.Session.Prepare(
		t.Context(),
		selection.PrepareRequest{
			Generation: []store.Child{{Obj: child, Productions: []manifest.Production{{Owner: app}}}},
		},
	)
	assert.NoError(t, err)
	admissiontest.Execute(t, l, proposal)
	assert.Equal(t, l.Options.Session.Snapshot().Reconcile(child.Named()), testCaseInput.want)
}

func testOptionalInputPairedSidesCase(t *testing.T, testCaseInput *struct {
	name string

	inputName string
	projected bool
	committed bool
},
) {
	t.Helper()

	before, after := t.TempDir(), t.TempDir()
	inputPath, namespace := "flux/optional.yaml", "flux-system"
	for _, root := range []string{before, after} {
		writeOptionalInputCluster(t, root, manifest.KindConfigMap)
		other := manifesttest.KustomizationFrom(
			"other",
			"other",
			"./apps/other",
			manifesttest.GitSource("flux-system", "cluster"),
		)
		other.Spec.PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "optional", Optional: true}},
		}
		testutil.WriteManifests(t, root, "flux/other.yaml", other)
		if testCaseInput.projected {
			owner := manifesttest.KustomizationFrom(
				"flux-system",
				"inputs",
				"./inputs",
				manifesttest.GitSource("", "cluster"),
			)
			owner.Spec.TargetNamespace = "flux-system"
			testutil.WriteManifests(t, root, "flux/inputs.yaml", owner)
			inputPath, namespace = "inputs/optional.yaml", ""
		}
	}
	testutil.WriteManifests(
		t,
		after,
		inputPath,
		manifesttest.ConfigMap(namespace, testCaseInput.inputName, map[string]string{"VALUE": "after"}),
	)
	inputs, err := baseline.ResolvePaths(t.Context(), after, before)
	assert.NoError(t, err)
	for direction, pair := range [][2]*store.SourceArtifact{{inputs.BaseInput, inputs.Source}, {inputs.Source, inputs.BaseInput}} {
		var changes *change.Set
		if testCaseInput.committed {
			root := t.TempDir()
			writeOptionalInputCluster(t, root, manifest.KindConfigMap)
			otherOwner := manifesttest.KustomizationFrom(
				"other",
				"other",
				"./apps/other",
				manifesttest.GitSource("flux-system", "cluster"),
			)
			otherOwner.Spec.PostBuild = &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: "ConfigMap", Name: "optional", Optional: true},
				},
			}
			testutil.WriteManifests(t, root, "flux/other.yaml", otherOwner)
			body, localErr := fs.ReadFile(inputs.Source.FS, inputPath)
			assert.NoError(t, localErr)
			if direction == 1 {
				testutil.WriteFile(t, root, inputPath, string(body))
			}
			repo := testutil.GitInit(t, root)
			options := &git.CommitOptions{
				Author: &object.Signature{Name: "test", Email: "test@example.test", When: time.Unix(0, 0)},
			}
			base := testutil.GitCommitAll(t, repo, "base", options)
			if direction == 0 {
				testutil.WriteFile(t, root, inputPath, string(body))
			} else {
				assert.NoError(t, os.Remove(filepath.Join(root, inputPath)))
			}
			testutil.GitCommitAll(t, repo, "input change", options)
			resolved, localErr := baseline.AutoResolve(
				t.Context(),
				baseline.Config{
					Network: networktest.New(t),
					Path:    root,
					Base:    base.String(),
					Cache:   cachetest.New(t, "", sourcecache.New),
				},
			)
			assert.NoError(t, localErr)
			changes, pair = resolved.Changes, [2]*store.SourceArtifact{resolved.BaseInput, resolved.Source}
		} else {
			changes, err = change.Detect(t.Context(), pair[0], pair[1], change.DetectConfig{})
			assert.NoError(t, err)
		}
		filters, _ := optionalInputFilters(t, pair, changes)
		for _, session := range filters {
			f := session.Snapshot()
			assert.Equal(
				t,
				f.Reconcile(
					testutil.KustomizationID("flux-system", "app"),
				),
				testCaseInput.inputName == "optional",
			)
			assert.Equal(t, f.Reconcile(testutil.KustomizationID("other", "other")), false)
			assert.Equal(
				t,
				f.Reconcile(
					manifest.NamedResource{
						Group:     manifest.SourceDomain,
						Kind:      manifest.KindGitRepository,
						Namespace: "flux-system",
						Name:      "cluster",
					},
				), testCaseInput.inputName == "optional",
			)
		}
	}
}
