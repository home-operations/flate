package change

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/types"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestWithDeclarations_OneSidedInput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		side              int
		changed, produced bool
	}{
		{name: "added", side: 1, changed: true},
		{name: "removed", side: 0, changed: true},
		{name: "unchanged", side: 1},
		{name: "unaccepted", side: 1, changed: true, produced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testWithDeclarationsOneSidedInputCase(t, &tc)
		},
		)
	}
}

func TestInputs_QualifiedIdentity(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	unqualified, foreign, other := id, id, id
	unqualified.Namespace, foreign.Namespace, other.Name = "", "other", "unrelated"
	set := &Set{inputs: map[manifest.NamedResource]InputChange{
		id: {File: "apps.yaml"}, unqualified: {File: "implicit.yaml"},
		foreign: {File: "foreign.yaml"}, other: {File: "unrelated.yaml"},
	}}
	for _, tc := range []struct {
		name  string
		query manifest.NamedResource
		want  map[manifest.NamedResource]InputChange
	}{
		{
			name: "namespace", query: id,
			want: map[manifest.NamedResource]InputChange{id: set.inputs[id], unqualified: set.inputs[unqualified]},
		},
		{
			name: "unknown namespace", query: unqualified,
			want: map[manifest.NamedResource]InputChange{
				id: set.inputs[id], unqualified: set.inputs[unqualified], foreign: set.inputs[foreign],
			},
		},
		{name: "all", want: set.inputs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			inputs := set.Inputs(tc.query)
			assert.Diff(t, maps.Collect(inputs), tc.want)
			assert.Diff(t, maps.Collect(inputs), tc.want)
			calls := 0
			inputs(func(manifest.NamedResource, InputChange) bool { calls++; return false })
			assert.Equal(t, calls, 1)
		})
	}
}

func TestWithDeclarations_LocalApplicabilityAndSelectedKey(t *testing.T) {
	t.Parallel()
	stores := [2]*store.Store{store.New(), store.New()}
	owners := [2]*manifest.HelmRelease{}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "values"}
	for side, st := range stores {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
		)
		owners[side] = &manifest.HelmRelease{
			Name: "app", Namespace: "apps",
			ValuesFrom: []manifest.ValuesReference{{Kind: input.Kind, Name: input.Name, ValuesKey: "chosen"}},
		}
		st.AddObject(owners[side])
		st.AddObject(&manifest.ConfigMap{
			Name: input.Name, Namespace: input.Namespace,
			Data: map[string]any{"chosen": "equal", "unrelated": []any{side}},
		})
	}
	changes, err := Qualify(
		t.Context(),
		&Set{paths: map[string][2]filePresence{"values.yaml": {}}},
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	frozen, err := changes.WithDeclarations(
		t.Context(), &DeclarationInputs{Stores: [2]*store.Store{
			stores[0],
			stores[1],
		}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
	)
	assert.NoError(t, err)
	for side, owner := range owners {
		var ref manifest.Reference
		for candidate := range manifest.References(owner, manifest.ReferenceRelations) {
			if candidate.Use == "valuesFrom" {
				ref = candidate
			}
		}
		assert.Equal(t,
			frozen.OppositeDeclaration(manifest.TreeSide(side), manifest.BootstrapSourceID, owner.Named(), owner),
			manifest.BaseManifest(owners[1-side]),
		)
		foreign := manifest.NamedResource{
			Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "foreign",
		}
		assert.Equal(t, frozen.OppositeDeclaration(manifest.TreeSide(side), foreign, owner.Named(), owner), nil)
		assert.Equal(
			t,
			frozen.OppositeDeclaration(
				manifest.TreeSide(side),
				manifest.BootstrapSourceID,
				owner.Named(),
				owner.Clone(),
			),
			nil,
		)
		comparison := frozen.OutputChanged(manifest.TreeSide(side), manifest.BootstrapSourceID, ref, owner)
		changed, known := comparison.Changed, comparison.Known
		assert.Equal(t, known, true)
		assert.Equal(t, changed, false)
		known = frozen.OutputChanged(manifest.TreeSide(side), manifest.BootstrapSourceID, ref, owner.Clone()).Known
		assert.Equal(t, known, false)
		ref.Key = "unobserved"
		known = frozen.OutputChanged(manifest.TreeSide(side), manifest.BootstrapSourceID, ref, owner).Known
		assert.Equal(t, known, false)
		replacement := owner.Clone()
		replacement.ValuesFrom[0].Name = "replacement"
		for ref := range manifest.References(replacement, manifest.ReferenceRelations) {
			known = frozen.OutputChanged(manifest.TreeSide(side), manifest.BootstrapSourceID, ref, replacement).Known
			assert.Equal(t, known, false)
		}
	}
	unknown, err := changes.WithDeclarations(
		t.Context(),
		&DeclarationInputs{
			Stores:   [2]*store.Store{stores[0], nil},
			Prepared: [2]map[manifest.NamedResource]store.Child{},
		},
	)
	assert.NoError(t, err)
	assert.Equal(
		t,
		unknown.OppositeDeclaration(manifest.TreeBase, manifest.BootstrapSourceID, owners[0].Named(), owners[0]),
		nil,
	)
	known := unknown.OutputChanged(
		manifest.TreeBase, manifest.BootstrapSourceID, manifest.Reference{NamedResource: owners[0].Named()}, owners[0],
	).Known
	assert.Equal(t, known, false)
	assert.Equal(t, len(changes.declarations), 0)
}

func TestWithDeclarations_ProducerOwnedRawIsUnknown(t *testing.T) {
	t.Parallel()
	stores := [2]*store.Store{store.New(), store.New()}
	child := &manifest.Kustomization{Name: "child", Namespace: "apps"}
	owner := manifest.NamedResource{
		Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: "apps", Name: "parent",
	}
	for _, st := range stores {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: fstest.MapFS{}},
		)
		st.SetDiscoveryIndex(&manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				child.Named(): {Productions: []manifest.Production{{Owner: owner, Source: manifest.BootstrapSourceID}}},
			},
		})
		st.AddObject(child)
	}
	changes, err := Qualify(
		t.Context(),
		&Set{paths: map[string][2]filePresence{}},
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	frozen, err := changes.WithDeclarations(
		t.Context(), &DeclarationInputs{Stores: [2]*store.Store{
			stores[0],
			stores[1],
		}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
	)
	assert.NoError(t, err)
	assert.Equal(
		t,
		frozen.OppositeDeclaration(manifest.TreeBase, manifest.BootstrapSourceID, child.Named(), child),
		nil,
	)
	known := frozen.OutputChanged(
		manifest.TreeBase,
		manifest.BootstrapSourceID,
		manifest.Reference{NamedResource: child.Named()},
		child,
	).Known
	assert.Equal(t, known, false)
}

func TestWithDeclarations_DoesNotRetainSourceCaptures(t *testing.T) {
	t.Parallel()
	stores := [2]*store.Store{store.New(), store.New()}
	inputs := [2]*store.SourceArtifact{}
	for side, st := range stores {
		reads := &store.ReadSet{}
		reads.Init(st, manifest.BootstrapSourceID, nil)
		t.Cleanup(reads.Close)
		inputs[side] = &store.SourceArtifact{
			LocalPath: t.TempDir(),
			FS:        fstest.MapFS{},
			Reads:     reads,
			Metadata: map[string]string{
				"key": "original",
			},
			Warnings: []manifest.Warning{{Detail: []string{"original"}}},
		}
		st.SetArtifact(manifest.BootstrapSourceID, inputs[side])
	}
	qualified, err := Qualify(
		t.Context(),
		&Set{paths: map[string][2]filePresence{}},
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for _, other := range []*store.Store{stores[1], nil} {
		frozen, err := qualified.WithDeclarations(
			t.Context(), &DeclarationInputs{Stores: [2]*store.Store{
				stores[0],
				other,
			}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
		)
		assert.NoError(t, err)
		delta, descriptors, _ := frozen.ForSource(manifest.BootstrapSourceID)
		for side, snapshot := range descriptors {
			assert.Equal(t, snapshot, frozen.origins[side])
			assert.FatalIf(
				t,
				snapshot == nil || snapshot.Reads != nil || snapshot.ContentFingerprint != nil,
				"%v",
				"source capture retained in frozen comparison",
			)
			assert.FatalIf(t, snapshot == inputs[side], "%v", "source descriptor was borrowed")
			snapshot.Metadata["key"] = "private"
			snapshot.Warnings[0].Detail[0] = "private"
			assert.Equal(t, inputs[side].Metadata["key"], "original")
			assert.Equal(t, inputs[side].Warnings[0].Detail[0], "original")
		}
		_, snapshots, _ := delta.ForSource(manifest.BootstrapSourceID)
		for _, snapshot := range snapshots {
			assert.FatalIf(t, snapshot != nil && snapshot.Reads != nil, "%v", "source delta retained a capture")
		}
	}
}

func TestWithDeclarations_PreparedProduction(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                     string
		output, foreign, missing bool
	}{
		{name: "same output"},
		{name: "unknown spec", output: true},
		{name: "foreign source", foreign: true},
		{name: "missing opposite preparation", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testWithDeclarationsPreparedProductionCase(t, &tc)
		},
		)
	}
}

func TestWithDeclarations_PreparedNamespaceMove(t *testing.T) {
	t.Parallel()
	stores := [2]*store.Store{store.New(), store.New()}
	source := (&manifest.GitRepository{Name: "package", Namespace: "flux-system"}).Named()
	owner := (&manifest.Kustomization{Name: "package", Namespace: "flux-system"}).Named()
	var prepared [2]map[manifest.NamedResource]store.Child
	var children [2]*manifest.Kustomization
	for side, namespace := range []string{"before", "after"} {
		input := &store.SourceArtifact{
			LocalPath: t.TempDir(),
			Provider:  store.ProviderCommit,
			Content:   namespace,
			FS: fstest.MapFS{
				"kustomization.yaml": {Data: []byte(manifesttest.YAML(types.Kustomization{Namespace: namespace}))},
			},
		}
		stores[side].SetArtifact(source, input)
		child := &manifest.Kustomization{Name: "child", Namespace: namespace, Path: "./workload"}
		children[side] = child
		prepared[side] = map[manifest.NamedResource]store.Child{
			child.Named(): {
				Obj:         child,
				Productions: []manifest.Production{{Owner: owner, Source: source, File: "kustomization.yaml"}},
			},
		}
	}
	changes, err := Qualify(
		t.Context(), &Set{paths: map[string][2]filePresence{}},
		SourcePair{Stores: stores}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for _, complete := range []bool{false, true} {
		input := prepared
		if !complete {
			input[1] = nil
		}
		refined, err := changes.WithDeclarations(t.Context(), &DeclarationInputs{Stores: stores, Prepared: input})
		assert.NoError(t, err)
		for side, child := range children {
			known := complete || side == 0
			key := comparisonKey{source: source, owner: child.Named(), input: child.Named()}
			got, found := refined.declarations[key]
			assert.Equal(t, found, known)
			assert.Equal(t, got.changed, known)
			assert.Equal(t, got.objects[1-side], nil)
			if known {
				assert.Equal(t, got.objects[side], manifest.BaseManifest(child))
			}
			assert.Equal(t, stores[side].GetDeclaration(child.Named()), nil)
		}
	}
}

func TestWithReaders_UnchangedAncestorOutput(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		output, missing bool
	}{
		{name: "reconciliation field"},
		{name: "render field", output: true},
		{name: "unprepared ancestor", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stores := [2]*store.Store{store.New(), store.New()}
			indexes := [2]*manifest.DiscoveryIndex{}
			parent := manifest.NamedResource{
				Group:     manifest.FluxKustomizeDomain,
				Kind:      manifest.KindKustomization,
				Namespace: "apps",
				Name:      "parent",
			}
			child := parent
			child.Name = "child"
			for side, st := range stores {
				input := fstest.MapFS{}
				st.SetArtifact(
					manifest.BootstrapSourceID,
					&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: input},
				)
				spec := map[string]any{"path": "./app", "timeout": []string{"1m", "2m"}[side]}
				if tc.output && side == 1 {
					spec["path"] = "./other"
				}
				declaration := manifesttest.Document(
					&metav1.PartialObjectMetadata{
						APIVersion: kustomizev1.GroupVersion.String(),
						Kind:       parent.Kind,
						Name:       parent.Name,
						Namespace:  parent.Namespace,
					},
				)
				declaration["spec"] = spec
				doc := declaration
				data, err := json.Marshal(doc)
				assert.NoError(t, err)
				input["parent.yaml"] = &fstest.MapFile{Data: data}
				childDoc, err := manifest.ObjectDocument(
					child,
					&manifest.Kustomization{Name: child.Name, Namespace: child.Namespace},
				)
				assert.NoError(t, err)
				data, err = json.Marshal(childDoc)
				assert.NoError(t, err)
				input["child.yaml"] = &fstest.MapFile{Data: data}
				indexes[side] = &manifest.DiscoveryIndex{
					Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
						parent: {File: "parent.yaml", Authored: parent},
						child:  {File: "child.yaml", Authored: child, Parent: parent},
					},
					CompleteSources: map[manifest.NamedResource]bool{manifest.BootstrapSourceID: true},
				}
				st.SetDiscoveryIndex(indexes[side])
				if !tc.missing || side == 0 {
					st.AddObject(&manifest.Kustomization{Name: parent.Name, Namespace: parent.Namespace}, doc)
				}
			}
			changes, err := Qualify(
				t.Context(),
				&Set{paths: map[string][2]filePresence{"parent.yaml": {}}},
				SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			changes, err = changes.WithReaders(
				t.Context(),
				[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
				[2]map[manifest.NamedResource]inputprojection.Projection{},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			_, retained := changes.declarations[comparisonKey{source: manifest.BootstrapSourceID, owner: child, input: child}]
			assert.Equal(t, retained, false)
			changes, err = changes.WithDeclarations(
				t.Context(), &DeclarationInputs{Stores: [2]*store.Store{
					stores[0],
					stores[1],
				}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
			)
			assert.NoError(t, err)
			changes, err = changes.WithReaders(
				t.Context(),
				[2]*manifest.DiscoveryIndex{indexes[0], indexes[1]},
				[2]map[manifest.NamedResource]inputprojection.Projection{},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			delta, _, _ := changes.ForSource(manifest.BootstrapSourceID)
			inputs := maps.Collect(delta.Inputs(manifest.NamedResource{}))
			_, found := inputs[child]
			assert.Equal(t, found, tc.output || tc.missing)
			_, found = inputs[parent]
			assert.Equal(t, found, tc.output || tc.missing)
		})
	}
}

func TestWithDeclarations_EffectiveInputApplicability(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{
		"unchanged", "unused", "used", "missing projection", "withdrawn projection", "invalidated", "replaced reader",
	} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testWithDeclarationsEffectiveInputApplicabilityCase(t, scenario)
		})
	}
}

type declarationInputFixture struct {
	stores      [2]*store.Store
	indexes     [2]*manifest.DiscoveryIndex
	projections [2]map[manifest.NamedResource]inputprojection.Projection
	owners      [2]*manifest.Kustomization
	inputs      [2]*manifest.ConfigMap
}

func newDeclarationInputFixture(t *testing.T, scenario string) declarationInputFixture {
	t.Helper()
	f := declarationInputFixture{stores: [2]*store.Store{store.New(), store.New()}}
	inputID := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	for side, st := range f.stores {
		input := fstest.MapFS{"app/kustomization.yaml": {Data: []byte(manifesttest.Resources())}}
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: input},
		)
		f.owners[side] = &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "./app"}
		f.owners[side].PostBuild = &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: inputID.Kind, Name: inputID.Name}},
		}
		value := []string{"old", "new"}[side]
		if scenario == "unchanged" {
			value = "old"
		}
		f.inputs[side] = &manifest.ConfigMap{
			Name: inputID.Name, Namespace: inputID.Namespace,
			Data: map[string]any{"OTHER": "same", "CHANGED": value},
		}
		st.AddObject(f.inputs[side])
		st.AddObject(f.owners[side])
		projection := inputprojection.Projection{
			Substitutions: &inputprojection.Substitutions{Declared: f.owners[side]},
			Inputs: []inputprojection.Binding{{
				Reference: manifest.Reference{NamedResource: inputID},
				Facts:     store.ReferenceFacts{Data: f.inputs[side]},
			}},
		}
		if scenario != "missing projection" || side != 1 {
			f.projections[side] = map[manifest.NamedResource]inputprojection.Projection{
				f.owners[side].Named(): projection,
			}
		}
		doc, err := manifest.ObjectDocument(f.owners[side].Named(), f.owners[side])
		assert.NoError(t, err)
		data, err := json.Marshal(doc)
		assert.NoError(t, err)
		input["reader.yaml"] = &fstest.MapFile{Data: data}
		f.indexes[side] = &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				f.owners[side].Named(): {File: "reader.yaml", Authored: f.owners[side].Named()},
			},
			CompleteSources: map[manifest.NamedResource]bool{manifest.BootstrapSourceID: true},
		}
		st.SetDiscoveryIndex(f.indexes[side])
	}
	return f
}

func testWithDeclarationsOneSidedInputCase(t *testing.T, testCaseInput *struct {
	name string

	side     int
	changed  bool
	produced bool
},
) {
	t.Helper()

	stores := [2]*store.Store{store.New(), store.New()}
	input := &manifest.OCIRepository{Name: "chart", Namespace: "apps"}
	input.URL = "oci://fixture.invalid/chart"
	for side, st := range stores {
		files := fstest.MapFS{}
		if side == testCaseInput.side {
			files["input.yaml"] = manifesttest.ManifestFile(&sourcev1.OCIRepository{
				Name:      "chart",
				Namespace: "apps",
				Spec:      sourcev1.OCIRepositorySpec{URL: "oci://fixture.invalid/chart"},
			})
			production := manifest.Production{
				Authored: input.Named(),
				Source:   manifest.BootstrapSourceID,
				File:     "input.yaml",
			}
			if testCaseInput.produced {
				production.Owner = manifest.NamedResource{Kind: manifest.KindHelmRelease, Name: "emitter"}
			}
			st.SetDiscoveryIndex(&manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					input.Named(): {Productions: []manifest.Production{production}},
				},
			})
			st.AddObject(input)
		}
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files},
		)
	}
	paths := map[string][2]filePresence{}
	if testCaseInput.changed {
		paths["input.yaml"] = [2]filePresence{}
	}
	changes, err := Qualify(
		t.Context(),
		&Set{paths: paths},
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	frozen, err := changes.WithDeclarations(
		t.Context(), &DeclarationInputs{Stores: [2]*store.Store{
			stores[0],
			stores[1],
		}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
	)
	assert.NoError(t, err)
	delta, _, _ := frozen.ForSource(manifest.BootstrapSourceID)
	got := maps.Collect(delta.Inputs(manifest.NamedResource{}))
	want := map[manifest.NamedResource]InputChange{}
	if testCaseInput.changed && !testCaseInput.produced {
		want[input.Named()] = InputChange{File: "input.yaml"}
	}
	assert.Diff(t, got, want)
	original, _, _ := changes.ForSource(manifest.BootstrapSourceID)
	assert.Equal(t, len(maps.Collect(original.Inputs(manifest.NamedResource{}))), 0)
}

func testWithDeclarationsPreparedProductionCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		output  bool
		foreign bool
		missing bool
	},
) {
	t.Helper()

	stores := [2]*store.Store{store.New(), store.New()}
	var prepared [2]map[manifest.NamedResource]store.Child
	var children [2]*manifest.Kustomization
	source := manifest.BootstrapSourceID
	if testCaseInput.foreign {
		source = manifest.NamedResource{
			Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "foreign",
		}
	}
	owner := manifest.NamedResource{
		Group: manifest.HelmReleaseDomain, Kind: manifest.KindHelmRelease, Namespace: "apps", Name: "parent",
	}
	for side, st := range stores {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: t.TempDir(),
				FS:        fstest.MapFS{"app/kustomization.yaml": {Data: []byte(manifesttest.Resources())}},
			},
		)
		children[side] = &manifest.Kustomization{Name: "child", Namespace: "apps", Path: "./app"}
		id := children[side].Named()
		st.SetDiscoveryIndex(&manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				id: {Productions: []manifest.Production{{Owner: owner, Source: source}}},
			},
		})
		st.AddObject(&manifest.Kustomization{Name: id.Name, Namespace: id.Namespace, Path: "./raw"})
		value := 0
		if testCaseInput.output {
			value = side
		}
		doc := manifesttest.Document(manifesttest.Kustomization(id.Namespace, id.Name, "./app"))
		doc["spec"].(map[string]any)["unknown"] = value
		prepared[side] = map[manifest.NamedResource]store.Child{id: {Obj: children[side], Doc: doc}}
	}
	if testCaseInput.missing {
		prepared[1] = nil
	}
	changes, err := Qualify(
		t.Context(),
		&Set{paths: map[string][2]filePresence{}},
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	frozen, err := changes.WithDeclarations(
		t.Context(),
		&DeclarationInputs{Stores: [2]*store.Store{stores[0], stores[1]}, Prepared: prepared},
	)
	assert.NoError(t, err)
	for side, child := range children {
		comparison7 := frozen.OutputChanged(
			manifest.TreeSide(side), source, manifest.Reference{NamedResource: child.Named()}, child,
		)
		changed, known := comparison7.Changed, comparison7.Known
		var opposite manifest.BaseManifest
		if !testCaseInput.foreign && !testCaseInput.missing {
			opposite = children[1-side]
		}
		assert.Equal(
			t,
			frozen.OppositeDeclaration(manifest.TreeSide(side), source, child.Named(), child),
			opposite,
		)
		assert.Equal(t, known, !testCaseInput.foreign && !testCaseInput.missing)
		assert.Equal(t, changed, testCaseInput.output)
	}
}

func testWithDeclarationsEffectiveInputApplicabilityCase(t *testing.T, scenario string) {
	t.Helper()

	f := newDeclarationInputFixture(t, scenario)
	inputID := f.inputs[0].Named()
	raw := &Set{}
	if scenario != "unused" && scenario != "withdrawn projection" {
		raw.paths = map[string][2]filePresence{"settings.yaml": {}}
	}
	changes, err := Qualify(
		t.Context(),
		raw,
		SourcePair{Stores: [2]*store.Store{f.stores[0], f.stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	changes, err = changes.WithReaders(t.Context(), f.indexes, f.projections, manifest.WorkScope{})
	assert.NoError(t, err)
	switch scenario {
	case "replaced reader":
		inputID.Name = "different-settings"
		for side, owner := range f.owners {
			replacement := *owner
			replacement.PostBuild = &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: inputID.Kind, Name: inputID.Name}},
			}
			f.owners[side] = &replacement
			f.stores[side].AddObject(&replacement)
			f.stores[side].AddObject(&manifest.ConfigMap{
				Name: inputID.Name, Namespace: inputID.Namespace, Data: f.inputs[side].Data,
			})
		}
	case "withdrawn projection":
		var refreshed [2]*manifest.DiscoveryIndex
		for side, index := range f.indexes {
			refreshed[side] = &manifest.DiscoveryIndex{CompleteSources: index.CompleteSources}
		}
		changes, err = changes.WithReaders(t.Context(), refreshed,
			[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
		assert.NoError(t, err)
	}
	var frozen *Set
	var reads int
	resolve := func(_ context.Context, side int, plan *inputprojection.Substitutions) (any, error) {
		reads++
		assert.Equal(t, plan, f.projections[side][f.owners[side].Named()].Substitutions)
		name := "OTHER"
		if scenario == "used" {
			name = "CHANGED"
		}
		return f.inputs[side].Value(name)
	}
	freeze := func(ctx context.Context) {
		var err error
		frozen, err = changes.WithDeclarations(
			ctx, &DeclarationInputs{Stores: f.stores, Resolve: resolve},
		)
		assert.NoError(t, err)
	}
	if scenario == "invalidated" {
		captured, invalidated := make(chan struct{}), make(chan struct{})
		tasks := task.NewBounded(2)
		tasks.Go(t.Context(), "freeze", func(ctx context.Context) {
			close(captured)
			<-invalidated
			freeze(ctx)
		})
		tasks.Go(t.Context(), "invalidate", func(context.Context) {
			<-captured
			replacement := *f.inputs[1]
			replacement.Data = maps.Clone(replacement.Data)
			replacement.Data["OTHER"] = "changed after projection"
			f.stores[1].AddObject(&replacement)
			close(invalidated)
		})
		tasks.BlockTillDone()
		assert.Equal(t, tasks.Failures(), int64(0))
	} else {
		freeze(t.Context())
	}
	wantReads := 0
	if scenario == "used" || scenario == "unused" {
		wantReads = 2
	}
	assert.Equal(t, reads, wantReads)
	for side, owner := range f.owners {
		for ref := range manifest.References(owner, manifest.ReferenceRelations) {
			if ref.NamedResource != inputID {
				continue
			}
			comparison := frozen.OutputChanged(
				manifest.TreeSide(side),
				manifest.BootstrapSourceID,
				ref,
				owner,
			)
			assert.Equal(t, comparison.Known, true)
			assert.Equal(t, comparison.Changed, scenario != "unused" && scenario != "unchanged")
		}
	}
}

func TestReferenceChanged_EncryptedSelectedKey(t *testing.T) {
	t.Parallel()
	const first = "ENC[AES256_GCM,data:one,iv:x,tag:y,type:str]"
	const second = "ENC[AES256_GCM,data:two,iv:x,tag:y,type:str]"
	for _, tc := range []struct {
		name           string
		values         [2]string
		known, changed bool
	}{
		{name: "ciphertext change", values: [2]string{first, second}},
		{name: "encrypted before", values: [2]string{first, "readable"}},
		{name: "encrypted after", values: [2]string{"readable", second}},
		{name: "readable change", values: [2]string{"before", "after"}, known: true, changed: true},
		{name: "readable equal", values: [2]string{"same", "same"}, known: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, kind := range []string{manifest.KindSecret, manifest.KindConfigMap} {
				t.Run(kind, func(t *testing.T) {
					t.Parallel()
					var inputs [2]declaration
					for side, value := range tc.values {
						var data manifest.BaseManifest = &manifest.ConfigMap{Name: "input", Namespace: "apps", Data: map[string]any{"chosen": value}}
						if kind == manifest.KindSecret {
							data = &manifest.Secret{
								Name:       "input",
								Namespace:  "apps",
								StringData: map[string]any{"chosen": value},
							}
						}
						inputs[side].object = data
					}
					comparison, err := referenceChanged(&manifest.Reference{Key: "chosen"}, &inputs)
					assert.NoError(t, err)
					assert.Equal(t, comparison.Known, tc.known)
					assert.Equal(t, comparison.Changed, tc.changed)
				})
			}
		})
	}
}
