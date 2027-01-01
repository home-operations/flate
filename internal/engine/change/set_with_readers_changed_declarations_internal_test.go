package change

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
	"testing/fstest"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestSet_WithReadersChangedDeclarations(t *testing.T) {
	t.Parallel()
	inputs := [2]*store.SourceArtifact{}
	indexes := [2]*manifest.DiscoveryIndex{}
	readers := [2]*digestReadFS{}
	changed := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "changed"}
	stable := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "stable"}
	for side := range inputs {
		readers[side] = &digestReadFS{FS: fstest.MapFS{
			"changed.yaml": {
				Data: []byte(
					manifesttest.YAML(
						manifesttest.ConfigMap(
							"",
							"changed",
							map[string]string{"value": "side-" + strconv.Itoa(side)},
						),
					),
				),
			},
			"stable.yaml": manifesttest.ManifestFile(
				manifesttest.ConfigMap("", "stable", map[string]string{"value": "same"}),
			),
		}}
		inputs[side] = &store.SourceArtifact{FS: readers[side]}
		indexes[side] = &manifest.DiscoveryIndex{
			Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				changed: {File: "changed.yaml"}, stable: {File: "stable.yaml"},
			},
			CompleteSources: map[manifest.NamedResource]bool{manifest.BootstrapSourceID: true},
		}
	}
	changes, err := Detect(t.Context(), inputs[0], inputs[1], DetectConfig{})
	assert.NoError(t, err)
	for side, reader := range readers {
		reader.opens.Store(0)
		completeTestInventory(t, changes, inputs[side], indexes[side])
	}
	qualified, err := changes.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			indexes[0],
			indexes[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	for _, reader := range readers {
		assert.Equal(t, reader.opens.Load(), int64(1))
	}
	comparison := qualified.DeclarationChanged(manifest.TreeHead, manifest.BootstrapSourceID, changed, nil)
	different, known := comparison.Changed, comparison.Known
	assert.Equal(t, different && known, true)
	known = qualified.DeclarationChanged(manifest.TreeHead, manifest.BootstrapSourceID, stable, nil).Known
	assert.Equal(t, known, false)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = changes.WithReaders(
		ctx, [2]*manifest.DiscoveryIndex{
			indexes[0],
			indexes[1],
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.FatalIf(t, !errors.Is(err, context.Canceled), "WithReaders error = %v, want canceled", err)
}

func TestSet_InputVisibilityAvailability(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	foreign := manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Name: "other"}
	empty := manifest.InputVisibility{Source: manifest.BootstrapSourceID, Root: ".", Complete: true}
	visible := empty
	visible.Inputs = map[manifest.NamedResource][]string{id: {"z.yaml", "a.yaml"}}
	incomplete := visible
	incomplete.Complete = false
	moved := visible
	moved.Root = "other"
	otherEmpty := empty
	otherEmpty.Root = "other"
	later := otherEmpty
	later.Inputs = map[manifest.NamedResource][]string{id: {"c.yaml", "b.yaml"}}
	noFiles := empty
	noFiles.Inputs = map[manifest.NamedResource][]string{id: nil}
	otherSource := visible
	otherSource.Source = foreign
	for _, tc := range []struct {
		name          string
		before, after []manifest.InputVisibility
		want          bool
	}{
		{"hidden", []manifest.InputVisibility{visible}, []manifest.InputVisibility{empty}, true},
		{"revealed", []manifest.InputVisibility{empty}, []manifest.InputVisibility{visible}, true},
		{"unchanged", []manifest.InputVisibility{visible}, []manifest.InputVisibility{visible}, false},
		{"missing", []manifest.InputVisibility{visible}, nil, false},
		{"incomplete_absence", []manifest.InputVisibility{visible}, []manifest.InputVisibility{incomplete}, false},
		{"incomplete_contribution", []manifest.InputVisibility{incomplete}, []manifest.InputVisibility{empty}, false},
		{"completed_empty", []manifest.InputVisibility{empty}, []manifest.InputVisibility{empty}, false},
		{"domain_move", []manifest.InputVisibility{visible, otherEmpty}, []manifest.InputVisibility{empty, moved}, false},
		{"overlap", []manifest.InputVisibility{later, visible}, []manifest.InputVisibility{noFiles, otherEmpty}, true},
		{"overlap_reversed", []manifest.InputVisibility{noFiles, otherEmpty}, []manifest.InputVisibility{visible, later}, true},
		{"unmatched_domain", []manifest.InputVisibility{visible, otherEmpty}, []manifest.InputVisibility{empty}, false},
		{"available_with_incomplete_domain", []manifest.InputVisibility{visible, {Source: manifest.BootstrapSourceID, Root: "other"}}, []manifest.InputVisibility{empty, otherEmpty}, true},
		{"foreign_duplicate", []manifest.InputVisibility{visible, otherSource}, []manifest.InputVisibility{empty, otherSource}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			set, err := Detect(
				t.Context(),
				&store.SourceArtifact{
					LocalPath: "/before/selected",
					LocalRoot: "/before",
					Provider:  store.ProviderAlias,
					FS:        fstest.MapFS{".krmignore": {Data: []byte("before")}},
				},
				&store.SourceArtifact{
					LocalPath: "/after/selected",
					LocalRoot: "/after",
					Provider:  store.ProviderAlias,
					FS:        fstest.MapFS{".krmignore": {Data: []byte("after")}},
				},
				DetectConfig{},
			)
			assert.NoError(t, err)
			indexes := [2]*manifest.DiscoveryIndex{{Visibility: tc.before}, {Visibility: tc.after}}
			resolved, err := set.WithReaders(
				t.Context(), [2]*manifest.DiscoveryIndex{
					indexes[0],
					indexes[1],
				},
				[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
			)
			assert.NoError(t, err)
			want := map[manifest.NamedResource]InputChange{}
			if tc.want {
				want[id] = InputChange{File: "a.yaml", Unbound: true}
			}
			assert.Diff(t, maps.Collect(resolved.Inputs(manifest.NamedResource{})), want)
			assert.Equal(t, len(maps.Collect(set.Inputs(manifest.NamedResource{}))), 0)
			assert.Diff(t, resolved.Paths(), []string{".krmignore"})
			for _, index := range indexes {
				index.Readers = map[string][]manifest.FileReader{
					"../a.yaml": {{Reader: id, Source: manifest.BootstrapSourceID}},
				}
			}
			bound, err := set.WithReaders(t.Context(), indexes,
				[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
			assert.NoError(t, err)
			if tc.want {
				want[id] = InputChange{File: "a.yaml"}
			}
			assert.Diff(t, maps.Collect(bound.Inputs(manifest.NamedResource{})), want)
			assert.Diff(t, later.Inputs[id], []string{"c.yaml", "b.yaml"})
		})
	}
}

func TestSet_WithReadersRequalification(t *testing.T) {
	t.Parallel()
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	oldReader := testutil.KustomizationID("apps", "old")
	newReader := testutil.KustomizationID("apps", "new")
	set := &Set{paths: map[string][2]filePresence{"removed.yaml": {}}}

	visible := manifest.InputVisibility{
		Source:   manifest.BootstrapSourceID,
		Root:     ".",
		Complete: true,
		Inputs:   map[manifest.NamedResource][]string{input: {"removed.yaml"}},
	}
	empty := manifest.InputVisibility{Source: manifest.BootstrapSourceID, Root: ".", Complete: true}
	before := &manifest.DiscoveryIndex{
		Visibility: []manifest.InputVisibility{visible},
		Readers: map[string][]manifest.FileReader{
			"removed.yaml": {{Reader: oldReader, Source: manifest.BootstrapSourceID}},
		},
	}
	after := &manifest.DiscoveryIndex{Visibility: []manifest.InputVisibility{empty}}
	first, err := set.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			before,
			after,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(first.Inputs(manifest.NamedResource{})),
		map[manifest.NamedResource]InputChange{input: {File: "removed.yaml"}, oldReader: {File: "removed.yaml"}},
	)
	next := &manifest.DiscoveryIndex{
		Visibility: []manifest.InputVisibility{visible},
		Readers: map[string][]manifest.FileReader{
			"removed.yaml": {{Reader: newReader, Source: manifest.BootstrapSourceID}},
		},
	}
	second, err := first.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			next,
			next,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(second.Inputs(manifest.NamedResource{})),
		map[manifest.NamedResource]InputChange{newReader: {File: "removed.yaml"}},
	)
	fresh, err := set.WithReaders(
		t.Context(),
		[2]*manifest.DiscoveryIndex{next, next},
		[2]map[manifest.NamedResource]inputprojection.Projection{},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(second.Inputs(manifest.NamedResource{})),
		maps.Collect(fresh.Inputs(manifest.NamedResource{})),
	)
	repeated, err := second.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			next,
			next,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(repeated.Inputs(manifest.NamedResource{})),
		maps.Collect(second.Inputs(manifest.NamedResource{})),
	)
	assert.Diff(
		t,
		maps.Collect(first.Inputs(manifest.NamedResource{})),
		map[manifest.NamedResource]InputChange{input: {File: "removed.yaml"}, oldReader: {File: "removed.yaml"}},
	)
	assert.Equal(t, before.Readers["removed.yaml"][0].Reader, oldReader)
	assert.Diff(t, before.Visibility[0].Inputs[input], []string{"removed.yaml"})
	frozen, err := first.WithDeclarations(
		t.Context(),
		&DeclarationInputs{Stores: [2]*store.Store{nil, nil}, Prepared: [2]map[manifest.NamedResource]store.Child{}},
	)
	assert.NoError(t, err)
	qualified, err := frozen.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			next,
			next,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(qualified.Inputs(manifest.NamedResource{})),
		maps.Collect(second.Inputs(manifest.NamedResource{})),
	)
}

func TestSet_WithReadersGeneratedInventory(t *testing.T) {
	t.Parallel()
	owner := &manifest.RawObject{
		APIVersion: manifest.SourceExtensionsDomain + "/v1beta1",
		Kind:       manifest.KindArtifactGenerator,
		Name:       "generator", Namespace: "apps",
	}
	child := owner.ExternalArtifact(metav1.ObjectMeta{Name: "output", Namespace: owner.Namespace})
	id := child.Named()
	var stores [2]*store.Store
	for side := range stores {
		stores[side] = store.New()
		stores[side].AddObject(owner)
		stores[side].SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: fstest.MapFS{}})
	}
	before := &store.SourceArtifact{Key: "apps/output", Content: "base", FS: fstest.MapFS{
		"app/file":  {Data: []byte("before")},
		"same/file": {Data: []byte("same")},
	}}
	after := &store.SourceArtifact{Key: before.Key, Content: "head", FS: fstest.MapFS{
		"app/file":  {Data: []byte("after")},
		"same/file": {Data: []byte("same")},
	}}
	emission := store.Emission{Complete: true, Children: []store.Child{{Obj: child}}}
	stores[0].RecordEmitted(owner.Named(), &emission, map[manifest.NamedResource]*store.SourceArtifact{id: before})
	stores[1].RecordEmitted(owner.Named(), &store.Emission{}, nil)

	index := &manifest.DiscoveryIndex{}
	inputs := [2]map[manifest.NamedResource]inputprojection.Projection{}
	first, err := Qualify(t.Context(), nil, SourcePair{Stores: stores}, manifest.WorkScope{})
	assert.NoError(t, err)
	first, err = first.WithReaders(t.Context(), [2]*manifest.DiscoveryIndex{index, index}, inputs, manifest.WorkScope{})
	assert.NoError(t, err)
	comparison, generated := first.CompareSource(id, manifest.TreeHead, nil, nil)
	assert.Equal(t, generated, true)
	assert.Equal(t, comparison, Comparison{})

	stores[1].RecordEmitted(owner.Named(), &store.Emission{Complete: true}, nil)
	for side, ordered := range [2][2]*store.Store{stores, {stores[1], stores[0]}} {
		changed, qualifyErr := Qualify(t.Context(), first, SourcePair{Stores: ordered}, manifest.WorkScope{})
		assert.NoError(t, qualifyErr)
		comparison, generated = changed.CompareSource(id, manifest.TreeSide(1-side), nil, nil)
		assert.Equal(t, generated, true)
		assert.Equal(t, comparison, Comparison{Known: true, Changed: true})
	}

	stores[1].RecordEmitted(owner.Named(), &emission, map[manifest.NamedResource]*store.SourceArtifact{id: after})
	qualified, err := Qualify(t.Context(), first, SourcePair{Stores: stores}, manifest.WorkScope{})
	assert.NoError(t, err)
	qualified, err = qualified.WithReaders(
		t.Context(),
		[2]*manifest.DiscoveryIndex{index, index},
		inputs,
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	_, snapshots, _ := qualified.ForSource(id)
	comparison, generated = qualified.CompareSource(id, manifest.TreeHead, snapshots[1], nil)
	assert.Equal(t, generated, true)
	assert.Equal(t, comparison, Comparison{Known: true, Changed: true})
	comparison, _ = qualified.CompareSource(id, manifest.TreeHead, snapshots[1],
		func(delta *Set) Comparison {
			return delta.ComparePaths(func(file string) bool { return file == "same/file" })
		})
	assert.Equal(t, comparison, Comparison{Known: true})
	comparison, _ = qualified.CompareSource(id, manifest.TreeHead, before, nil)
	assert.Equal(t, comparison, Comparison{})

	alias := &store.SourceArtifact{Provider: store.ProviderAlias, FS: after.FS}
	comparison, generated = qualified.CompareSource(id, manifest.TreeHead, alias, nil)
	assert.Equal(t, generated, false)
	assert.Equal(t, comparison, Comparison{})

	pending := (&manifest.ExternalArtifact{Name: "pending", Namespace: "apps"}).Named()
	indexed := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		pending: {Productions: []manifest.Production{
			{Owner: owner.Named()}, {Owner: pending}, {Owner: testutil.KustomizationID("apps", "structural")},
		}},
	}}
	qualified, err = Qualify(t.Context(), qualified, SourcePair{
		Stores: stores, Indexes: [2]*manifest.DiscoveryIndex{nil, indexed},
	}, manifest.WorkScope{})
	assert.NoError(t, err)
	assert.Equal(t, qualified.GeneratedSource(pending, manifest.TreeBase), true)
	assert.Diff(t, qualified.SourceMaterializers(pending, manifest.TreeHead), []manifest.NamedResource{owner.Named()})
	comparison, generated = qualified.CompareSource(pending, manifest.TreeHead, nil, nil)
	assert.Equal(t, generated, true)
	assert.Equal(t, comparison, Comparison{})

	assertGeneratedAbsenceGuards(t, stores[0], owner, child)
}

func assertGeneratedAbsenceGuards(
	t *testing.T,
	before *store.Store,
	owner *manifest.RawObject,
	child *manifest.ExternalArtifact,
) {
	t.Helper()
	id := child.Named()
	for _, tc := range []struct {
		name string
		want Comparison
	}{
		{name: "invalid inventory"},
		{name: "listed child"},
		{name: "present object"},
		{name: "absent producer", want: Comparison{Known: true, Changed: true}},
		{name: "alternate materializer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			peer := store.New()
			peer.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{FS: fstest.MapFS{}})
			next := store.Emission{Complete: true}
			if tc.name != "absent producer" {
				peer.AddObject(owner)
			}
			var reads store.ReadSet
			switch tc.name {
			case "invalid inventory":
				reads.Init(peer, owner.Named(), nil)
				t.Cleanup(reads.Retire)
				reads.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent)
				reads.Bind(&next)
			case "listed child":
				next.Children = []store.Child{{Obj: child, Generated: true}}
			}
			if tc.name != "absent producer" {
				peer.RecordEmitted(owner.Named(), &next, nil)
			}
			switch tc.name {
			case "invalid inventory":
				peer.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
					Content: "replacement",
					FS:      fstest.MapFS{},
				})
				current, ok := peer.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
				assert.FatalIf(
					t, !ok || !current.Complete || current.OutputReads.Valid(),
					"expected complete, invalid inventory",
				)
			case "listed child":
				current, ok := peer.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
				assert.FatalIf(t, !ok || len(current.Children) != 1, "expected the child in inventory")
				assert.Equal(t, current.Omits(id), false)
			case "present object":
				peer.AddObject(child)
			case "alternate materializer":
				alternate := *owner
				alternate.Name = "alternate"
				peer.AddObject(&alternate)
				peer.SetDiscoveryIndex(
					&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
						id: {Productions: []manifest.Production{{Owner: alternate.Named()}}},
					}},
				)
			}
			assert.Equal(t, peer.GetArtifact(id, store.ArtifactContent), store.Artifact(nil))
			paired, err := Qualify(
				t.Context(),
				nil,
				SourcePair{Stores: [2]*store.Store{before, peer}},
				manifest.WorkScope{},
			)
			assert.NoError(t, err)
			read, generated := paired.CompareSource(id, manifest.TreeHead, nil, nil)
			assert.Equal(t, generated, true)
			assert.Equal(t, read, tc.want)
		})
	}
}

func TestSet_InputVisibilityDuplicateSourcePolicy(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	foreign := manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Name: "foreign"}
	for _, reverse := range []bool{false, true} {
		for _, last := range []bool{false, true} {
			t.Run(fmt.Sprintf("reverse=%t/last=%t", reverse, last), func(t *testing.T) {
				t.Parallel()
				testSetInputVisibilityDuplicateSourcePolicyCase(
					t,
					testSetInputVisibilityDuplicateSourcePolicyCaseInputs{
						id:      &id,
						foreign: &foreign,
						reverse: &reverse,
						last:    &last,
					},
				)
			},
			)
		}
	}
}

func TestQualify_ReplacesBootstrapInputFacts(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	var stores [2]*store.Store
	for side := range stores {
		stores[side] = store.New()
		files := fstest.MapFS{".sourceignore": {}}
		if side == 0 {
			files["input.yaml"] = manifesttest.ManifestFile(manifesttest.ConfigMap("apps", "settings", nil))
		}
		stores[side].SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: t.TempDir(), FS: files},
		)
	}
	raw, err := Qualify(
		t.Context(),
		nil,
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	before := &manifest.DiscoveryIndex{
		Visibility: []manifest.InputVisibility{
			{
				Source:   manifest.BootstrapSourceID,
				Root:     ".",
				Complete: true,
				Inputs:   map[manifest.NamedResource][]string{id: {"input.yaml"}},
			},
		},
	}
	after := &manifest.DiscoveryIndex{
		Visibility: []manifest.InputVisibility{{Source: manifest.BootstrapSourceID, Root: ".", Complete: true}},
	}
	first, err := raw.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			before,
			after,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(
		t,
		maps.Collect(first.Inputs(manifest.NamedResource{})),
		map[manifest.NamedResource]InputChange{id: {File: "input.yaml", Unbound: true}},
	)
	reused, err := Qualify(
		t.Context(),
		first,
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	current, err := reused.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			after,
			after,
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Diff(t, maps.Collect(current.Inputs(manifest.NamedResource{})), map[manifest.NamedResource]InputChange{})
	for _, st := range stores {
		st.SetArtifact(
			manifest.BootstrapSourceID,
			&store.SourceArtifact{
				Provider:  store.ProviderInput,
				LocalPath: t.TempDir(),
				FS:        fstest.MapFS{"unchanged.txt": {Data: []byte("same")}},
			},
		)
	}
	replaced, err := Qualify(
		t.Context(),
		first,
		SourcePair{Stores: [2]*store.Store{stores[0], stores[1]}},
		manifest.WorkScope{},
	)
	assert.NoError(t, err)
	assert.Equal(t, replaced.Len(), 0)
	for file := range replaced.paths {
		for _, side := range []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead} {
			present, known := replaced.Present(side, file)
			assert.Equal(t, present || known, false)
		}
	}
	assert.Equal(t, len(maps.Collect(replaced.Inputs(manifest.NamedResource{}))), 0)
	assert.Diff(
		t,
		maps.Collect(first.Inputs(manifest.NamedResource{})),
		map[manifest.NamedResource]InputChange{id: {File: "input.yaml", Unbound: true}},
	)
}

type testSetInputVisibilityDuplicateSourcePolicyCaseInputs struct {
	id      *manifest.NamedResource
	foreign *manifest.NamedResource
	reverse *bool
	last    *bool
}

func testSetInputVisibilityDuplicateSourcePolicyCase(
	t *testing.T,
	testCaseInput testSetInputVisibilityDuplicateSourcePolicyCaseInputs,
) {
	t.Helper()

	body := []byte(manifesttest.YAML(manifesttest.ConfigMap("apps", "settings", nil)))
	before := fstest.MapFS{"a/input.yaml": {Data: body}, "b/input.yaml": {Data: body}, ".sourceignore": {}}
	after := maps.Clone(before)
	ignore := "a/input.yaml\n"
	if *testCaseInput.last {
		ignore += "b/input.yaml\n"
	}
	after[".sourceignore"] = &fstest.MapFile{Data: []byte(ignore)}
	left := []manifest.InputVisibility{
		{
			Source:   manifest.BootstrapSourceID,
			Root:     "a",
			Complete: true,
			Inputs:   map[manifest.NamedResource][]string{(*testCaseInput.id): {"a/input.yaml"}},
		},
		{
			Source:   manifest.BootstrapSourceID,
			Root:     "b",
			Complete: true,
			Inputs:   map[manifest.NamedResource][]string{(*testCaseInput.id): {"b/input.yaml"}},
		},
		{
			Source:   (*testCaseInput.foreign),
			Root:     ".",
			Complete: true,
			Inputs:   map[manifest.NamedResource][]string{(*testCaseInput.id): {"foreign.yaml"}},
		},
	}
	right := slices.Clone(left)
	right[0].Inputs = nil
	if *testCaseInput.last {
		right[1].Inputs = nil
	}
	if *testCaseInput.reverse {
		before, after, left, right = after, before, right, left
	}
	set, err := Detect(
		t.Context(),
		admitTestSource(
			t,
			&store.SourceArtifact{
				LocalPath: "/before/selected",
				LocalRoot: "/before",
				Provider:  store.ProviderAlias,
				FS:        before,
			},
		),
		admitTestSource(
			t,
			&store.SourceArtifact{
				LocalPath: "/after/selected",
				LocalRoot: "/after",
				Provider:  store.ProviderAlias,
				FS:        after,
			},
		),
		DetectConfig{},
	)
	assert.NoError(t, err)
	assert.Equal(t, set.Contains("a/input.yaml"), true)
	assert.Equal(t, len(maps.Collect(set.Inputs(manifest.NamedResource{}))), 0)
	resolved, err := set.WithReaders(
		t.Context(), [2]*manifest.DiscoveryIndex{
			{Visibility: left},
			{Visibility: right},
		},
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{},
	)
	assert.NoError(t, err)
	want := map[manifest.NamedResource]InputChange{}
	if *testCaseInput.last {
		want[(*testCaseInput.id)] = InputChange{File: "a/input.yaml", Unbound: true}
	}
	assert.Diff(t, maps.Collect(resolved.Inputs(manifest.NamedResource{})), want)
	reader := testutil.KustomizationID("apps", "reader")
	indexes := [2]*manifest.DiscoveryIndex{{Visibility: left}, {Visibility: right}}
	for _, index := range indexes {
		index.Readers = map[string][]manifest.FileReader{
			"../a/input.yaml": {{Reader: reader, Source: manifest.BootstrapSourceID}},
		}
	}
	bound, err := set.WithReaders(t.Context(), indexes,
		[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
	assert.NoError(t, err)
	want[reader] = InputChange{File: "a/input.yaml"}
	if *testCaseInput.last {
		want[*testCaseInput.id] = InputChange{File: "a/input.yaml"}
	}
	assert.Diff(t, maps.Collect(bound.Inputs(manifest.NamedResource{})), want)
}

func TestSet_DeclarationRemovals(t *testing.T) {
	t.Parallel()
	old := testutil.HelmReleaseID("web", "old")
	newID := testutil.HelmReleaseID("web", "new")
	onlyAdded := testutil.KustomizationID("web", "added")
	source := manifest.BootstrapSourceID
	set := &Set{removals: map[manifest.NamedResource]declarationRemovals{
		source: {records: map[manifest.NamedResource]declarationRemoval{
			newID: {authored: [2]bool{true, false}}, onlyAdded: {authored: [2]bool{true, false}},
			old: {authored: [2]bool{false, true}},
		}},
	}}
	assert.Diff(
		t,
		slices.Collect(set.DeclarationRemovals(manifest.TreeBase, source, nil, true)),
		[]manifest.NamedResource{newID},
	)
	assert.Diff(
		t,
		slices.Collect(set.DeclarationRemovals(manifest.TreeHead, source, nil, true)),
		[]manifest.NamedResource{old},
	)
	assert.Equal(t, len(slices.Collect(set.DeclarationRemovals(manifest.TreeHead, source, nil, false))), 0)

	input := &store.SourceArtifact{LocalPath: "/head"}
	set = &Set{removals: map[manifest.NamedResource]declarationRemovals{
		source: {
			inputs:  [2]*store.SourceArtifact{nil, input},
			records: map[manifest.NamedResource]declarationRemoval{old: {inventory: [2]bool{false, true}}},
		},
	}}
	assert.Diff(
		t,
		slices.Collect(set.DeclarationRemovals(manifest.TreeHead, source, input, false)),
		[]manifest.NamedResource{old},
	)
	assert.Equal(
		t,
		len(slices.Collect(set.DeclarationRemovals(manifest.TreeHead, source, &store.SourceArtifact{}, false))),
		0,
	)
}
