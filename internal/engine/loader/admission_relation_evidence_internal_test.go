package loader

import (
	"maps"
	"reflect"
	"slices"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFilter_CurrentSideEvidenceAmbiguity(t *testing.T) {
	t.Parallel()
	source := &manifest.GitRepository{Name: "cluster", Namespace: "flux-system"}
	owner := &manifest.Kustomization{
		Name:      "apps",
		Namespace: "flux-system",
		Path:      "apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: source.Named().Kind, Name: source.Name},
	}
	head := store.New()
	for _, object := range []manifest.BaseManifest{source, owner} {
		head.AddObject(object)
	}
	current := &store.SourceArtifact{
		LocalPath: "/head",
		LocalRoot: "/head",
		Provider:  store.ProviderAlias,
		FS:        fstest.MapFS{"apps/cm.yaml": {Data: []byte("B\n")}},
	}
	head.SetArtifact(source.Named(), current)
	head.SetArtifact(manifest.BootstrapSourceID, current)
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		source.Named(): {
			File: "flux/source.yaml",
			Productions: []manifest.Production{
				{Source: manifest.BootstrapSourceID, File: "flux/source.yaml", Path: "/head/flux/source.yaml"},
			},
		},
		owner.Named(): {
			File: "flux/ks.yaml",
			Refs: []manifest.NamedResource{source.Named()},
			Productions: []manifest.Production{
				{Owner: owner.Named(), Source: source.Named(), File: "apps/cm.yaml", Path: "/head/apps/cm.yaml"},
			},
		},
	}, Claims: map[string][]manifest.NamedResource{"apps/": {owner.Named()}}, Readers: map[string][]manifest.FileReader{"apps/cm.yaml": {{Reader: owner.Named(), Source: source.Named()}}}}
	head.SetDiscoveryIndex(index)
	selectedNames := []string{source.Named().String(), owner.Named().String()}
	slices.Sort(selectedNames)
	var unqualified [2][]string
	for i, payload := range []string{"B\n", "A\n"} {
		before := store.New()
		for _, object := range []manifest.BaseManifest{source, owner} {
			before.AddObject(object)
		}
		input := &store.SourceArtifact{
			Provider:  store.ProviderInput,
			LocalPath: "/base",
			LocalRoot: "/base",
			FS:        fstest.MapFS{"apps/cm.yaml": {Data: []byte("A\n")}},
		}
		before.SetArtifact(manifest.BootstrapSourceID, input)
		before.SetArtifact(
			source.Named(),
			&store.SourceArtifact{
				Provider:  store.ProviderCommit,
				LocalPath: "/selected",
				LocalRoot: "/base",
				Key:       "committed",
				Content:   "committed",
				FS:        fstest.MapFS{"apps/cm.yaml": {Data: []byte(payload)}},
			},
		)
		paths, err := change.Detect(t.Context(), input, current, change.DetectConfig{})
		assert.NoError(t, err)
		assert.Diff(t, paths.Paths(), []string{"apps/cm.yaml"})
		unqualified[i] = newAdmission(
			t,
			admissionConfig{changes: paths, index: index, inventory: head, root: ""},
		).KeepNames()
		assert.Diff(t, unqualified[i], selectedNames)
		evidence, err := change.Qualify(
			t.Context(),
			paths,
			change.SourcePair{Stores: [2]*store.Store{before, head}},
			manifest.WorkScope{},
		)
		assert.NoError(t, err)
		got := newAdmission(t, admissionConfig{changes: evidence, index: index, inventory: head, root: ""}).KeepNames()
		want := []string{}
		if i == 1 {
			want = selectedNames
		}
		assert.Diff(t, got, want)
		t.Logf(
			"same current Store=%p/index=%p/current artifact=%p; bootstrap delta=%v; peer selected payload=%q; unqualified keep=%v; required paired keep=%v",
			head,
			index,
			current,
			paths.Paths(),
			payload,
			unqualified[i],
			got,
		)
	}
	assert.Diff(t, unqualified[0], unqualified[1])
}

func TestFilter_PrimaryRolesAndCycles(t *testing.T) {
	t.Parallel()
	st := store.New()
	source := &manifest.GitRepository{Name: "shared", Namespace: "apps"}
	a := &manifest.Kustomization{
		Name:      "a",
		Namespace: "apps",
		SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: source.Named().Kind, Name: source.Name},
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "from-b", Optional: true},
			},
		},
	}
	b := a.Clone()
	b.Name = "b"
	b.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "from-a", Optional: true},
		},
	}
	peer := a.Clone()
	peer.Name, peer.PostBuild = "unrelated", nil
	for _, object := range []manifest.BaseManifest{source, a, b, peer} {
		st.AddObject(object)
	}
	fromA := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "from-a"}
	fromB := fromA
	fromB.Name = "from-b"
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		a.Named(): {File: "a.yaml"}, b.Named(): {File: "b.yaml"}, peer.Named(): {File: "peer.yaml"},
		fromA: {Productions: []manifest.Production{{Owner: a.Named(), Source: manifest.BootstrapSourceID}}},
		fromB: {Productions: []manifest.Production{{Owner: b.Named(), Source: manifest.BootstrapSourceID}}},
	}}
	filter := newAdmission(
		t,
		admissionConfig{
			changes:   detectChanges(t, []string{"a.yaml"}, []string{"a.yaml"}),
			index:     index,
			inventory: st,
			root:      "/repo",
		},
	)
	filter.pending.Retire()
	fromAObject := &manifest.ConfigMap{Name: fromA.Name, Namespace: fromA.Namespace}
	fromBObject := &manifest.ConfigMap{Name: fromB.Name, Namespace: fromB.Namespace}
	prepared := make([]store.Child, 0, 3)
	prepared = append(
		prepared,
		store.Child{
			Obj:         fromAObject,
			Productions: []manifest.Production{{Owner: a.Named(), Source: manifest.BootstrapSourceID}},
		},
		store.Child{
			Obj:         fromBObject,
			Productions: []manifest.Production{{Owner: b.Named(), Source: manifest.BootstrapSourceID}},
		},
	)
	filter.prepare(selection.PrepareRequest{Invocation: true, Generation: prepared}, false)
	for _, child := range prepared {
		assert.Equal(t, st.GetDeclaration(child.Obj.Named()), nil)
	}
	assert.Diff(
		t,
		filter.roles(),
		map[manifest.NamedResource]role{
			a.Named():      primary,
			b.Named():      primary,
			fromA:          primary,
			fromB:          primary,
			source.Named(): kept,
		},
	)
	assert.Equal(t, filter.Reconcile(peer.Named()), false)

	c := a.Clone()
	c.Name = "c"
	c.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: fromA.Name, Optional: true},
		},
	}
	fromC := fromA
	fromC.Name = "from-c"
	b = b.Clone()
	b.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: fromC.Name, Optional: true},
		},
	}
	for _, object := range []manifest.BaseManifest{b, c} {
		st.AddObject(object)
	}
	next := *index
	next.Records = maps.Clone(index.Records)
	next.Records[c.Named()] = manifest.DiscoveryRecord{File: "c.yaml"}
	next.Records[fromC] = manifest.DiscoveryRecord{
		Productions: []manifest.Production{{Owner: c.Named(), Source: manifest.BootstrapSourceID}},
	}
	filter = newAdmission(
		t,
		admissionConfig{
			changes:   detectChanges(t, []string{"a.yaml"}, []string{"a.yaml"}),
			index:     &next,
			inventory: st,
			root:      "/repo",
		},
	)
	filter.pending.Retire()
	prepared = append(prepared, store.Child{
		Obj:         &manifest.ConfigMap{Name: fromC.Name, Namespace: fromC.Namespace},
		Productions: []manifest.Production{{Owner: c.Named(), Source: manifest.BootstrapSourceID}},
	})
	filter.prepare(selection.PrepareRequest{Invocation: true, Generation: prepared}, false)
	for _, child := range prepared {
		assert.Equal(t, st.GetDeclaration(child.Obj.Named()), nil)
	}
	assert.Diff(
		t,
		filter.roles(),
		map[manifest.NamedResource]role{
			a.Named():      primary,
			b.Named():      primary,
			c.Named():      primary,
			fromA:          primary,
			fromB:          primary,
			fromC:          primary,
			source.Named(): kept,
		},
	)
	assert.Equal(t, filter.Reconcile(peer.Named()), false)
}

func TestAdmission_ReplacesIndexedDeclarationBetweenEmissions(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	admitForTest(st, root)
	parent := &manifest.Kustomization{Name: "publisher", Namespace: "apps"}
	builder := &manifest.Kustomization{Name: "builder", Namespace: parent.Namespace}
	indexed := &manifest.Kustomization{Name: "indexed", Namespace: parent.Namespace, Path: "untouched"}
	emitted := indexed.Clone()
	st.AddObject(parent)
	st.AddObject(builder)
	l := New(st)
	t.Cleanup(l.Close)
	l.SourceRoot = root
	assert.NoError(t, l.Admit(t.Context(), root))
	l.Options.Changes = detectChanges(t, nil, nil)
	configureSelection(t, l, selection.Request{Changed: true, Roots: []manifest.NamedResource{parent.Named()}})
	publish := func(object *manifest.Kustomization) {
		t.Helper()
		input := supportedBuiltInputForTest(l, &BuiltInput{
			Root: "indexed-build", Owner: builder.Named(), Source: manifest.BootstrapSourceID,
		})
		status, _, err := l.RegisterBuilt(t.Context(), input, []store.Child{{Obj: object}})
		assert.NoError(t, err)
		assert.Equal(t, status, BuiltRegistered)
		record, _ := l.SelectionIndex().Lookup(indexed.Named())
		assert.Equal(t, record.Declaration, manifest.BaseManifest(object))
		assert.Equal(t, st.GetDeclaration(indexed.Named()), nil)
	}
	publish(indexed)
	var reads store.ReadSet
	reads.Init(st, parent.Named(), nil)
	t.Cleanup(reads.Close)
	var preparation *selection.Preparation
	t.Cleanup(func() { preparation.Retire() })
	request := selection.PrepareRequest{
		Preparation: &preparation, Reads: &reads, Owner: parent.Named(),
		Generation: []store.Child{{Obj: emitted}}, AwaitEmission: true, CompleteGeneration: true,
	}
	session := l.Options.Session
	_, accepted, err := session.Admit(t.Context(), selection.AdmissionOptions{
		Request: request, Stage: selection.Execution,
	})
	assert.NoError(t, err)
	assert.Equal(t, accepted, true)
	assert.Equal(t, st.GetDeclaration(indexed.Named()), nil)

	unchanged, err := session.Prepare(t.Context(), request)
	assert.NoError(t, err)
	assert.Equal(t, reflect.ValueOf(unchanged).Elem().FieldByName("reused").Bool(), true)
	unchanged.Retire()

	replacement := indexed.Clone()
	replacement.Path = "changed"
	publish(replacement)
	repeat, err := session.Prepare(t.Context(), request)
	assert.NoError(t, err)
	defer repeat.Retire()
	request.Preparation = nil
	fresh, err := session.Prepare(t.Context(), request)
	assert.NoError(t, err)
	defer fresh.Retire()
	assert.Diff(t, slices.Collect(repeat.Demands()), slices.Collect(fresh.Demands()))
	assert.Diff(t, repeat.Needed, fresh.Needed)
	assert.Diff(t, repeat.Ordinary, fresh.Ordinary)
	assert.Diff(t, repeat.Selected, fresh.Selected)
	assert.Diff(t, repeat.Dirty, fresh.Dirty)
	assert.Equal(t, reflect.ValueOf(repeat).Elem().FieldByName("reused").Bool(), false)
}
