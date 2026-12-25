package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	corev1 "k8s.io/api/core/v1"
	kresource "sigs.k8s.io/kustomize/api/resource"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	kustomizationctrl "github.com/home-operations/flate/internal/engine/controllers/kustomization"
	"github.com/home-operations/flate/internal/engine/depwait"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOrchestrator_ParentOf(t *testing.T) {
	t.Parallel()
	id := testutil.HelmReleaseID("apps", "child")
	structural, rendered := testutil.KustomizationID(
		"flux-system",
		"structural",
	), testutil.KustomizationID(
		"flux-system",
		"rendered",
	)
	for _, tc := range []struct {
		name                       string
		structural, rendered, want bool
	}{
		{name: "none"},
		{name: "structural", structural: true, want: true},
		{name: "rendered", rendered: true, want: true},
		{name: "precedence", structural: true, rendered: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testOrchestratorParentOfCase(
				t,
				testOrchestratorParentOfCaseInputs{id: &id, structural: &structural, rendered: &rendered, tc: &tc},
			)
		},
		)
	}
	t.Run("minimum_accepted_owner", func(t *testing.T) {
		t.Parallel()
		testOrchestratorParentOfMinimumAcceptedOwner(t, &id)
	},
	)
	t.Run("empty_does_not_erase_owner", func(t *testing.T) {
		t.Parallel()
		testOrchestratorParentOfEmptyDoesNotEraseOwner(
			t,
			testOrchestratorParentOfEmptyDoesNotEraseOwnerInputs{id: &id, rendered: &rendered},
		)
	},
	)

	for _, proof := range []struct {
		name       string
		production manifest.Production
	}{
		{"empty", manifest.Production{}},
		{"self", manifest.Production{Owner: id}},
		{"authored", manifest.Production{Owner: rendered, Authored: id}},
		{"declaration", manifest.Production{Owner: rendered, Declaration: id}},
	} {
		t.Run(proof.name, func(t *testing.T) {
			t.Parallel()
			testOrchestratorParentOfCase2(t, testOrchestratorParentOfCase2Inputs{id: &id, proof: &proof})
		},
		)
	}
}

func TestOrchestrator_ParentOfEmittedChild(t *testing.T) {
	t.Parallel()
	owner := testutil.KustomizationID("apps", "parent")
	o, child := parentOfEmittedChildFixture(t, owner)
	parent, ok := o.store.Parent(child, o.index)
	assert.FatalIf(t, !ok || parent != owner, "parent=%v/%t want=%v", parent, ok, owner)
}

func BenchmarkOrchestrator_ParentOfEmittedChild(b *testing.B) {
	o, child := parentOfEmittedChildFixture(b, testutil.KustomizationID("apps", "parent"))
	work := func() { _, _ = o.store.Parent(child, o.index) }
	assert.Equal(b, testing.AllocsPerRun(10, work), float64(0))
	b.ReportAllocs()
	for b.Loop() {
		work()
	}
}

func parentOfEmittedChildFixture(tb testing.TB, owner manifest.NamedResource) (*Orchestrator, manifest.NamedResource) {
	tb.Helper()
	o := &Orchestrator{store: store.New(), index: indexForTest(nil)}
	child := testutil.HelmReleaseID("apps", "child")
	publishFixture(tb, o.store, owner, []manifest.NamedResource{child})
	return o, child
}

func acceptInputsForTest(t *testing.T, st *store.Store, id manifest.NamedResource, required []manifest.NamedResource) {
	t.Helper()
	reads := new(store.ReadSet)
	reads.Init(st, id, nil)
	reads.GetObject(id)
	for _, dep := range required {
		reads.GetObject(dep)
		reads.RequireData(dep)
	}
	reads.Accept(store.AssessmentReconciled)
	assert.Equal(t, reads.Valid(), true)
	reads.Retire()
	for range st.Sweep() {
	}
}

func TestSelection_CompletedReadClosure(t *testing.T) {
	t.Parallel()
	selected := &manifest.HelmRelease{Name: "selected", Namespace: "apps"}
	selected.ValuesFrom = []helmv2.ValuesReference{
		{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
		{Kind: manifest.KindSecret, Name: "unconsumed"},
	}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "required"}
	owner, optional, sibling := testutil.KustomizationID(
		"apps",
		"required-owner",
	), testutil.KustomizationID(
		"apps",
		"optional-owner",
	), testutil.KustomizationID(
		"apps",
		"sibling",
	)
	run := selectedRun(t, &Result{Failed: make(map[manifest.NamedResource]store.StatusInfo)})
	run.store.AddObject(selected)
	publishFixture(t, run.store, owner, []manifest.NamedResource{input})
	for _, id := range []manifest.NamedResource{selected.Named(), owner, optional, sibling} {
		if run.store.GetObject(id) == nil {
			run.store.AddObject(&manifest.Kustomization{Name: id.Name, Namespace: id.Namespace})
		}
		info := store.StatusInfo{Status: store.StatusFailed, Message: "failed " + id.Name}
		run.store.UpdateStatus(id, store.StatusInfo{Status: info.Status, Reason: info.Reason, Message: info.Message})
		run.Result.Failed[id] = info
	}
	setParentsForTest(
		run.Orchestrator,
		map[manifest.NamedResource]manifest.NamedResource{
			{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "optional"}: optional,
		},
	)
	acceptInputsForTest(t, run.store, selected.Named(), []manifest.NamedResource{input})
	projectedResults0, projectionErrors0 := Select(
		[]Rendered{run},
		&selection.FailuresError{Message: "raw failures"},
		[]manifest.NamedResource{selected.Named()},
		nil,
	)
	results, err, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	assert.Equal(t, err != nil, true)
	assert.NoError(t, remainder)
	assert.Equal(t, len(results[0].Failed), 2)
	for _, id := range []manifest.NamedResource{selected.Named(), owner} {
		_, failed := results[0].Failed[id]
		assert.Equal(t, failed, true)
	}
	for _, id := range []manifest.NamedResource{optional, sibling} {
		_, failed := results[0].Failed[id]
		assert.Equal(t, failed, false)
	}
	assert.Equal(t, len(results[0].Unrelated), 2)
}

func TestSelection_AcceptedFootprintReplacement(t *testing.T) {
	t.Parallel()
	st := store.New()
	obj := &manifest.HelmRelease{Name: "selected", Namespace: "apps"}
	st.AddObject(obj)
	first, second := manifest.NamedResource{
		Kind:      manifest.KindConfigMap,
		Namespace: "apps",
		Name:      "first",
	}, manifest.NamedResource{
		Kind:      manifest.KindSecret,
		Namespace: "apps",
		Name:      "second",
	}
	acceptInputsForTest(t, st, obj.Named(), []manifest.NamedResource{first})
	before := maps.Collect(st.RequiredInputs(obj.Named()))
	acceptInputsForTest(t, st, obj.Named(), []manifest.NamedResource{second})
	assert.Diff(t, maps.Collect(st.RequiredInputs(obj.Named())), map[manifest.NamedResource]bool{second: false})
	assert.Diff(t, before, map[manifest.NamedResource]bool{first: false})
	assert.Equal(t, len(maps.Collect(st.RequiredInputs(testutil.HelmReleaseID("apps", "absent")))), 0)
}

func TestSelection_SkippedHasNoConsumedPrerequisites(t *testing.T) {
	t.Parallel()
	st, tasks := store.New(), task.NewBounded(2)
	obj := &manifest.HelmRelease{Name: "selected", Namespace: "apps"}
	obj.Suspend = true
	obj.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "unconsumed"}}
	st.AddObject(obj)
	e := controllertest.NewExecution(base.New(st, tasks), obj.Named())
	e.Dispatch[*manifest.HelmRelease](
		t.Context(),
		manifest.DrainNone,
		t,
		func(t *testing.T, _ context.Context, _ *manifest.HelmRelease, _ manifest.DrainLevel) error {
			t.Helper()
			t.Fatal("suspended declaration reconciled")
			return nil
		},
	)
	e.Close()
	for range st.Sweep() {
	}
	assert.Equal(t, len(maps.Collect(st.RequiredInputs(obj.Named()))), 0)
	info, _ := st.GetStatus(obj.Named())
	assert.Equal(t, info.Outcome() == store.OutcomeSuspended, true)
}

func TestSelection_WithdrawsStaleRequiredFootprint(t *testing.T) {
	t.Parallel()
	st := store.New()
	obj := &manifest.Kustomization{Name: "reader", Namespace: "apps"}
	st.AddObject(obj)
	var reads store.ReadSet
	reads.Init(st, obj.Named(), nil)
	reads.GetObject(obj.Named())
	dependency := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "required", Namespace: "apps"}
	reads.RequireData(dependency)
	reads.Accept(store.AssessmentReconciled)
	defer reads.Retire()
	assert.Diff(t, maps.Collect(st.RequiredInputs(obj.Named())), map[manifest.NamedResource]bool{dependency: false})
	changed := obj.Clone()
	changed.Path = "changed"
	st.AddObject(changed)
	assert.Equal(t, len(maps.Collect(st.RequiredInputs(obj.Named()))), 0)
}

func TestSelection_AcceptedWarningWithdrawal(t *testing.T) {
	t.Parallel()
	obj := &manifest.Kustomization{Name: "selected", Namespace: "apps"}
	run := selectedRun(t, &Result{})
	run.store.AddObject(obj)
	first := new(store.ReadSet)
	first.Init(run.store, obj.Named(), nil)
	first.GetObject(obj.Named())
	first.AddWarning(
		manifest.Warning{Resource: obj.Named(), Category: manifest.WarnUnresolvedSubstitution, Message: "missing key"},
	)
	first.Accept(store.AssessmentReconciled)
	run.Result.Warnings = run.store.Warnings()
	projectedResults1, projectionErrors1 := Select([]Rendered{run}, nil, []manifest.NamedResource{obj.Named()}, nil)
	selected, err, _ := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
	assert.NoError(t, err)
	assert.Equal(t, len(selected[0].Warnings), 1)
	acceptInputsForTest(t, run.store, obj.Named(), nil)
	first.Retire()
	for range run.store.Sweep() {
	}
	run.Result.Warnings = run.store.Warnings()
	projectedResults2, projectionErrors2 := Select([]Rendered{run}, nil, []manifest.NamedResource{obj.Named()}, nil)
	selected, err, _ = projectedResults2, projectionErrors2.Selected, projectionErrors2.Remaining
	assert.NoError(t, err)
	assert.Equal(t, len(selected[0].Warnings), 0)
}

func TestDAGSweep_ClassifiesBeforeTermination(t *testing.T) {
	t.Parallel()
	st := store.New()
	parent, child, reader := &manifest.Kustomization{
		Name:      "parent",
		Namespace: "apps",
		Path:      "./apps",
	}, &manifest.Kustomization{
		Name:      "child",
		Namespace: "apps",
	}, &manifest.Kustomization{
		Name:      "reader",
		Namespace: "apps",
	}
	for _, object := range []manifest.BaseManifest{parent, child, reader} {
		st.AddObject(object)
	}
	st.UpdateStatus(child.Named(), store.StatusInfo{Status: store.StatusFailed, Reason: "", Message: "unwired"})
	o := &Orchestrator{
		store: st,
		index: indexForTest(
			map[manifest.NamedResource]string{parent.Named(): "root.yaml", child.Named(): "apps/child.yaml"},
		),
	}
	o.admission = discoveryAdmissionForTest(t, st, testutil.TempDir(t))
	o.controllers.Kustomization = kustomizationctrl.New(st, nil, nil)
	d := dagDispatcher{o}
	assert.Equal(t, len(d.Sweep(t.Context(), true)), 0)
	info, _ := st.GetStatus(child.Named())
	assert.Equal(t, info.Status, store.StatusFailed)
	st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	var reads store.ReadSet
	reads.Init(st, reader.Named(), nil)
	reads.GetStatus(child.Named())
	publications := 0
	u := st.AddListener(store.EventStatusUpdated, func(manifest.NamedResource, any) { publications++ }, false)
	defer u()
	assert.Diff(t, d.Sweep(t.Context(), true), []manifest.NamedResource{reader.Named()})
	info, _ = st.GetStatus(child.Named())
	assert.Equal(t, info.Status, store.StatusReady)
	assert.Equal(t, o.orphans[child.Named()], "unwired")
	assert.Equal(t, len(d.Sweep(t.Context(), true)), 0)
	assert.Equal(t, publications, 1)
	reads.Retire()
	for range st.Sweep() {
	}
}

func TestFinalize_InspectionDoesNotChangeStatus(t *testing.T) {
	t.Parallel()
	st := store.New()
	parent, child := &manifest.Kustomization{
		Name:      "parent",
		Namespace: "apps",
		Path:      "./apps",
	}, &manifest.Kustomization{
		Name:      "child",
		Namespace: "apps",
	}
	for _, object := range []manifest.BaseManifest{parent, child} {
		st.AddObject(object)
	}
	st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	st.UpdateStatus(child.Named(), store.StatusInfo{Status: store.StatusFailed, Reason: "", Message: "unwired"})
	o := &Orchestrator{
		cfg:   treeConfig{Config: Config{missing: depwait.NewMissingPolicy(nil)}},
		store: st,
		tasks: task.NewBounded(2),
		index: indexForTest(
			map[manifest.NamedResource]string{parent.Named(): "root.yaml", child.Named(): "apps/child.yaml"},
		),
	}
	publications := 0
	u := st.AddListener(store.EventStatusUpdated, func(manifest.NamedResource, any) { publications++ }, false)
	defer u()
	assert.Equal(t, o.finalize() != nil, true)
	info, _ := st.GetStatus(child.Named())
	assert.Equal(t, info.Status, store.StatusFailed)
	assert.Equal(t, publications, 0)
}

func TestDAGSweep_ProducerFailureAttribution(t *testing.T) {
	t.Parallel()
	st := store.New()
	producer, consumer := &manifest.Kustomization{
		Name:      "producer",
		Namespace: "apps",
		Path:      "./apps",
	}, &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
	}
	for _, object := range []manifest.BaseManifest{producer, consumer} {
		st.AddObject(object)
	}
	st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	failure := manifest.NewError(manifest.ErrInput, nil, "invalid yaml")
	index := indexForTest(map[manifest.NamedResource]string{producer.Named(): "root.yaml"})

	index.Readers = map[string][]manifest.FileReader{
		"apps/invalid.yaml": {{Reader: producer.Named(), Source: manifest.BootstrapSourceID}},
	}
	o := &Orchestrator{store: st, index: index}
	var reads store.ReadSet
	reads.Init(st, consumer.Named(), nil)
	reads.GetStatus(producer.Named())
	publications := 0
	u := st.AddListener(store.EventStatusUpdated, func(manifest.NamedResource, any) { publications++ }, false)
	defer u()
	st.UpdateFailure(producer.Named(), failure)
	d := dagDispatcher{o}
	assert.Diff(t, d.Sweep(t.Context(), true), []manifest.NamedResource{consumer.Named()})
	info, _ := st.GetStatus(producer.Named())
	assert.Equal(t, info.Status, store.StatusFailed)
	assert.Equal(t, info.Message, failure.Error())
	assert.Equal(t, len(d.Sweep(t.Context(), true)), 0)
	assert.Equal(t, publications, 1)
	reads.Retire()
	for range st.Sweep() {
	}
}

func TestDAGSweep_OrphanDecodeAttributionStable(t *testing.T) {
	t.Parallel()
	st := store.New()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "./apps"}
	orphan := &manifest.Kustomization{Name: "orphan", Namespace: "apps", Path: "./apps/orphan"}
	consumer := &manifest.Kustomization{Name: "consumer", Namespace: "apps"}
	for _, object := range []manifest.BaseManifest{parent, orphan, consumer} {
		st.AddObject(object)
	}
	st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	failure := manifest.NewError(manifest.ErrInput, nil, "invalid yaml")
	st.UpdateFailure(orphan.Named(), failure)
	index := indexForTest(
		map[manifest.NamedResource]string{parent.Named(): "root.yaml", orphan.Named(): "apps/orphan/ks.yaml"},
	)

	index.Readers = map[string][]manifest.FileReader{
		"apps/orphan/invalid.yaml": {{Reader: orphan.Named(), Source: manifest.BootstrapSourceID}},
	}
	o := &Orchestrator{store: st, index: index}
	publications := 0
	u := st.AddListener(store.EventStatusUpdated, func(manifest.NamedResource, any) { publications++ }, false)
	defer u()
	o.admission = discoveryAdmissionForTest(t, st, testutil.TempDir(t))
	o.controllers.Kustomization = kustomizationctrl.New(st, nil, nil)
	d := dagDispatcher{o}
	assert.Equal(t, len(d.Sweep(t.Context(), true)), 0)
	info, _ := st.GetStatus(orphan.Named())
	assert.Equal(t, info.Status, store.StatusReady)
	var reads store.ReadSet
	reads.Init(st, consumer.Named(), nil)
	reads.GetStatus(orphan.Named())
	assert.Equal(t, len(d.Sweep(t.Context(), true)), 0)
	assert.Equal(t, publications, 1)
	assert.Equal(t, reads.Valid(), true)
	reads.Retire()
	for range st.Sweep() {
	}
}

func TestRenderTrees_ChangedOnlyAndDiff_GeneratedInputs(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"edit", "move", "delete", "target", "key", "optional", "unrelated"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRenderTreesChangedOnlyAndDiffGeneratedInputsCase(
				t,
				&scenario,
			)
		},
		)
	}
}

type testOrchestratorParentOfCaseInputs struct {
	id         *manifest.NamedResource
	structural *manifest.NamedResource
	rendered   *manifest.NamedResource
	tc         *struct {
		name string

		structural bool
		rendered   bool
		want       bool
	}
}

func testOrchestratorParentOfCase(t *testing.T, testCaseInput testOrchestratorParentOfCaseInputs) {
	t.Helper()

	o := &Orchestrator{store: store.New(), index: indexForTest(nil)}
	if testCaseInput.tc.structural {
		o.index.Records[(*testCaseInput.id)] = manifest.DiscoveryRecord{Parent: (*testCaseInput.structural)}
	}
	if testCaseInput.tc.rendered {
		publishFixture(t, o.store, (*testCaseInput.rendered), []manifest.NamedResource{(*testCaseInput.id)})
	}
	got, ok := o.store.Parent((*testCaseInput.id), o.index)
	want := (*testCaseInput.rendered)
	if testCaseInput.tc.structural {
		want = (*testCaseInput.structural)
	}

	assert.FatalIf(
		t,
		ok != testCaseInput.tc.want || (ok && got != want),
		"parent = %s, %t, want %s, %t",
		got,
		ok,
		want,
		testCaseInput.tc.want,
	)
}

func testOrchestratorParentOfMinimumAcceptedOwner(
	t *testing.T,
	testCaseInput *manifest.NamedResource,
) {
	t.Helper()

	o := &Orchestrator{store: store.New(), index: indexForTest(nil)}
	a, z := testutil.KustomizationID("apps", "a"), testutil.KustomizationID("apps", "z")
	for _, owner := range []manifest.NamedResource{z, a} {
		publishFixture(t, o.store, owner, []manifest.NamedResource{(*testCaseInput)})
	}
	parent, ok := o.store.Parent((*testCaseInput), o.index)
	if !ok || parent != a || o.store.EmissionOwner((*testCaseInput)) != z {
		t.Fatalf(
			"parent=%v/%t content owner=%v, want %v/true and %v",
			parent,
			ok,
			o.store.EmissionOwner((*testCaseInput)),
			a,
			z,
		)
	}
	assert.Diff(t, o.store.Productions((*testCaseInput), nil), []manifest.Production{{Owner: a}, {Owner: z}})
	o.store.RecordEmitted(a, &store.Emission{Complete: true}, nil)
	parent, ok = o.store.Parent((*testCaseInput), o.index)

	assert.FatalIf(t, !ok || parent != z, "withdrawn parent=%v/%t, want %v/true", parent, ok, z)
}

type testOrchestratorParentOfEmptyDoesNotEraseOwnerInputs struct {
	id       *manifest.NamedResource
	rendered *manifest.NamedResource
}

func testOrchestratorParentOfEmptyDoesNotEraseOwner(
	t *testing.T,
	testCaseInput testOrchestratorParentOfEmptyDoesNotEraseOwnerInputs,
) {
	t.Helper()

	o := &Orchestrator{store: store.New(), index: indexForTest(nil)}
	o.index.Records[(*testCaseInput.id)] = manifest.DiscoveryRecord{
		Productions: []manifest.Production{{Owner: (*testCaseInput.rendered)}, {}},
	}
	parent, ok := o.store.Parent((*testCaseInput.id), o.index)

	assert.FatalIf(
		t,
		!ok || parent != (*testCaseInput.rendered),
		"parent=%v/%t, want %v/true",
		parent,
		ok,
		(*testCaseInput.rendered),
	)

	assert.Diff(
		t,
		o.store.Productions((*testCaseInput.id), o.index),
		[]manifest.Production{{}, {Owner: (*testCaseInput.rendered)}},
	)
}

type testOrchestratorParentOfCase2Inputs struct {
	id    *manifest.NamedResource
	proof *struct {
		name string

		production manifest.
				Production
	}
}

func testOrchestratorParentOfCase2(t *testing.T, testCaseInput testOrchestratorParentOfCase2Inputs) {
	t.Helper()

	o := &Orchestrator{store: store.New(), index: indexForTest(nil)}
	o.index.Records[(*testCaseInput.id)] = manifest.DiscoveryRecord{
		Productions: []manifest.Production{testCaseInput.proof.production},
	}
	parent, ok := o.store.Parent((*testCaseInput.id), o.index)

	assert.FatalIf(t, ok || parent != (manifest.NamedResource{}), "ineligible parent=%v/%t", parent, ok)

	assert.Diff(
		t,
		o.store.Productions((*testCaseInput.id), o.index),
		[]manifest.Production{testCaseInput.proof.production},
	)
}

func testRenderTreesChangedOnlyAndDiffGeneratedInputsCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	dirs := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	values := [2]string{"before", "after"}
	if (*testCaseInput) == "move" || (*testCaseInput) == "delete" ||
		(*testCaseInput) == "unrelated" {
		values[1] = "before"
	}
	if (*testCaseInput) == "key" {
		values[1] = "fallback"
	}
	for side, root := range dirs {
		testutil.WriteFile(
			t,
			root,
			"kustomization.yaml",
			manifesttest.Resources("flux/producer.yaml", "flux/consumer.yaml", "flux/sibling.yaml"),
		)
		target, key, file := "settings", "VALUE", "generator.env"
		if side == 1 {
			switch *testCaseInput {
			case "move":
				file = "moved.env"
			case "target":
				target = "renamed-settings"
			case "key":
				key = "OTHER"
			}
		}
		generator := types.ConfigMapArgs{Name: target}
		if side == 1 && *testCaseInput == "delete" {
			generator.LiteralSources = []string{"VALUE=before"}
		} else {
			generator.EnvSources = []string{file}
			testutil.WriteFile(t, root, "producer/"+file, key+"="+values[side]+"\n")
		}
		testutil.WriteFile(t, root, "producer/kustomization.yaml", manifesttest.YAML(types.Kustomization{
			Namespace:          "flux-system",
			GeneratorOptions:   &types.GeneratorOptions{DisableNameSuffixHash: true},
			ConfigMapGenerator: []types.ConfigMapArgs{generator},
		}))
		for _, name := range []string{"producer", "consumer", "sibling"} {
			ownerInput := manifesttest.KustomizationFrom(
				"flux-system",
				name,
				"./"+name,
				manifesttest.GitSource("", "flux-system"),
			)
			if name == "consumer" {
				ownerInput.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, target)
				ownerInput.Spec.PostBuild.SubstituteFrom[0].Optional = *testCaseInput == "optional"
			}
			testutil.WriteManifests(t, root, "flux/"+name+".yaml", ownerInput)
		}
		testutil.WriteFile(t, root, "consumer/kustomization.yaml", manifesttest.Resources("result.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"consumer/result.yaml",
			manifesttest.ConfigMap("", "result", map[string]string{"value": "${VALUE:=fallback}"}),
		)
		testutil.WriteFile(t, root, "sibling/kustomization.yaml", manifesttest.Resources("result.yaml"))
		testutil.WriteManifests(t, root, "sibling/result.yaml", manifesttest.ConfigMap("", "untouched", nil))
		if (*testCaseInput) == "unrelated" {
			testutil.WriteFile(t, root, "notes.txt", fmt.Sprintf("revision %d\n", side))
		}
	}
	testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTail(
		t,
		&testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailInputs{
			dirs:          &dirs,
			testCaseInput: &testCaseInput,
			values:        &values,
		},
	)
}

func testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTail(
	t *testing.T,
	tailCaseInput *testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailInputs,
) {
	t.Helper()
	for side, root := range tailCaseInput.dirs {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{{ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, Path: root, RepoRoot: root}},
			Config{RecordWork: true, Concurrency: 2},
		)
		assert.NoError(t, err)
		tailCaseInput.full[side] = outputByParent(runs[0].Result.Manifests)
	}
	cache := cachetest.New(t, "", sourcecache.New)
	var previous [2]string
	testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailSegment(t, &tailCaseInput, &cache, &previous)
}

type testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailInputs struct {
	dirs          *[2]string
	testCaseInput **string
	values        *[2]string
	full          [2]map[manifest.NamedResource][]map[string]any
}

func testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailSegment(
	t *testing.T,
	tailCaseInput **testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailInputs,
	cache **sourcecache.Cache,
	previous *[2]string,
) {
	t.Helper()
	for run, state := range []string{"cold", "edited-replay"} {
		cfg := treeConfig{RecordWork: true, Cache: (*cache), Concurrency: 2}
		renderedTrees1, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				{
					Path:            (*tailCaseInput).dirs[0],
					RepoRoot:        (*tailCaseInput).dirs[0],
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
					Input:           cfg.BaseInput,
					BaseInput:       cfg.Input,
					ExternalChanges: cfg.ExternalChanges,
				},
				{
					Path:            (*tailCaseInput).dirs[1],
					RepoRoot:        (*tailCaseInput).dirs[1],
					ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
					Input:           cfg.Input,
					BaseInput:       cfg.BaseInput,
					ExternalChanges: cfg.ExternalChanges,
				},
			},
			cfg.Config,
		)
		baseline, head := renderedTrees1[0], renderedTrees1[1]
		assert.NoError(t, err)
		for side, rendered := range []Rendered{baseline, head} {
			assertGeneratedInputWork(
				t,
				&rendered,
				generatedInputWork{
					root:     (*tailCaseInput).dirs[side],
					side:     side,
					run:      run,
					scenario: *(*(*tailCaseInput).testCaseInput),
					full:     (*tailCaseInput).full[side],
				},
			)
			producer := testutil.KustomizationID("flux-system", "producer")
			consumer := testutil.KustomizationID("flux-system", "consumer")
			sibling := testutil.KustomizationID("flux-system", "sibling")
			want := generatedInputExpectedOwners(
				**(*tailCaseInput).testCaseInput,
				[]manifest.NamedResource{producer, consumer},
				rendered.entryBinding.Producer,
			)
			var got []manifest.NamedResource
			for id, docs := range outputByParent(rendered.Result.Manifests) {
				assertGeneratedInputDeclarations(t, &rendered, id, docs)
				if len(docs) > 0 {
					got = append(got, id)
				}
			}
			slices.SortFunc(got, manifest.NamedResource.Compare)
			slices.SortFunc(want, manifest.NamedResource.Compare)
			assert.Diff(t, got, want)
			assert.Equal(t, rendered.selection.Snapshot().Reconcile(sibling), false)
			if (*(*(*tailCaseInput).testCaseInput)) == "unrelated" {
				continue
			}
			body, err := json.Marshal(outputByParent(rendered.Result.Manifests)[consumer])
			assert.NoError(t, err)
			expected := func(cm *corev1.ConfigMap, parent string) string {
				cm.Labels = map[string]string{
					kustomizev1.GroupVersion.Group + "/name":      parent,
					kustomizev1.GroupVersion.Group + "/namespace": "flux-system",
				}
				return string(manifesttest.JSON([]map[string]any{manifesttest.Document(cm)}).Raw)
			}
			value := (*tailCaseInput).values[side]
			wantBody := expected(manifesttest.ConfigMap("", "result", map[string]string{"value": value}), "consumer")
			assert.Equal(t, string(body), wantBody)
			if run > 0 {
				assert.Equal(t, string(body), previous[side])
			}
			previous[side] = string(body)
			generatedInputProducerKeysResult := generatedInputProducerKeys(tailCaseInput, side)
			target, key := generatedInputProducerKeysResult.target, generatedInputProducerKeysResult.key
			producerBody, err := json.Marshal(outputByParent(rendered.Result.Manifests)[producer])
			assert.NoError(t, err)
			origin := kresource.Origin{
				ConfiguredIn: "kustomization.yaml",
				ConfiguredBy: kyaml.ResourceIdentifier{APIVersion: "builtin", Kind: "ConfigMapGenerator"},
			}
			annotation, err := origin.String()
			assert.NoError(t, err)
			inputCM := manifesttest.ConfigMap("flux-system", target, map[string]string{key: value})
			inputCM.Annotations = map[string]string{"config.kubernetes.io/origin": annotation}
			wantProducer := expected(inputCM, "producer")
			assert.Equal(t, string(producerBody), wantProducer)
			t.Logf(
				"state=%s side=%d affected=%v producer=%s consumer=%s",
				state,
				side,
				want,
				producerBody,
				body,
			)
		}
	}
}

func assertGeneratedInputDeclarations(
	t *testing.T,
	renderedValue *Rendered,
	id manifest.NamedResource,
	docs []map[string]any,
) {
	t.Helper()
	rendered := *renderedValue
	if id == rendered.entryBinding.Producer {
		var declarations []map[string]any
		for _, name := range []string{"producer", "consumer", "sibling"} {
			body, err := fs.ReadFile(rendered.cfg.Input.FS, "flux/"+name+".yaml")
			assert.NoError(t, err)
			parsed, err := testutil.DecodeDocs(strings.NewReader(string(body)))
			assert.NoError(t, err)
			declarations = append(declarations, parsed...)
		}
		assert.Diff(t, docs, declarations)
	}
}

func generatedInputProducerKeys(
	tailCaseInput **testRenderTreesChangedOnlyAndDiffGeneratedInputsCaseTailInputs,
	side int,
) producerKeys {
	target, key := "settings", "VALUE"
	if side == 1 && (*(*(*tailCaseInput).testCaseInput)) == "target" {
		target = "renamed-settings"
	}
	if side == 1 && (*(*(*tailCaseInput).testCaseInput)) == "key" {
		key = "OTHER"
	}
	return producerKeys{target: target, key: key}
}

type producerKeys struct {
	target string
	key    string
}
