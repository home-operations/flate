package base

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkCollectDeps(b *testing.B) {
	id := testutil.KustomizationID("apps", "target")
	ks := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		DependsOn: []kustomizev1.DependencyReference{{Name: id.Name, Namespace: id.Namespace}},
	}
	st := store.New()
	c := gateExecution(New(st, nil), manifest.NamedResource{})
	admissionLoader1, _ := admissiontest.New(
		b,
		admissiontest.Config{
			Changes: detectChanges(b, []string{"target.yaml"}, []string{"target.yaml"}),
			Index: &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: {File: "target.yaml"}},
			},
			Inventory: st,
			Root:      "",
		},
	)
	admissiontest.Commit(b, admissionLoader1.Options.Session, nil)
	c.Configure(Options{Session: admissionLoader1.Options.Session, Loader: admissionLoader1})
	b.ReportAllocs()
	for b.Loop() {
		collectGates(c, ks, manifest.GateInputs)
	}
}

func TestDependencies_Kustomization_SubstitutionProducers(t *testing.T) {
	t.Parallel()
	consumer := testutil.KustomizationID("apps", "consumer")
	producer := testutil.KustomizationID("apps", "producer")
	cm := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	for _, tc := range []struct {
		name                    string
		ref                     kustomizev1.SubstituteReference
		producers, owners, want []manifest.NamedResource
	}{
		{name: "required ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, producers: []manifest.NamedResource{producer}, want: []manifest.NamedResource{cm, producer}},
		{name: "Owners-only ConfigMap in full mode", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, owners: []manifest.NamedResource{producer}, want: []manifest.NamedResource{cm, producer}},
		{name: "optional ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings", Optional: true}, producers: []manifest.NamedResource{producer}},
		{name: "required Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings"}, producers: []manifest.NamedResource{producer}, want: []manifest.NamedResource{{Kind: manifest.KindSecret, Namespace: "apps", Name: "settings"}, producer}},
		{name: "optional Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings", Optional: true}, producers: []manifest.NamedResource{producer}},
		{name: "unknown Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings"}, want: []manifest.NamedResource{{Kind: manifest.KindSecret, Namespace: "apps", Name: "settings"}}},
		{name: "missing ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, want: []manifest.NamedResource{cm}},
		{name: "self producer", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, producers: []manifest.NamedResource{consumer}, want: []manifest.NamedResource{cm}},
		{name: "empty name", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap}, producers: []manifest.NamedResource{producer}},
		{name: "unknown kind", ref: kustomizev1.SubstituteReference{Kind: "Junk", Name: "settings"}, producers: []manifest.NamedResource{producer}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id := manifest.NamedResource{Kind: tc.ref.Kind, Namespace: consumer.Namespace, Name: tc.ref.Name}
			index := &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					id: {Productions: testutil.ProductionEvidence(append(slices.Clone(tc.producers), tc.owners...))},
				},
			}
			c := gateExecution(New(store.New(), nil), manifest.NamedResource{})
			c.Configure(Options{Index: index})
			ks := &manifest.Kustomization{
				Name:      consumer.Name,
				Namespace: consumer.Namespace,
				PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{tc.ref}},
			}
			deps := c.dependenciesForTest(ks)
			var got []manifest.NamedResource
			if len(deps) != 0 {
				got = make([]manifest.NamedResource, 0, len(deps))
			}
			for _, dep := range deps {
				got = append(got, dep.NamedResource)
			}

			assert.FatalIf(t, !slices.Equal(got, tc.want), "dependencies = %v, want %v", got, tc.want)
		})
	}
}

func TestResolve_SubstitutionProducers(t *testing.T) {
	t.Parallel()
	consumer := testutil.KustomizationID("apps", "consumer")
	producer := testutil.KustomizationID("apps", "producer")
	cm := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
	for _, tc := range []struct {
		name                    string
		ref                     kustomizev1.SubstituteReference
		producers, owners, want []manifest.NamedResource
	}{
		{name: "required ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, producers: []manifest.NamedResource{producer}, want: []manifest.NamedResource{cm, producer}},
		{name: "Owners-only ConfigMap in full mode", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, owners: []manifest.NamedResource{producer}, want: []manifest.NamedResource{cm, producer}},
		{name: "optional ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings", Optional: true}, producers: []manifest.NamedResource{producer}},
		{name: "required Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings"}, producers: []manifest.NamedResource{producer}, want: []manifest.NamedResource{{Kind: manifest.KindSecret, Namespace: "apps", Name: "settings"}, producer}},
		{name: "optional Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings", Optional: true}, producers: []manifest.NamedResource{producer}},
		{name: "unknown Secret", ref: kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: "settings"}, want: []manifest.NamedResource{{Kind: manifest.KindSecret, Namespace: "apps", Name: "settings"}}},
		{name: "missing ConfigMap", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, want: []manifest.NamedResource{cm}},
		{name: "self producer", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: "settings"}, producers: []manifest.NamedResource{consumer}, want: []manifest.NamedResource{cm}},
		{name: "empty name", ref: kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap}, producers: []manifest.NamedResource{producer}},
		{name: "unknown kind", ref: kustomizev1.SubstituteReference{Kind: "Junk", Name: "settings"}, producers: []manifest.NamedResource{producer}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testResolveSubstitutionProducersCase(
				t,
				testResolveSubstitutionProducersCaseInputs{consumer: &consumer, tc: &tc},
			)
		},
		)
	}
}

//nolint:paralleltest // This test changes process-global state.
//nolint:paralleltest // The test calls a helper that changes process-global state.
func TestCollectDeps_Allocations(t *testing.T) {
	id := testutil.KustomizationID("apps", "target")
	ks := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		DependsOn: []kustomizev1.DependencyReference{{Name: id.Name, Namespace: id.Namespace}},
	}
	st := store.New()
	c := gateExecution(New(st, nil), manifest.NamedResource{})
	admissionLoader1, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes: detectChanges(t, []string{"target.yaml"}, []string{"target.yaml"}),
			Index: &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: {File: "target.yaml"}},
			},
			Inventory: st,
			Root:      "",
		},
	)
	admissiontest.Commit(t, admissionLoader1.Options.Session, nil)
	c.Configure(Options{Session: admissionLoader1.Options.Session, Loader: admissionLoader1})
	allocs := testing.AllocsPerRun(100, func() { collectGates(c, ks, manifest.GateInputs) })

	assert.FatalIf(t, allocs > 3, "dependency collection allocated %g times, want at most 3", allocs)
}

func TestCollectDeps_NoParentNoExtraDep(t *testing.T) {
	t.Parallel()
	child := &manifest.Kustomization{Name: "karma", Namespace: "observability"}
	c := New(store.New(), nil)
	deps := collectGates(gateExecution(c, child.Named()), child, manifest.GateInputs)

	assert.ErrorIf(t, len(deps) != 0, "expected no deps for KS without sourceRef/dependsOn/parent; got %+v", deps)
}

func TestSubstitutionAvailability_ObservesMaterializers(t *testing.T) {
	t.Parallel()
	consumer := testutil.KustomizationID("apps", "consumer")
	producer := testutil.KustomizationID("apps", "producer")
	for _, tc := range []struct {
		name, kind            string
		optional, self, known bool
		want                  schedule.Kind
	}{
		{name: "required ConfigMap", kind: manifest.KindConfigMap, known: true, want: schedule.Blocked},
		{name: "optional ConfigMap", kind: manifest.KindConfigMap, optional: true, known: true, want: schedule.Blocked},
		{name: "required Secret", kind: manifest.KindSecret, known: true, want: schedule.Blocked},
		{name: "optional Secret", kind: manifest.KindSecret, optional: true, known: true, want: schedule.Blocked},
		{name: "unknown Secret", kind: manifest.KindSecret, want: schedule.Terminal},
		{name: "unknown ConfigMap", kind: manifest.KindConfigMap, want: schedule.Blocked},
		{name: "self produced", kind: manifest.KindConfigMap, known: true, self: true, want: schedule.Blocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testSubstitutionAvailabilityObservesMaterializersCase(
				t,
				testSubstitutionAvailabilityObservesMaterializersCaseInputs{
					consumer: &consumer,
					producer: &producer,
					tc:       &tc,
				},
			)
		},
		)
	}
}

func TestSubstitutionAvailability_UnselectedMaterializer(t *testing.T) {
	t.Parallel()
	consumerObj := &manifest.Kustomization{
		Name: "cluster-apps", Namespace: "flux-system",
		Path: "kubernetes/apps",
		PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "cluster-settings"},
		}},
	}
	producerObj := &manifest.Kustomization{
		Name: "cluster-vars", Namespace: "flux-system",
		Path: "kubernetes/flux/vars",
	}
	consumer := consumerObj.Named()
	producer := producerObj.Named()
	// discovery-indexed CM (Namespace="") — kustomize's namespace
	// directive hasn't run yet at file-walk time.
	cmObj := &manifest.ConfigMap{Name: "cluster-settings", Namespace: ""}
	cmID := cmObj.Named()

	index := &manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			consumer: {File: "kubernetes/flux/cluster-apps.yaml"},
			producer: {File: "kubernetes/flux/cluster-vars.yaml"},
			cmID: {
				File: "kubernetes/flux/vars/cluster-settings.yaml",
				Productions: []manifest.Production{
					{
						Owner:    producer,
						Authored: cmID,
						Path:     "kubernetes/flux/vars/cluster-settings.yaml",
						File:     "kubernetes/flux/vars/cluster-settings.yaml",
					},
				},
			},
		},
		Claims: map[string][]manifest.NamedResource{
			"kubernetes/apps/":      {consumer},
			"kubernetes/flux/vars/": {producer},
		},
	}
	fixture := store.New()
	for _, object := range []manifest.BaseManifest{consumerObj, producerObj, cmObj} {
		fixture.AddObject(object)
	}
	fixture.SetDiscoveryIndex(index)
	fLoader, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes: detectChanges(
				t,
				[]string{"kubernetes/apps/changed.yaml"},
				[]string{"kubernetes/apps/changed.yaml"},
			),
			Index:     index,
			Inventory: fixture,
			Root:      "",
		},
	)
	admissiontest.Commit(t, fLoader.Options.Session, nil)
	f := fLoader.Options.Session

	c := New(store.New(), nil)
	c.Configure(Options{Session: f, Index: index, Loader: fLoader})
	execution := gateExecution(c, consumerObj.Named())
	input := values.NewStoreProvider(&execution.Reads, execution.Reads.ID()).
		Lookup(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: consumer.Namespace, Name: cmID.Name})

	assert.FatalIf(
		t,
		!slices.Equal(input.Materializers, []manifest.NamedResource{producer}) || !input.Offline,
		"missing unselected materializer evidence: %+v",
		input,
	)

	{
		deps := execution.authoredDependenciesForTest(consumerObj)
		assert.FatalIf(t, len(deps) != 0, "materializer became required gate: %v", deps)
	}
}

func TestCollectDeps_SkipsSelfProducer(t *testing.T) {
	t.Parallel()
	selfObj := &manifest.Kustomization{
		Name: "app", Namespace: "foo",
		Path: "kubernetes/foo/app",
		PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
			{Kind: manifest.KindConfigMap, Name: "settings"},
		}},
	}
	self := selfObj.Named()
	cmObj := &manifest.ConfigMap{Name: "settings", Namespace: self.Namespace}
	cmID := cmObj.Named()

	index := &manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			self: {File: "kubernetes/foo/app/ks.yaml"},
			cmID: {
				File:        "kubernetes/foo/app/settings.yaml",
				Productions: testutil.ProductionEvidence([]manifest.NamedResource{self}),
			},
		},
		Claims: map[string][]manifest.NamedResource{"kubernetes/foo/app/": {self}},
	}
	fixture := store.New()
	for _, object := range []manifest.BaseManifest{selfObj, cmObj} {
		fixture.AddObject(object)
	}
	fixture.SetDiscoveryIndex(index)
	fLoader, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes: detectChanges(
				t,
				[]string{"kubernetes/foo/app/changed.yaml"},
				[]string{"kubernetes/foo/app/changed.yaml"},
			),
			Index:     index,
			Inventory: fixture,
			Root:      "",
		},
	)
	admissiontest.Commit(t, fLoader.Options.Session, nil)
	f := fLoader.Options.Session

	c := New(store.New(), nil)
	c.Configure(Options{Session: f, Index: index, Loader: fLoader})

	{
		owners := c.Store.Productions(cmID, index)
		assert.FatalIf(t, len(owners) != 1 || owners[0].Owner != self, "missing self evidence: %v", owners)
	}

	deps := gateExecution(c, selfObj.Named()).authoredDependenciesForTest(selfObj)

	for _, d := range deps {
		assert.ErrorIf(t, d.NamedResource == self, "self-producer must not appear as its own dep; got %+v", deps)
	}
}

func TestSubstitutionAvailability_RuntimeDeclaration(t *testing.T) {
	t.Parallel()

	s := store.New()
	c := New(s, nil)
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	s.AddObject(producer)
	declaration := &manifest.RawObject{
		APIVersion: "external-secrets.io/v1",
		Kind:       "ExternalSecret",
		Name:       "declaration",
		Namespace:  "apps",
		Spec: map[string]any{
			"target": map[string]any{
				"name":     "credentials",
				"template": map[string]any{"data": map[string]any{"X": "remote"}},
			},
		},
	}
	(&Execution{Controller: c}).emit(
		t.Context(),
		producer.Named(),
		&store.Emission{Children: []store.Child{{Obj: declaration}}, Complete: true},
		nil,
	)
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: "credentials"}},
		},
	}
	execution := gateExecution(c, consumer.Named())
	target := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: consumer.Namespace, Name: "credentials"}
	input := values.NewStoreProvider(&execution.Reads, execution.Reads.ID()).Lookup(target)
	assert.FatalIf(t, !input.Generated || input.Offline || len(input.Materializers) != 1,
		"runtime declaration evidence=%+v", input)
	assert.FatalIf(t, input.Data != nil, "%s", "declaration fabricated data")

	if deps := execution.authoredDependenciesForTest(consumer); len(deps) != 0 {
		t.Fatalf("runtime declaration became required gate: %v", deps)
	}
}

func TestCollectDeps_DeclarationAvailabilityUsesCommonGate(t *testing.T) {
	t.Parallel()

	parent := testutil.KustomizationID("flux-system", "cluster-apps")
	child := &manifest.Kustomization{Name: "karma", Namespace: "observability"}
	for _, name := range []string{"predicted", "provisional seed", "file evidence", "self declared", "accepted supporter", "self declared with accepted supporter"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testCollectDepsDeclarationAvailabilityUsesCommonGateCase(
				t,
				testCollectDepsDeclarationAvailabilityUsesCommonGateCaseInputs{
					parent: &parent,
					child:  &child,
					name:   &name,
				},
			)
		},
		)
	}
}

func TestCollectDeps_OrderingParity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                      string
		active, selected, indexed bool
		present                   bool
		status                    store.Status
		noData                    bool
	}{
		{name: "unfiltered missing"},
		{name: "no data", noData: true},
		{name: "known indexed target", active: true, indexed: true},
		{name: "generated target", active: true, present: true},
		{name: "unknown retained", active: true},
		{name: "selected ready", active: true, selected: true, present: true, status: store.StatusReady},
		{name: "selected failed", active: true, selected: true, present: true, status: store.StatusFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testCollectDepsOrderingParityCase(t, &tc)
		},
		)
	}
}

type testResolveSubstitutionProducersCaseInputs struct {
	consumer *manifest.NamedResource
	tc       *struct {
		name string

		ref       kustomizev1.SubstituteReference
		producers []manifest.NamedResource
		owners    []manifest.NamedResource

		want []manifest.
			NamedResource
	}
}

func testResolveSubstitutionProducersCase(t *testing.T, testCaseInput testResolveSubstitutionProducersCaseInputs) {
	t.Helper()

	id := manifest.NamedResource{
		Kind:      testCaseInput.tc.ref.Kind,
		Namespace: testCaseInput.consumer.Namespace,
		Name:      testCaseInput.tc.ref.Name,
	}
	index := &manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			id: {
				Productions: testutil.ProductionEvidence(
					append(slices.Clone(testCaseInput.tc.producers), testCaseInput.tc.owners...),
				),
			},
		},
	}
	c := gateExecution(New(store.New(), nil), manifest.NamedResource{})
	c.Configure(Options{Index: index})
	ks := &manifest.Kustomization{
		Name:      testCaseInput.consumer.Name,
		Namespace: testCaseInput.consumer.Namespace,
		PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{testCaseInput.tc.ref}},
	}

	c.Reads.Init(c.Store, ks.Named(), nil)
	inputs, admissionErr1 := c.DataInputs(t.Context(), ks, values.NewStoreProvider(&c.Reads, c.Reads.ID()))

	assert.FatalIf(t, admissionErr1 != nil, "%v", admissionErr1)

	err := c.AwaitData(
		t.Context(),
		DataWait{
			Inputs: inputs,
			Resume: func(context.Context, manifest.DrainLevel, []values.Result) error { return nil },
		},
		manifest.DrainNone,
	)
	blocked, waiting := errors.AsType[*depwait.BlockedError](err)
	var want []manifest.NamedResource
	for _, supplier := range append(slices.Clone(testCaseInput.tc.producers), testCaseInput.tc.owners...) {
		if supplier != (*testCaseInput.consumer) && testCaseInput.tc.ref.Name != "" &&
			(testCaseInput.tc.ref.Kind == manifest.KindConfigMap || testCaseInput.tc.ref.Kind == manifest.KindSecret) {
			want = append(want, supplier)
		}
	}
	switch {
	case slices.Contains(testCaseInput.tc.producers, *testCaseInput.consumer):
		assert.Equal(t, waiting, true)
		assert.Equal(t, slices.Contains(blocked.Deps, *testCaseInput.consumer), false)
		err = c.AwaitData(
			t.Context(),
			DataWait{
				Inputs: inputs,
				Resume: func(context.Context, manifest.DrainLevel, []values.Result) error { return nil },
			},
			manifest.DrainForce,
		)
		assert.Equal(t, errors.Is(err, manifest.ErrObjectNotFound), true)
	case len(want) > 0:

		assert.FatalIf(t, !waiting, "supplier was not bound: %v", err)

		for _, supplier := range want {
			assert.FatalIf(t, !slices.Contains(blocked.Deps, supplier),
				"suppliers=%v want=%v", blocked.Deps, want)
		}
	case (testCaseInput.tc.ref.Kind == manifest.KindConfigMap || testCaseInput.tc.ref.Kind == manifest.KindSecret) && testCaseInput.tc.ref.Name != "" && !testCaseInput.tc.ref.Optional && !slices.Contains(testCaseInput.tc.producers, (*testCaseInput.consumer)):

		assert.FatalIf(
			t,
			!waiting || !slices.Contains(blocked.Deps, id),
			"required input did not wait: %v",
			err,
		)

	default:
		assert.FatalIf(t, err != nil, "%v", err)
	}
}

type testSubstitutionAvailabilityObservesMaterializersCaseInputs struct {
	consumer *manifest.NamedResource
	producer *manifest.NamedResource
	tc       *struct {
		name string

		kind     string
		optional bool
		self     bool
		known    bool
		want     schedule.Kind
	}
}

func testSubstitutionAvailabilityObservesMaterializersCase(
	t *testing.T,
	testCaseInput testSubstitutionAvailabilityObservesMaterializersCaseInputs,
) {
	t.Helper()

	id := manifest.NamedResource{Kind: testCaseInput.tc.kind, Namespace: "apps", Name: "settings"}
	owner := (*testCaseInput.producer)
	if testCaseInput.tc.self {
		owner = (*testCaseInput.consumer)
	}
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{}}
	if testCaseInput.tc.known {
		index.Records[id] = manifest.DiscoveryRecord{Productions: []manifest.Production{{Owner: owner}}}
	}
	c := New(store.New(), nil)
	c.Configure(Options{Index: index})
	ks := &manifest.Kustomization{
		Name:      testCaseInput.consumer.Name,
		Namespace: testCaseInput.consumer.Namespace,
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: testCaseInput.tc.kind, Name: id.Name, Optional: testCaseInput.tc.optional},
			},
		},
	}
	execution := gateExecution(c, (*testCaseInput.consumer))

	{
		deps := execution.authoredDependenciesForTest(ks)
		assert.FatalIf(t, len(deps) != 0, "data became authored readiness gate: %v", deps)
	}

	input := values.NewStoreProvider(&execution.Reads, execution.Reads.ID()).Lookup(id)
	w := depwait.Waiter{
		Store: &execution.Reads, Parent: (*testCaseInput.consumer),
		Missing: depwait.NewMissingPolicy([]string{manifest.KindSecret}),
	}
	got := w.Available(
		t.Context(),
		depwait.DataDependency{
			NamedResource: id,
			Input:         input,
			Optional:      testCaseInput.tc.optional,
			Use:           "valuesFrom",
		},
		manifest.DrainNone,
	)

	assert.FatalIf(t, got.Kind != testCaseInput.tc.want, "availability=%+v want=%v", got, testCaseInput.tc.want)

	assert.FatalIf(
		t,
		testCaseInput.tc.known && !testCaseInput.tc.self &&
			!slices.Equal(got.Blocked, []manifest.NamedResource{(*testCaseInput.producer)}),
		"materializer was not observed: %+v",
		got,
	)

	for required := range execution.Reads.Required() {
		t.Fatalf("materializer became required cause: %s", required)
	}
}

type testCollectDepsDeclarationAvailabilityUsesCommonGateCaseInputs struct {
	parent *manifest.NamedResource
	child  **manifest.Kustomization
	name   *string
}

func testCollectDepsDeclarationAvailabilityUsesCommonGateCase(
	t *testing.T,
	testCaseInput testCollectDepsDeclarationAvailabilityUsesCommonGateCaseInputs,
) {
	t.Helper()

	index := parentIndexForTest(
		map[manifest.NamedResource]manifest.NamedResource{(*testCaseInput.child).Named(): (*testCaseInput.parent)},
	)
	if (*testCaseInput.name) != "predicted" {
		r := index.Records[(*testCaseInput.child).Named()]
		r.Productions = []manifest.Production{{Source: manifest.BootstrapSourceID}}
		index.Records[(*testCaseInput.child).Named()] = r
	}
	if (*testCaseInput.name) == "file evidence" {
		r := index.Records[(*testCaseInput.child).Named()]
		r.Productions = []manifest.Production{
			{
				Owner: manifest.NamedResource{Kind: manifest.KindKustomization, Name: "file-owner"},
				Path:  "child.yaml",
			},
		}
		index.Records[(*testCaseInput.child).Named()] = r
	}
	if strings.HasPrefix((*testCaseInput.name), "self declared") {
		r := index.Records[(*testCaseInput.child).Named()]
		r.Productions = []manifest.Production{
			{Owner: (*testCaseInput.child).Named(), Source: manifest.BootstrapSourceID},
		}
		index.Records[(*testCaseInput.child).Named()] = r
	}
	st := store.New()
	if strings.Contains((*testCaseInput.name), "accepted supporter") {
		st.AddObject((*testCaseInput.child))
		st.SetDiscoveryIndex(index)
		other := &manifest.Kustomization{Name: "other", Namespace: (*testCaseInput.child).Namespace}
		st.AddObject(other)
		st.RecordEmitted(
			other.Named(),
			captureEmission(
				st,
				other.Named(),
				&store.Emission{Children: []store.Child{{Obj: (*testCaseInput.child)}}, Complete: true},
			),
			nil,
		)
	}
	c := New(st, nil)
	c.Configure(Options{Index: index})
	deps := collectGates(gateExecution(c, (*testCaseInput.child).Named()), (*testCaseInput.child), manifest.GateInputs)

	assert.FatalIf(
		t,
		len(deps) != 0,
		"structural declaration owners leaked into authored dependencies: %v",
		deps,
	)
}

func testCollectDepsOrderingParityCase(t *testing.T, testCaseInput *struct {
	name string

	active   bool
	selected bool
	indexed  bool
	present  bool
	status   store.Status
	noData   bool
},
) {
	t.Helper()

	st := store.New()
	target := &manifest.Kustomization{Name: "target", Namespace: "apps", Path: "./target"}
	if testCaseInput.present {
		st.AddObject(target)
		st.UpdateStatus(
			target.Named(),
			store.StatusInfo{Status: testCaseInput.status, Reason: "", Message: "fixture"},
		)
	}
	var changes *change.Set
	if testCaseInput.active {
		files := []string{"consumer.yaml"}
		if testCaseInput.selected {
			files = append(files, "target.yaml")
		}
		changes = detectChanges(t, files, files)
	}
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		DependsOn: []kustomizev1.DependencyReference{
			{Name: target.Name, Namespace: target.Namespace, ReadyExpr: "dep.spec.suspend == false"},
			{Name: target.Name, Namespace: target.Namespace, ReadyExpr: "true"},
		},
		SourceRef: kustomizev1.CrossNamespaceSourceReference{
			Kind:      manifest.KindGitRepository,
			Name:      "source",
			Namespace: "apps",
		},
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
				{Kind: manifest.KindConfigMap, Name: "ignored"},
				{Kind: "Unsupported", Name: "unsupported"},
				{Kind: manifest.KindConfigMap, Name: "self"},
				{Kind: manifest.KindConfigMap, Name: "values"},
			},
		},
	}
	if testCaseInput.noData {
		consumer.PostBuild = nil
	}
	filterLoader, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes: changes,
			Index: &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					consumer.Named(): {File: "consumer.yaml"},
					target.Named():   {File: "target.yaml"},
				},
			},
			Inventory: st,
			Root:      "",
		},
	)
	admissiontest.Commit(t, filterLoader.Options.Session, nil)
	filter := filterLoader.Options.Session
	parent := testutil.KustomizationID("apps", "parent")
	producers := []manifest.NamedResource{
		testutil.KustomizationID("apps", "second"),
		testutil.KustomizationID("apps", "first"),
	}
	slices.SortFunc(producers, manifest.NamedResource.Compare)
	c := New(st, nil)
	c.Configure(
		Options{
			Index: &manifest.DiscoveryIndex{
				Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
					consumer.Named(): {Productions: []manifest.Production{{Owner: parent}}},
					{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "values"}: {
						Productions: testutil.ProductionEvidence(producers),
					},
					{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "self"}: {
						Productions: testutil.ProductionEvidence([]manifest.NamedResource{consumer.Named()}),
					},
				},
			},
			Session:   filter,
			Existence: indexedOrderingDeps{target.Named(): testCaseInput.indexed},
			Loader:    filterLoader,
		},
	)
	decision := filter.Snapshot()
	execution := gateExecution(c, consumer.Named())
	deps := execution.authoredDependenciesForTest(consumer)
	want := []manifest.DependencyRef{
		{NamedResource: target.Named(), ReadyExpr: new("dep.spec.suspend == false"), RequiresDeclaration: true},
		{NamedResource: target.Named(), ReadyExpr: new("true"), RequiresDeclaration: true},
		{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindGitRepository,
			Namespace: "apps",
			Name:      "source",
		},
	}
	assert.Diff(t, deps, want)
	inputGates := collectGates(execution, consumer, manifest.GateInputs)
	ordering := slices.DeleteFunc(inputGates, func(dep manifest.DependencyRef) bool {
		return dep.NamedResource != target.Named()
	})
	assert.Diff(t, store.OrderingGates(consumer, nil), ordering)

	assert.ErrorIf(
		t,
		filter.Snapshot() != decision || len(consumer.DependsOn) != 2,
		"%v",
		"ordering collection must preserve keep and input edges",
	)
}
