package base_test

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/values"

	"github.com/home-operations/flate/internal/testutil/assert"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestExecution_Dispatch(t *testing.T) {
	t.Parallel()
	s := store.New()
	ts := task.NewBounded(0)
	c := base.New(s, ts)
	c.StartLifecycle()
	t.Cleanup(func() { ts.BlockTillDone() })

	var ran atomic.Int64
	reconcile := func(ran *atomic.Int64, _ context.Context, _ *manifest.HelmRelease, _ manifest.DrainLevel) error {
		ran.Add(1)
		return nil
	}
	dispatch := func(id manifest.NamedResource) {
		controllertest.NewExecution(c, id).Dispatch(t.Context(), manifest.DrainNone, &ran, reconcile)
	}

	susHR := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "suspended",
		Namespace: "ns",
		Suspend:   true,
	}
	s.AddObject(susHR)
	dispatch(susHR.Named())
	{
		info, _ := s.GetStatus(susHR.Named())
		assert.ErrorIf(
			t,
			info.Outcome() != store.OutcomeSuspended || info.Message != "suspended",
			"suspended HR status = %+v; want Ready/suspended via preGate",
			info,
		)
	}

	pfHR := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "preflightfail",
		Namespace: "ns",
	}
	s.AddObject(pfHR)
	s.SetPreflight(pfHR.Named(), store.PreflightFailure{Message: "synthetic cycle", DependencyCycle: true})
	dispatch(pfHR.Named())
	{
		info, _ := s.GetStatus(pfHR.Named())
		assert.ErrorIf(t, info.Status != store.StatusFailed, "preflight-failed HR status = %+v; want Failed", info)
	}

	hr := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "app",
		Namespace: "ns",
	}
	s.AddObject(hr)
	dispatch(hr.Named())
	{
		info, _ := s.GetStatus(hr.Named())
		assert.ErrorIf(t, info.Status != store.StatusReady, "clean HR status = %+v; want Ready", info)
	}

	{
		got := ran.Load()
		assert.ErrorIf(t, got != 1, "reconcile ran %d times; want 1 (only the clean, preflight-clean HR)", got)
	}
	chart := &manifest.HelmChartSource{Name: "chart", Namespace: "apps"}
	chart.Suspend = true
	for _, tc := range []struct {
		name      string
		obj       manifest.BaseManifest
		filtered  bool
		preflight bool
		message   string
		outcome   store.Outcome
		run       bool
	}{
		{"filtered", &manifest.HelmRelease{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"}, Name: "active"}, true, false, "unchanged", store.OutcomeUnchanged, false},
		{"preflight before filter", &manifest.HelmRelease{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"}, Name: "invalid"}, true, true, "cycle", store.OutcomeFailed, false},
		{"suspended before filter", &manifest.HelmRelease{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"}, Name: "suspended", Suspend: true}, true, false, "suspended", store.OutcomeSuspended, false},
		{"suspended before preflight", &manifest.HelmRelease{ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"}, Name: "suspended", Suspend: true}, false, true, "suspended", store.OutcomeSuspended, false},
		{"suspended chart before filter", chart, true, false, "suspended", store.OutcomeSuspended, false},
		{"suspended chart before preflight", chart, false, true, "suspended", store.OutcomeSuspended, false},
		{"active chart", &manifest.HelmChartSource{Name: "active-chart"}, false, false, "", store.OutcomePassed, true},
		{"suspended repository before filter", &manifest.HelmRepository{Name: "repo", Suspend: true}, true, false, "suspended", store.OutcomeSuspended, false},
		{"suspended repository before preflight", &manifest.HelmRepository{Name: "repo", Suspend: true}, false, true, "suspended", store.OutcomeSuspended, false},
		{"active repository", &manifest.HelmRepository{Name: "repo"}, false, false, "", store.OutcomePassed, true},
		{"data", &manifest.ConfigMap{Name: "data"}, false, false, "", store.OutcomePassed, true},
		{"secret", &manifest.Secret{Name: "secret"}, false, false, "", store.OutcomePassed, true},
		{"raw object", &manifest.RawObject{APIVersion: "example.test/v1", Kind: "Widget", Name: "raw", Spec: map[string]any{"suspend": true}}, false, false, "", store.OutcomePassed, true},
		{"input provider", &manifest.ResourceSetInputProvider{Name: "provider"}, false, false, "", store.OutcomePassed, true},
		{"external artifact", &manifest.ExternalArtifact{Name: "source"}, false, false, "", store.OutcomePassed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testExecutionDispatchCase(t, &tc)
		},
		)
	}
	for _, pendingDataError := range []bool{false, true} {
		for _, failure := range []bool{false, true} {
			t.Run(fmt.Sprintf("lifetime/data=%t/failure=%t", pendingDataError, failure), func(t *testing.T) {
				t.Parallel()
				testExecutionDispatchCase2(
					t,
					testExecutionDispatchCase2Inputs{pendingDataError: &pendingDataError, failure: &failure},
				)
			},
			)
		}
	}

	for _, emitted := range []bool{false, true} {
		t.Run(fmt.Sprintf("covered/emitted_%t", emitted), func(t *testing.T) {
			t.Parallel()
			testExecutionDispatchCase3(t, &emitted)
		},
		)
	}
}

func TestFingerprintDedup(t *testing.T) {
	t.Parallel()

	s := store.New()
	c := base.New(s, nil)
	ks := &manifest.Kustomization{Name: "k", Namespace: "ns"}
	s.AddObject(ks)
	id := ks.Named()
	docs := []map[string]any{{"kind": "ConfigMap"}}
	fingerprintDedupResult1, fingerprintDedupResult1Err := controllertest.NewExecution(c, id).
		FingerprintDedup(t.Context(), id, []string{"one"}, &store.Emission{})
	fp, handled, err := fingerprintDedupResult1.Fingerprint, fingerprintDedupResult1.Reused, fingerprintDedupResult1Err
	assert.FatalIf(t, fp == "" || handled || err != nil, "first key = %q, handled=%v, err=%v", fp, handled, err)
	s.RecordEmitted(
		id,
		&store.Emission{Manifests: testutil.DocumentOccurrences(docs), Fingerprint: fp, Complete: true},
		nil,
	)
	{
		fingerprintDedupResult2, fingerprintDedupResult2Err := controllertest.NewExecution(c, id).
			FingerprintDedup(t.Context(), id, "other", &store.Emission{})
		_, handled, err := fingerprintDedupResult2.Fingerprint, fingerprintDedupResult2.Reused, fingerprintDedupResult2Err
		assert.ErrorIf(t, handled ||
			err != nil, "mismatch: handled=%v err=%v; want false,nil", handled, err)
	}
	foreign := id
	foreign.Group = "other.example"
	{
		fingerprintDedupResult3, fingerprintDedupResult3Err := controllertest.NewExecution(c, foreign).
			FingerprintDedup(t.Context(), foreign, []string{"one"}, &store.Emission{})
		_, handled, err := fingerprintDedupResult3.Fingerprint, fingerprintDedupResult3.Reused, fingerprintDedupResult3Err
		assert.FatalIf(t, handled ||
			err != nil, "foreign group: handled=%v err=%v; want false,nil", handled, err)
	}
	{
		fingerprintDedupResult4, fingerprintDedupResult4Err := controllertest.NewExecution(c, id).
			FingerprintDedup(t.Context(), id, []string{"one"}, &store.Emission{})
		got, handled, err := fingerprintDedupResult4.Fingerprint, fingerprintDedupResult4.Reused, fingerprintDedupResult4Err
		assert.ErrorIf(t, !handled || err != nil ||
			got != fp, "match: key=%q handled=%v err=%v; want %q,true,nil", got, handled, err, fp)
	}
	none := testutil.KustomizationID("ns", "none")
	{
		fingerprintDedupResult5, fingerprintDedupResult5Err := controllertest.NewExecution(c, none).
			FingerprintDedup(t.Context(), none, []string{"one"}, &store.Emission{})
		_, handled, _ := fingerprintDedupResult5.Fingerprint, fingerprintDedupResult5.Reused, fingerprintDedupResult5Err
		assert.ErrorIf(t, handled, "%v", "no-artifact id: handled=true; want false")
	}
	for _, tc := range []struct {
		name    string
		content any
	}{
		{"nil content", nil}, {"unmarshalable content", []any{make(chan int)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			fingerprintDedupResult6, fingerprintDedupResult6Err := controllertest.NewExecution(c, id).
				FingerprintDedup(t.Context(), id, tc.content, &store.Emission{})
			got, handled, err := fingerprintDedupResult6.Fingerprint, fingerprintDedupResult6.Reused, fingerprintDedupResult6Err
			assert.FatalIf(
				t,
				got != "" || handled || err != nil,
				"invalid content key=%q, handled=%v, err=%v",
				got,
				handled,
				err,
			)
		})
	}
	emptyStore := store.New()
	emptyStore.AddObject(ks)
	emptyStore.RecordEmitted(id, &store.Emission{Manifests: testutil.DocumentOccurrences(docs)}, nil)
	{
		fingerprintDedupResult7, fingerprintDedupResult7Err := controllertest.NewExecution(base.New(emptyStore, nil), id).
			FingerprintDedup(t.Context(), id, []string{"one"}, &store.Emission{})
		_, handled, _ := fingerprintDedupResult7.Fingerprint, fingerprintDedupResult7.Reused, fingerprintDedupResult7Err
		assert.ErrorIf(t, handled, "%v", "empty stored fingerprint replayed")
	}
	{
		fingerprintDedupResult8, fingerprintDedupResult8Err := controllertest.NewExecution(c, id).
			FingerprintDedup(t.Context(), id, []any{make(chan int)}, &store.Emission{})
		fp, handled, err := fingerprintDedupResult8.Fingerprint, fingerprintDedupResult8.Reused, fingerprintDedupResult8Err
		assert.FatalIf(t, fp != "" || handled ||
			err != nil, "invalid content replayed an empty stored key: key=%q, handled=%v, err=%v", fp, handled, err)
	}
}

func TestFingerprintDedup_PreflightError(t *testing.T) {
	t.Parallel()
	s := store.New()
	c := base.New(s, nil)
	ks := &manifest.Kustomization{Name: "k", Namespace: "ns"}
	s.AddObject(ks)
	id := ks.Named()
	fingerprintDedupResult9, fingerprintDedupResult9Err := controllertest.NewExecution(c, id).
		FingerprintDedup(t.Context(), id, []string{"one"}, &store.Emission{})
	fp, _, _ := fingerprintDedupResult9.Fingerprint, fingerprintDedupResult9.Reused, fingerprintDedupResult9Err
	s.RecordEmitted(id, &store.Emission{Fingerprint: fp, Complete: true}, nil)
	s.SetPreflight(id, store.PreflightFailure{Message: "cycle detected", DependencyCycle: true})
	fingerprintDedupResult10, fingerprintDedupResult10Err := controllertest.NewExecution(c, id).
		FingerprintDedup(t.Context(), id, []string{"one"}, &store.Emission{})
	_, handled, err := fingerprintDedupResult10.Fingerprint, fingerprintDedupResult10.Reused, fingerprintDedupResult10Err
	assert.ErrorIf(
		t,
		!handled || err == nil,
		"preflight error: handled=%v err=%v; want true, non-nil",
		handled,
		err,
	)
}

func TestExecution_ExcludedOutputValidity(t *testing.T) {
	t.Parallel()
	st := store.New()
	obj := &manifest.GitRepository{Name: "source", Namespace: "apps"}
	st.AddObject(obj)
	var prior store.ReadSet
	prior.Init(st, obj.Named(), nil)
	prior.GetObject(obj.Named())
	st.SetArtifact(obj.Named(), &store.SourceArtifact{Reads: &prior})
	st.SetIncluded(obj.Named(), false, 0)
	e := &base.Execution{Controller: base.New(st, nil)}
	e.Reads.Init(st, obj.Named(), nil)
	assert.FatalIf(t, !e.Valid(), "%v", "excluded assessment validated unconsumed output provenance")
	st.SetIncluded(obj.Named(), true, store.DemandOrdinary)
	assert.FatalIf(t, e.Valid(), "%v", "readmission retained the excluded assessment")
	next := &base.Execution{Controller: e.Controller}
	next.Reads.Init(st, obj.Named(), nil)
	assert.FatalIf(t, next.Valid(), "%v", "admitted assessment ignored stale output provenance")
}

func TestExecution_PendingProgressKeepsConditionStamp(t *testing.T) {
	t.Parallel()
	st := store.New()
	obj := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	st.AddObject(obj)
	c := base.New(st, nil)
	var messages []string
	st.AddListener(store.EventStatusUpdated, func(_ manifest.NamedResource, payload any) {
		messages = append(messages, payload.(store.StatusInfo).Message)
	}, false)
	c.SetPendingUnlessReady(obj.Named(), "initial progress")
	var reads store.ReadSet
	reads.Init(st, testutil.KustomizationID("apps", "consumer"), nil)
	reads.GetStatus(obj.Named())
	c.SetPendingUnlessReady(obj.Named(), "later progress")
	assert.FatalIf(
		t,
		len(messages) != 2 || messages[0] != "initial progress" || messages[1] != "later progress",
		"progress notifications=%v",
		messages,
	)
	assert.FatalIf(t, !reads.Valid(), "%v", "progress text invalidated pending readiness")
	st.UpdateStatus(obj.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	assert.FatalIf(t, reads.Valid(), "%v", "readiness transition failed to invalidate the observer")
}

func TestExecution_GateReplacement(t *testing.T) {
	t.Parallel()
	st := store.New()
	hr := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "reader",
		Namespace: "apps",
	}
	hr.Chart.Name = "before"
	st.AddObject(hr)
	c := base.New(st, task.NewBounded(2))
	first := controllertest.NewExecution(c, hr.Named())
	defer first.Close()
	fresh := hr.Clone()
	fresh.Chart.Name = "after"
	unsub := st.AddListener(store.EventStatusUpdated, func(id manifest.NamedResource, payload any) {
		if id == hr.Named() && payload.(store.StatusInfo).Status == store.StatusPending {
			st.AddObject(fresh)
		}
	}, false)
	defer unsub()
	first.Dispatch(
		t.Context(),
		manifest.DrainNone,
		first,
		func(first *base.Execution, _ context.Context, obj *manifest.HelmRelease, _ manifest.DrainLevel) error {
			assert.FatalIf(t, obj.Chart.Name != "before", "predecessor changed: %+v", obj)
			c.SetPendingUnlessReady(obj.Named(), "gate replacement")
			_, err := first.RequireRefresh(t.Context(), obj, manifest.GateParents, manifest.DrainNone)
			return err
		},
	)
	assert.FatalIf(
		t,
		first.Valid() || st.GetArtifact(hr.Named(), store.ArtifactContent) != nil,
		"%v",
		"stale gate replacement admitted output",
	)
	second := controllertest.NewExecution(c, hr.Named())
	defer second.Close()
	called := false
	second.Dispatch(
		t.Context(),
		manifest.DrainNone,
		second,
		func(_ *base.Execution, _ context.Context, obj *manifest.HelmRelease, _ manifest.DrainLevel) error {
			called = true
			assert.FatalIf(t, obj.Chart.Name != "after", "successor retained stale declaration: %+v", obj)
			return nil
		},
	)
	assert.FatalIf(t, !called || !second.Valid(), "%v", "replacement declaration did not reconcile")
}

func TestExecution_RetainsReadinessOutcome(t *testing.T) {
	t.Parallel()
	dependency := testutil.KustomizationID("apps", "dependency")
	for _, tc := range []struct {
		name string
		err  error
		want schedule.Kind
	}{
		{name: "terminal", want: schedule.Terminal},
		{name: "blocked", err: &depwait.BlockedError{Deps: []manifest.NamedResource{dependency}}, want: schedule.Blocked},
		{name: "failed", err: &manifest.DependencyFailedError{Failed: []manifest.NamedResource{dependency}}, want: schedule.DependencyFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			object := &manifest.Kustomization{Name: "consumer", Namespace: "apps"}
			st.AddObject(object)
			execution := controllertest.NewExecution(base.New(st, nil), object.Named())
			defer execution.Close()
			execution.Dispatch(
				t.Context(),
				manifest.DrainNone,
				execution,
				func(_ *base.Execution, _ context.Context, _ *manifest.Kustomization, _ manifest.DrainLevel) error {
					return tc.err
				},
			)
			if execution.Outcome() != tc.want {
				t.Fatalf("outcome=%v, want %v", execution.Outcome(), tc.want)
			}
			st.UpdateStatus(
				object.Named(),
				store.StatusInfo{Status: store.StatusReady, Reason: store.ReasonSkipped, Message: "external update"},
			)
			if execution.Outcome() != tc.want {
				t.Fatalf("status update replaced retained outcome: %v", execution.Outcome())
			}
		})
	}
}

func TestFingerprintDedup_InputReplacement(t *testing.T) {
	t.Parallel()
	for _, path := range []string{"borrowed", "nil", "unmarshalable", "absent", "suspended", "borrowed_capture"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			testFingerprintDedupInputReplacementCase(t, &path)
		},
		)
	}
}

func testExecutionDispatchCase(t *testing.T, testCaseInput *struct {
	name string

	obj       manifest.BaseManifest
	filtered  bool
	preflight bool
	message   string
	outcome   store.Outcome
	run       bool
},
) {
	t.Helper()

	st := store.New()
	st.AddObject(testCaseInput.obj)
	id := testCaseInput.obj.Named()
	c := base.New(st, nil)
	opts := base.Options{}
	if testCaseInput.filtered {
		admissionLoader1, _ := admissiontest.New(
			t,
			admissiontest.Config{
				Changes: detectChanges(t, []string{"other.yaml"}, []string{"other.yaml"}),
				Index: &manifest.DiscoveryIndex{
					Records: map[manifest.NamedResource]manifest.DiscoveryRecord{id: {File: "consumer.yaml"}},
				},
				Inventory: st,
				Root:      "",
			},
		)
		admissiontest.Commit(t, admissionLoader1.Options.Session, nil)
		opts.Session, opts.Loader = admissionLoader1.Options.Session, admissionLoader1
	}
	if testCaseInput.preflight {
		st.SetPreflight(id, store.PreflightFailure{Message: "cycle", DependencyCycle: true})
	}
	c.Configure(opts)
	c.StartLifecycle()
	ran := false
	controllertest.NewExecution(c, id).
		Dispatch(t.Context(), manifest.DrainNone, t, func(_ *testing.T, _ context.Context, _ manifest.BaseManifest, _ manifest.DrainLevel) error {
			ran = true
			return nil
		})
	info, _ := st.GetStatus(id)
	assert.FatalIf(t, ran != testCaseInput.run || info.Outcome() != testCaseInput.outcome ||
		info.Message != testCaseInput.message, "ran=%t status=%+v, want ran=%t Ready/%s",
		ran,
		info, testCaseInput.
			run, testCaseInput.
			message,
	)
}

type testExecutionDispatchCase2Inputs struct {
	pendingDataError *bool
	failure          *bool
}

func testExecutionDispatchCase2(t *testing.T, testCaseInput testExecutionDispatchCase2Inputs) {
	t.Helper()

	st := store.New()
	obj := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "consumer",
		Namespace: "apps",
	}
	gate := testutil.KustomizationID("apps", "gate")
	st.AddObject(obj)
	st.UpdateStatus(gate, store.StatusInfo{Status: store.StatusPending, Reason: "", Message: "working"})
	run := controllertest.NewExecution(base.New(st, nil), obj.Named())
	defer run.Close()
	type state struct {
		run           *base.Execution
		obj           *manifest.HelmRelease
		data, failure bool
	}
	var calls, reconciles atomic.Int64
	finish := func(s *state, got *manifest.HelmRelease) error {
		assert.FatalIf(t, got != s.obj, "%v", "resumed with a different captured declaration")
		calls.Add(1)
		_, _, output := s.run.Reads.GetEmission(got.Named())
		defer output.Finish()
		output.Complete = true
		s.run.Emit(t.Context(), got.Named(), &output, nil)
		if s.failure {
			return manifest.NewError(manifest.ErrInput, nil, "synthetic failure")
		}
		return nil
	}
	retained := func() weak.Pointer[state] {
		s := &state{run: run, obj: obj, data: (*testCaseInput.pendingDataError), failure: (*testCaseInput.failure)}
		ref := weak.Make(s)
		run.Dispatch(
			t.Context(),
			manifest.DrainNone,
			s,
			func(s *state, ctx context.Context, got *manifest.HelmRelease, level manifest.DrainLevel) error {
				reconciles.Add(1)
				if s.data {
					return s.run.AwaitData(ctx, base.DataWait{
						Inputs: []depwait.DataDependency{{
							Kind: manifest.KindConfigMap, Namespace: "apps", Name: "values",
							Input:    store.ReferenceFacts{Materializers: []manifest.NamedResource{gate}},
							Optional: true,
						}},
						Resume: func(context.Context, manifest.DrainLevel, []values.Result) error { return finish(s, got) },
					}, level)
				}
				if level == manifest.DrainNone {
					return &depwait.BlockedError{Deps: []manifest.NamedResource{gate}}
				}
				return finish(s, got)
			},
		)
		return ref
	}()
	runtime.GC()
	assert.FatalIf(
		t,
		retained.Value() == nil || run.Outcome() != schedule.Blocked || !run.Valid() ||
			calls.Load() != 0,
		"%v",
		"blocked execution lost its retained state or assessment",
	)
	run.Settle(t.Context(), manifest.DrainForce)
	wantReconciles := int64(2)
	if *testCaseInput.pendingDataError {
		wantReconciles = 1
	}
	if reconciles.Load() != wantReconciles {
		t.Fatalf("reconciles=%d, want %d", reconciles.Load(), wantReconciles)
	}
	info, _ := st.GetStatus(obj.Named())
	if calls.Load() != 1 || run.Outcome() != schedule.Terminal || !run.Valid() ||
		(info.Status == store.StatusFailed) != (*testCaseInput.failure) {
		t.Fatalf("settled execution calls=%d outcome=%v status=%+v", calls.Load(), run.Outcome(), info)
	}
	runtime.GC()
	assert.FatalIf(t, retained.Value() != nil, "%v", "terminal execution retained reconcile state")
	{
		output, ok := st.GetArtifact(obj.Named(), store.ArtifactContent).(*store.Emission)
		assert.FatalIf(t, !ok ||
			output.OutputReads != &run.Reads ||
			!output.OutputReads.Valid(), "%v", "terminal cleanup released accepted output reads")
	}
	runtime.KeepAlive(st)
	runtime.KeepAlive(run)
}

func testExecutionDispatchCase3(t *testing.T, testCaseInput *bool,
) {
	t.Helper()

	st := store.New()
	tasks := task.NewBounded(2)
	parent := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	predicted := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
		Name:      "consumer",
		Namespace: "apps",
	}
	predicted.Chart.Name = "predicted"
	accepted := predicted.Clone()
	accepted.Chart.Name = "accepted"
	for _, object := range []manifest.BaseManifest{parent, predicted} {
		st.AddObject(object)
	}
	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		predicted.Named(): {Productions: []manifest.Production{{Owner: parent.Named()}}},
	}})
	st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusPending, Message: "materializing"})
	c := base.New(st, tasks)
	var bodies atomic.Int64
	var seen atomic.Pointer[manifest.HelmRelease]
	reconcile := func(run *base.Execution, ctx context.Context, obj *manifest.HelmRelease, level manifest.DrainLevel) error {
		if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
			return err
		}
		bodies.Add(1)
		seen.Store(obj)
		return nil
	}
	parked := make(chan struct{})
	var first *base.Execution
	tasks.Go(t.Context(), "dispatch", func(ctx context.Context) {
		first = controllertest.NewExecution(c, predicted.Named())
		first.Dispatch(ctx, manifest.DrainNone, first, reconcile)
		if bodies.Load() != 0 || first.Outcome() != schedule.Blocked || !first.Valid() ||
			!slices.Equal(first.Blocked, []manifest.NamedResource{predicted.Named(), parent.Named()}) {
			t.Errorf(
				"covered prediction: bodies=%d outcome=%v blocked=%v valid=%t",
				bodies.Load(),
				first.Outcome(),
				first.Blocked,
				first.Valid(),
			)
		}
		close(parked)
	})
	tasks.Go(t.Context(), "publish", func(context.Context) {
		tasks.YieldSlot(func() { <-parked })
		next := &store.Emission{Complete: true}
		if *testCaseInput {
			next.Children = []store.Child{{Obj: accepted}}
		}
		st.RecordEmitted(parent.Named(), next, nil)
		st.UpdateStatus(parent.Named(), store.StatusInfo{Status: store.StatusReady})
	})
	tasks.BlockTillDone()
	defer first.Close()
	invalidated := false
	for id := range st.Sweep() {
		invalidated = invalidated || id == predicted.Named()
	}
	if tasks.Failures() != 0 || !invalidated || first.Valid() || bodies.Load() != 0 {
		t.Fatalf(
			"publication: failures=%d invalidated=%t valid=%t bodies=%d",
			tasks.Failures(),
			invalidated,
			first.Valid(),
			bodies.Load(),
		)
	}
	var fresh *base.Execution
	tasks.Go(t.Context(), "redispatch", func(ctx context.Context) {
		first.Settle(ctx, manifest.DrainNone)
		fresh = controllertest.NewExecution(c, predicted.Named())
		fresh.Dispatch(ctx, manifest.DrainNone, fresh, reconcile)
	})
	tasks.BlockTillDone()
	defer fresh.Close()
	info, _ := st.GetStatus(predicted.Named())
	if tasks.Failures() != 0 || !fresh.Valid() {
		t.Fatalf("fresh dispatch: failures=%d valid=%t", tasks.Failures(), fresh.Valid())
	}
	if *testCaseInput {
		if bodies.Load() != 1 || seen.Load() != accepted || info.Outcome() != store.OutcomePassed {
			t.Fatalf("accepted child: bodies=%d seen=%+v status=%+v", bodies.Load(), seen.Load(), info)
		}
	} else if bodies.Load() != 0 || st.GetDeclaration(predicted.Named()) != nil {
		t.Fatalf("empty producer authorized prediction: bodies=%d status=%+v", bodies.Load(), info)
	}
}

func testFingerprintDedupInputReplacementCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	st := store.New()
	c := base.New(st, nil)
	input := &manifest.Kustomization{Name: "input", Namespace: "apps", Path: "A"}
	st.AddObject(input)
	_, _, prior := st.GetEmission(input.Named())
	defer prior.Finish()
	prior.Fingerprint, prior.Complete = manifest.Fingerprint("A"), true
	prior.Manifests = testutil.DocumentOccurrences(
		[]map[string]any{
			manifesttest.Document(manifesttest.ConfigMap("", "A", nil)),
		},
	)
	st.RecordEmitted(input.Named(), &prior, nil)
	run := controllertest.NewExecution(c, input.Named())
	run.Reads.GetDeclaration(input.Named())
	replacement := input.Clone()
	replacement.Path, replacement.Suspend = "B", (*testCaseInput) == "suspended"
	if (*testCaseInput) != "borrowed_capture" {
		st.AddObject(replacement)
	}
	var content any = "A"
	switch *testCaseInput {
	case "borrowed", "borrowed_capture":
		st.SetArtifact(input.Named(), nil)
	case "nil":
		content = nil
	case "unmarshalable":
		content = []any{make(chan int)}
	case "absent":
		st.DeleteObject(input.Named())
	}
	_, _, before := st.GetEmission(input.Named())
	defer before.Finish()
	var fp string
	var handled bool
	var err error
	if (*testCaseInput) == "borrowed_capture" {
		tasks := task.NewBounded(2)
		entered, replaced := make(chan struct{}), make(chan struct{})
		content = blockedFingerprintContent{tasks: tasks, entered: entered, replaced: replaced}
		tasks.Go(t.Context(), "dedup", func(context.Context) {
			fingerprintDedupResult11, fingerprintDedupResult11Err := run.FingerprintDedup(
				t.Context(),
				input.Named(),
				content,
				&store.Emission{},
			)
			fp, handled, err = fingerprintDedupResult11.Fingerprint, fingerprintDedupResult11.Reused, fingerprintDedupResult11Err
		})
		tasks.Go(t.Context(), "replace", func(context.Context) {
			tasks.YieldSlot(func() { <-entered })
			st.AddObject(replacement)
			close(replaced)
		})
		tasks.BlockTillDone()
		assert.FatalIf(t, tasks.Failures() != 0, "%v", "fingerprint task panicked")
	} else {
		fingerprintDedupResult12, fingerprintDedupResult12Err := run.FingerprintDedup(
			t.Context(),
			input.Named(),
			content,
			&store.Emission{},
		)
		fp, handled, err = fingerprintDedupResult12.Fingerprint, fingerprintDedupResult12.Reused, fingerprintDedupResult12Err
	}
	_, _, after := st.GetEmission(input.Named())
	defer after.Finish()
	assert.FatalIf(
		t,
		fp != "" || !handled || err == nil || len(after.Manifests) != len(before.Manifests),
		"stale A accepted: key=%q handled=%t err=%v",
		fp,
		handled,
		err,
	)
	if (*testCaseInput) != "absent" && (*testCaseInput) != "suspended" {
		fingerprintDedupResult13, fingerprintDedupResult13Err := controllertest.NewExecution(c, replacement.Named()).
			FingerprintDedup(t.Context(), replacement.Named(), "B", &store.Emission{})
		fp, handled, err = fingerprintDedupResult13.Fingerprint, fingerprintDedupResult13.Reused, fingerprintDedupResult13Err
		assert.FatalIf(
			t,
			fp != manifest.Fingerprint("B") || handled || err != nil,
			"replacement B cannot prepare: %q %t %v",
			fp,
			handled,
			err,
		)
	}
}
