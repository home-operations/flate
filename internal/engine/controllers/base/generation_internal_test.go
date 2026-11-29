package base

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

type configGenerator struct {
	*manifest.Kustomization

	objects []manifest.BaseManifest
	calls   *atomic.Int64
	err     error
}

func (g *configGenerator) GeneratedObjects() (manifest.Generation, error) {
	g.calls.Add(1)
	return manifest.Generation{Objects: g.objects}, g.err
}

func (g *configGenerator) GeneratedTargets() ([]manifest.ProducerTarget, error) {
	targets := make([]manifest.ProducerTarget, len(g.objects))
	for i, object := range g.objects {
		targets[i] = manifest.ProducerTarget{NamedResource: object.Named()}
	}
	return targets, g.err
}

func TestGeneratedObjects_Lifecycle(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"complete_empty", "replay", "failure", "removed", "invalid_rule", "collision"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testGeneratedObjectsLifecycleCase(t, &mode)
		},
		)
	}
}

func TestGeneratedObjects_WithdrawalBeforeBlockedSource(t *testing.T) {
	t.Parallel()
	s := store.New()
	c := New(s, task.NewBounded(2))
	var calls atomic.Int64
	child := &manifest.ConfigMap{Name: "auxiliary", Namespace: "apps", Data: nil}
	first := &configGenerator{
		Kustomization: &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "first"},
		objects:       []manifest.BaseManifest{child},
		calls:         &calls,
	}
	s.AddObject(first)
	initial := newExecution(c, first.Named())
	initial.Dispatch(
		t.Context(),
		manifest.DrainNone,
		struct{}{},
		func(_ struct{}, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
			_, err := initial.RequireRefresh(ctx, obj, manifest.GateParents, level)
			return err
		},
	)
	next := *first
	next.Kustomization = first.Clone()
	next.Path, next.objects = "second", nil
	s.AddObject(&next)
	run := newExecution(c, next.Named())
	defer run.Close()
	blocked := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Name:      "replacement",
		Namespace: "apps",
	}
	check := func(_ struct{}, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
		if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
			return err
		}
		assert.ErrorIf(
			t,
			s.GetObject(child.Named()) != nil,
			"%v",
			"obsolete generated object remained visible at the source wait",
		)

		return &depwait.BlockedError{Deps: []manifest.NamedResource{blocked}}
	}
	run.Dispatch(t.Context(), manifest.DrainNone, struct{}{}, check)

	assert.FatalIf(t, run.Outcome() != schedule.Blocked, "%v", "execution did not retain the source wait")

	run.Settle(t.Context(), manifest.DrainNone)
	assert.FatalIf(
		t,
		calls.Load() != 2 || run.Outcome() != schedule.Blocked,
		"resumed rule evaluated again: %d",
		calls.Load(),
	)
}

//nolint:paralleltest // This test changes process-global state.
//nolint:paralleltest // The test calls a helper that changes process-global state.
func TestGeneratedObjects_NoRuleNoAllocations(t *testing.T) {
	s := store.New()
	var recording manifest.WorkRecorder
	recording.Key.Tree = manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead}
	s.SetWorkTree(recording.Key.Tree, recording.Scope())
	object := &manifest.Kustomization{Name: "ordinary", Namespace: "apps"}
	s.AddObject(object)
	run := new(Execution)
	run.Init(New(s, task.NewBounded(2)), object.Named())
	defer run.Close()
	run.Reads.GetDeclaration(object.Named())
	reconcile := func(context.Context, *manifest.Kustomization, manifest.DrainLevel) error { return nil }
	{
		allocations := testing.AllocsPerRun(100, func() {
			run.prepared = false
			if err := run.reconcile(t.Context(), object, manifest.DrainNone, reconcile); err != nil {
				t.Fatal(err)
			}
		})
		assert.FatalIf(
			t,
			allocations != 0 || s.HasInventory(object.Named()),
			"no-rule preparation allocations=%g inventory=%t",
			allocations,
			s.HasInventory(object.Named()),
		)
	}
	{
		records := run.Reads.Work().Scope().Snapshot(0)
		assert.FatalIf(t, len(records) != 0, "no-rule preparation recorded physical work: %v", records)
	}
}

func TestGeneratedObjects_AdmissionWithdrawsPartialRule(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"suspended", "excluded", "preflight"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			s := store.New()
			c := New(s, task.NewBounded(2))
			var calls atomic.Int64
			child := &manifest.ConfigMap{Name: "auxiliary", Namespace: "apps", Data: nil}
			object := &configGenerator{
				Kustomization: &manifest.Kustomization{Name: "owner", Namespace: "apps"},
				objects:       []manifest.BaseManifest{child},
				calls:         &calls,
			}
			s.AddObject(object)
			first := newExecution(c, object.Named())
			first.Dispatch(
				t.Context(),
				manifest.DrainNone,
				struct{}{},
				func(_ struct{}, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
					_, err := first.RequireRefresh(ctx, obj, manifest.GateParents, level)
					return err
				},
			)

			assert.FatalIf(
				t,
				s.GetObject(child.Named()) == nil,
				"%v",
				"initial provisional child was not published",
			)

			switch mode {
			case "suspended":
				next := *object
				next.Kustomization = object.Clone()
				next.Suspend = true
				s.AddObject(&next)
			case "excluded":
				s.SetIncluded(object.Named(), false, false, false)
			case "preflight":
				s.SetPreflight(object.Named(), store.PreflightFailure{Message: "cycle", DependencyCycle: true})
			}
			next := newExecution(c, object.Named())
			defer next.Close()
			next.Dispatch(
				t.Context(),
				manifest.DrainNone,
				struct{}{},
				func(struct{}, context.Context, *configGenerator, manifest.DrainLevel) error {
					t.Error("unadmitted producer reached its body")
					return nil
				},
			)

			assert.FatalIf(
				t,
				s.GetObject(child.Named()) != nil || calls.Load() != 1,
				"%v",
				"unadmitted declaration retained or reevaluated its provisional rule",
			)
		})
	}
}

func TestGeneratedObjects_ReplayReadinessAndReceipt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		readmitted bool
	}{{name: "unchanged"}, {name: "readmitted", readmitted: true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testGeneratedObjectsReplayReadinessAndReceiptCase(
				t,
				&tc,
			)
		},
		)
	}
}

func TestGeneratedObjects_OriginalPositions(t *testing.T) {
	t.Parallel()
	prefix := map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "prefix"}}
	discarded := map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "discarded"}}
	other := map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "other"}}
	retained := map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "retained"}}
	original := map[string]any{"data": map[string]any{"value": "${VALUE}"}}
	documents := []manifest.DocOccurrence{
		{Document: prefix},
		{Document: discarded, Ordinal: 1},
		{Document: other, Ordinal: 2},
		{Document: retained, Ordinal: 3},
		{Document: discarded, Ordinal: 4},
	}
	originals := map[int]map[string]any{0: prefix, 1: discarded, 2: other, 3: original, 4: discarded}
	emission := store.Emission{Manifests: documents, Originals: originals}
	missing := map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"name": "missing"}}
	generationDocuments(&emission, []store.Child{{Doc: missing, VisibleGeneration: true}})
	assert.Equal(t, &emission.Manifests[0], &documents[0])
	emission.Originals[3] = discarded
	assert.Diff(t, originals[3], discarded)
	emission.Originals[3] = original
	generationDocuments(&emission, []store.Child{
		{Doc: discarded, VisibleGeneration: true},
		{Doc: other, VisibleGeneration: true},
	})
	assert.Diff(t, emission.Manifests, []manifest.DocOccurrence{{Document: prefix}, {Document: retained, Ordinal: 3}})
	assert.Diff(t, emission.Originals, map[int]map[string]any{0: prefix, 1: original})
	assert.Diff(t, documents, []manifest.DocOccurrence{
		{Document: prefix},
		{Document: discarded, Ordinal: 1},
		{Document: other, Ordinal: 2},
		{Document: retained, Ordinal: 3},
		{Document: discarded, Ordinal: 4},
	})
	assert.Diff(t, originals, map[int]map[string]any{0: prefix, 1: discarded, 2: other, 3: original, 4: discarded})
}

func TestGeneratedObjects_ProvisionalDropsReplacedOriginal(t *testing.T) {
	t.Parallel()
	s := store.New()
	var calls atomic.Int64
	child := &manifest.ConfigMap{Name: "generated", Namespace: "apps"}
	owner := &configGenerator{
		Kustomization: &manifest.Kustomization{Name: "owner", Namespace: "apps"},
		objects:       []manifest.BaseManifest{child},
		calls:         &calls,
	}
	id := owner.Named()
	s.AddObject(owner)
	document := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": child.Name, "namespace": child.Namespace},
	}
	original := map[string]any{"data": map[string]any{"value": "${VALUE}"}}
	_, _, initial := s.GetEmission(id)
	defer initial.Finish()
	initial.Children = []store.Child{{Obj: child, Doc: document, Generated: true, VisibleGeneration: true}}
	initial.Manifests = []manifest.DocOccurrence{{Document: document}}
	initial.Originals = map[int]map[string]any{0: original}
	initial.Complete = true
	s.RecordEmitted(id, &initial, nil)

	run := newExecution(New(s, task.NewBounded(2)), id)
	defer run.Close()
	_, _, before := run.Reads.GetEmission(id)
	defer before.Finish()
	assert.Diff(t, before.Originals, map[int]map[string]any{0: original})
	assert.NoError(t, run.prepare(t.Context(), owner))
	_, _, after := s.GetEmission(id)
	defer after.Finish()
	assert.Equal(t, len(after.Manifests), 0)
	assert.Equal(t, len(after.Originals), 0)
	assert.Equal(t, calls.Load(), 1)
	assert.Equal(t, s.HasGeneratedObjects(id), true)
}

func TestExecution_FingerprintReplayOriginal(t *testing.T) {
	t.Parallel()
	s := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	id := owner.Named()
	s.AddObject(owner)
	controller := New(s, task.NewBounded(2))
	run := newExecution(controller, id)
	defer run.Close()
	document := map[string]any{"data": map[string]any{"value": "output"}}
	original := map[string]any{"data": map[string]any{"value": "${VALUE}"}}
	_, _, completed := run.Reads.GetEmission(id)
	completed.Manifests = []manifest.DocOccurrence{{Document: document}}
	completed.Originals = map[int]map[string]any{0: original}
	completed.Fingerprint, completed.Complete = manifest.Fingerprint("input"), true
	completed.Finish()

	_, _, receiving := run.Reads.GetEmission(id)
	defer receiving.Finish()
	assert.Equal(t, len(receiving.Originals), 0)
	result, err := run.FingerprintDedup(t.Context(), id, "input", &receiving)
	assert.NoError(t, err)
	assert.Equal(t, result.Reused, true)
	assert.Diff(t, receiving.Originals, completed.Originals)
	assert.Diff(t, receiving.Manifests, completed.Manifests)
}

func TestExecution_ConstructionReplayOriginal(t *testing.T) {
	t.Parallel()
	s := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
	s.AddObject(owner)
	dependency := &manifest.ConfigMap{Name: "input", Namespace: "apps", Data: map[string]any{"value": "first"}}
	s.AddObject(dependency)
	controller := New(s, task.NewBounded(2))
	first := newExecution(controller, owner.Named())
	assert.Equal(t, first.Reads.GetObject(dependency.Named()), manifest.BaseManifest(dependency))
	defer first.Close()
	first.construction = true
	document := map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "generated"},
		"data": map[string]any{"value": "output"},
	}
	original := manifest.DeepCopyMap(document)
	original["data"].(map[string]any)["value"] = "${VALUE}"
	output := store.Emission{
		Manifests: []manifest.DocOccurrence{{Document: document}}, Originals: map[int]map[string]any{0: original},
		Fingerprint: manifest.Fingerprint(document), Complete: true,
	}
	defer output.Finish()
	assert.NoError(t, first.Emit(t.Context(), owner.Named(), &output, nil))
	s.UpdateStatus(owner.Named(), store.StatusInfo{Status: store.StatusReady})
	s.AddObject(&manifest.ConfigMap{Name: dependency.Name, Namespace: dependency.Namespace})
	s.AddObject(dependency)
	_, _, receiving := s.GetEmission(owner.Named())
	defer receiving.Finish()
	assert.Equal(t, receiving.OutputReads.Valid(), false)
	assert.Equal(t, len(receiving.Originals), 0)
	second := newExecution(controller, owner.Named())
	defer second.Close()
	second.initial, _ = s.GetStatus(owner.Named())
	assert.Equal(t, second.replayConstruction(t.Context(), owner.Named()), true)
	_, _, got := s.GetEmission(owner.Named())
	defer got.Finish()
	assert.Diff(t, got.Originals, output.Originals)
	assert.Diff(t, got.Manifests, output.Manifests)
}

func testGeneratedObjectsLifecycleCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	s := store.New()
	c := New(s, task.NewBounded(2))
	var calls atomic.Int64
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "auxiliary"}
	first := &configGenerator{
		Kustomization: &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "first"},
		objects: []manifest.BaseManifest{
			&manifest.ConfigMap{Name: id.Name, Namespace: id.Namespace, Data: map[string]any{"value": "first"}},
		},
		calls: &calls,
	}
	s.AddObject(first)
	run := newExecution(c, first.Named())
	var rendered store.Child
	run.Dispatch(
		t.Context(),
		manifest.DrainNone,
		run,
		func(run *Execution, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
			if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
				return err
			}
			_, _, next := run.Reads.GetEmission(first.Named())
			defer next.Finish()
			rendered = store.Child{
				Obj: &manifest.ConfigMap{
					Name:      "rendered",
					Namespace: "apps",
					Data:      map[string]any{"value": "rendered"},
				},
			}
			next.Children, next.Complete, next.Fingerprint = []store.Child{
				rendered,
			}, true, manifest.Fingerprint(
				"same",
			)
			return run.Emit(t.Context(), first.Named(), &next, nil)
		},
	)

	assert.FatalIf(
		t,
		run.Outcome() != schedule.Terminal || s.GetObject(id) == nil,
		"%v",
		"first execution did not publish its generated object",
	)

	next := *first
	next.Kustomization = first.Clone()
	next.Path = "second"
	next.objects = []manifest.BaseManifest{
		&manifest.ConfigMap{Name: id.Name, Namespace: id.Namespace, Data: map[string]any{"value": "second"}},
	}
	if (*testCaseInput) == "removed" {
		next.objects = nil
	}
	if (*testCaseInput) == "invalid_rule" {
		next.err = manifest.ErrInput
	}
	s.AddObject(&next)
	second := newExecution(c, next.Named())
	defer second.Close()
	second.Dispatch(
		t.Context(),
		manifest.DrainNone,
		second,
		func(run *Execution, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
			if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
				return err
			}
			switch *testCaseInput {
			case "failure":
				return manifest.ErrInput
			case "replay":
				fingerprintDedupResult, err := run.FingerprintDedup(
					t.Context(),
					next.Named(),
					"same",
					&store.Emission{},
				)
				handled := fingerprintDedupResult.Reused

				assert.ErrorIf(t, !handled, "%v", "completed output was unavailable for replay")

				return err
			}
			_, _, output := run.Reads.GetEmission(next.Named())
			defer output.Finish()
			output.Children, output.Manifests, output.Complete = nil, nil, true
			if (*testCaseInput) == "collision" {
				doc := map[string]any{
					"apiVersion": "v1",
					"kind":       manifest.KindConfigMap,
					"metadata":   map[string]any{"name": id.Name, "namespace": id.Namespace},
					"data":       map[string]any{"value": "authored"},
				}
				parseChildrenResult := run.ParseChildren(
					&next,
					[]manifest.DocOccurrence{{Document: doc}},
					manifest.ParseDocOptions{},
				)
				output.Children, output.Manifests, output.Failures = parseChildrenResult.Children, parseChildrenResult.Visible, parseChildrenResult.Failures
			}
			return run.Emit(t.Context(), next.Named(), &output, nil)
		},
	)
	assert.FatalIf(t, calls.Load() != 2, "rule evaluated %d times, want once per declaration", calls.Load())
	_, _, output := s.GetEmission(next.Named())
	defer output.Finish()
	if (*testCaseInput) == "removed" || (*testCaseInput) == "invalid_rule" {
		assert.FatalIf(t, s.GetObject(id) != nil ||
			slices.ContainsFunc(
				output.Children,
				func(child store.Child) bool { return child.Generated },
			), "%v", "empty or invalid rule retained an obsolete generated object")
	} else {
		value := s.GetObject(id).(*manifest.ConfigMap).Data["value"]
		want := "second"
		if (*testCaseInput) == "collision" {
			want = "authored"
		}
		assert.FatalIf(
			t,
			value != want || s.ReportHidden(id) != ((*testCaseInput) != "collision"),
			"representative=%v hidden=%t",
			value,
			s.ReportHidden(id),
		)
	}

	assert.FatalIf(
		t, (*testCaseInput) ==
			"failure" && s.GetObject(rendered.Obj.Named()) == nil, "%v",
		"partial failure discarded ordinary rendered inventory",
	)
}

func testGeneratedObjectsReplayReadinessAndReceiptCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		readmitted bool
	},
) {
	t.Helper()

	s := store.New()
	c := New(s, task.NewBounded(2))
	var calls atomic.Int64
	child := &manifest.ConfigMap{Name: "auxiliary", Namespace: "apps", Data: nil}
	object := &configGenerator{
		Kustomization: &manifest.Kustomization{Name: "owner", Namespace: "apps"},
		objects:       []manifest.BaseManifest{child},
		calls:         &calls,
	}
	s.AddObject(object)
	receipt := &manifest.RenderReceipt{}
	original := map[string]any{"data": map[string]any{"VALUE": "${INPUT}"}}
	first := newExecution(c, object.Named())
	first.Dispatch(
		t.Context(),
		manifest.DrainNone,
		first,
		func(run *Execution, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
			if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
				return err
			}
			_, _, output := run.Reads.GetEmission(object.Named())
			defer output.Finish()
			doc := map[string]any{
				"apiVersion": "v1",
				"kind":       "ConfigMap",
				"metadata":   map[string]any{"name": "rendered", "namespace": "apps"},
				"data":       map[string]any{"VALUE": "output"},
			}
			output.Children = append(
				output.Children,
				store.Child{
					Obj: &manifest.ConfigMap{
						Name:      "rendered",
						Namespace: "apps",
						Data:      map[string]any{"VALUE": "output"},
					},
					Doc: doc,
				},
			)
			output.Manifests = []manifest.DocOccurrence{{Document: doc}}
			output.Originals = map[int]map[string]any{0: original}
			output.Complete, output.Fingerprint, output.Render = true, manifest.Fingerprint("same"), receipt
			return run.Emit(t.Context(), object.Named(), &output, nil)
		},
	)
	if testCaseInput.readmitted {
		s.SetIncluded(object.Named(), false, false, false)
		s.UpdateStatus(
			object.Named(),
			store.StatusInfo{Status: store.StatusReady, Reason: store.ReasonUnchanged},
		)
		s.SetIncluded(object.Named(), true, true, false)

		{
			info, _ := s.GetStatus(object.Named())
			assert.FatalIf(
				t,
				info.Outcome() != store.OutcomePending,
				"readmitted output remained ready: %+v",
				info,
			)
		}
	}
	var authority store.ReadSet
	authority.Init(s, manifest.NamedResource{Name: "artifact-reader"}, nil)
	defer authority.Retire()
	authority.GetArtifact(object.Named(), store.ArtifactContent)
	var events atomic.Int64
	stop := s.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, _ any) {
		if id == object.Named() {
			events.Add(1)
		}
	}, false)
	defer stop()
	second := newExecution(c, object.Named())
	defer second.Close()
	second.Dispatch(
		t.Context(),
		manifest.DrainNone,
		second,
		func(run *Execution, ctx context.Context, obj *configGenerator, level manifest.DrainLevel) error {
			if _, err := run.RequireRefresh(ctx, obj, manifest.GateParents, level); err != nil {
				return err
			}
			fingerprintDedupResult2, err := run.FingerprintDedup(t.Context(), object.Named(), "same", &store.Emission{})
			handled := fingerprintDedupResult2.Reused

			assert.ErrorIf(
				t,
				!handled,
				"%v",
				"completed render was unavailable after provisional publication",
			)

			return err
		},
	)
	assert.FatalIf(
		t,
		!testCaseInput.readmitted && (!authority.Valid() || events.Load() != 0),
		"unchanged generated preparation invalidated output: valid=%t events=%d",
		authority.Valid(),
		events.Load(),
	)
	wantReceipt := receipt
	if testCaseInput.readmitted {
		wantReceipt = nil
	}
	{
		output, _ := s.GetArtifact(object.Named(), store.ArtifactContent).(*store.Emission)
		assert.FatalIf(t, output == nil ||
			output.Render != wantReceipt ||
			second.Disposition != store.AssessmentReused, "replay receipt = %v, reused = %t", output, second.Disposition == store.AssessmentReused)
		assert.Diff(t, output.Originals, map[int]map[string]any{0: original})
	}

	{
		info, _ := s.GetStatus(object.Named())
		assert.FatalIf(
			t,
			info.Outcome() != store.OutcomePassed,
			"accepted replay did not restore readiness: %+v",
			info,
		)
	}
}

func TestGeneratedObjects_EffectiveChildWithdrawal(t *testing.T) {
	t.Parallel()
	for _, version := range []struct{ flux, api, kind, field, prefix string }{
		{"2.5.x", "v1beta2", manifest.KindOCIRepository, "url", "oci://"},
		{"2.6.x", "v1", manifest.KindOCIRepository, "url", "oci://"},
		{"2.5.x", "v1beta2", manifest.KindBucket, "endpoint", ""},
		{"2.6.x", "v1", manifest.KindBucket, "endpoint", ""},
	} {
		t.Run(version.kind+"/"+version.flux, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			c := New(st, task.NewBounded(2))
			parent := &manifest.Kustomization{Name: "owner", Namespace: "apps"}
			st.AddObject(parent)
			instance := &manifest.RawObject{
				Kind: "FluxInstance", APIVersion: manifest.FluxOperatorDomain + "/v1",
				Name: "instance", Namespace: "apps",
				Spec: map[string]any{
					"distribution": map[string]any{"version": version.flux},
					"sync": map[string]any{
						"kind": version.kind, "url": version.prefix + "before.example.invalid",
						"ref": "latest", "path": "./entry",
					},
					"kustomize": map[string]any{"patches": []any{
						map[string]any{
							"patch": "apiVersion: source.toolkit.fluxcd.io/" + version.api + "\nkind: " + version.kind + "\n" +
								"metadata: {name: apps, namespace: apps}\nspec: {" + version.field + ": '" +
								version.prefix + "after.example.invalid'}\n",
						},
					}},
				},
			}
			run := newExecution(c, parent.Named())
			defer run.Close()
			err := run.Emit(t.Context(), parent.Named(), &store.Emission{
				Children: []store.Child{{Obj: instance}}, Complete: true,
			}, nil)
			assert.NoError(t, err)
			id := manifest.NamedResource{
				Group: manifest.SourceDomain, Kind: version.kind,
				Name: "apps", Namespace: "apps",
			}
			child, doc, sourceEmission := st.GetEmission(id)
			sourceEmission.Finish()
			assert.FatalIf(t, child == nil, "generated source %s missing", id)
			assert.Equal(t, child.Named(), id)
			spec, ok := doc["spec"].(map[string]any)
			assert.FatalIf(t, !ok, "generated source document = %v", doc)
			assert.Equal(t, spec[version.field], any(version.prefix+"after.example.invalid"))
			assert.Equal(t, manifest.DocAPIVersion(doc), manifest.SourceDomain+"/"+version.api)
			assert.Equal(t, st.EmissionOwner(id), parent.Named())
			syncRoot := testutil.KustomizationID("apps", "apps")
			_, rootDocument, rootEmission := st.GetEmission(syncRoot)
			rootEmission.Finish()
			assert.Equal(t, rootDocument["kind"], any(manifest.KindKustomization))
			assert.Equal(t, st.EmissionOwner(syncRoot), parent.Named())

			err = run.Emit(t.Context(), parent.Named(), &store.Emission{}, nil)
			assert.NoError(t, err)
			assert.Equal(t, st.GetDeclaration(id) != nil, true)
			assert.Equal(t, st.GetDeclaration(syncRoot) != nil, true)

			err = run.Emit(t.Context(), parent.Named(), &store.Emission{Complete: true}, nil)
			assert.NoError(t, err)
			assert.Equal(t, st.GetDeclaration(id), nil)
			assert.Equal(t, st.GetDeclaration(syncRoot), nil)
		})
	}
}
