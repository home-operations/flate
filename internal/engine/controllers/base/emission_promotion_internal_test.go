package base

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/engine/selection"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestKeepEmitted_LatePromotionConverges(t *testing.T) {
	t.Parallel()
	for _, before := range []bool{true, false} {
		t.Run(map[bool]string{true: "before_admission", false: "after_admission"}[before], func(t *testing.T) {
			t.Parallel()
			testKeepEmittedLatePromotionConvergesCase(
				t,
				&before,
			)
		},
		)
	}
}

func TestKeepEmitted_ConcurrentAdmissionRefiresOnce(t *testing.T) {
	t.Parallel()
	s := store.New()
	slots := task.NewBounded(2)
	c := New(s, slots)
	parent := testutil.KustomizationID("apps", "parent")
	source := &manifest.OCIRepository{Name: "chart", Namespace: "apps"}
	for _, object := range []manifest.BaseManifest{
		&manifest.Kustomization{Name: parent.Name, Namespace: parent.Namespace}, source,
	} {
		s.AddObject(object)
	}
	s.SetIncluded(source.Named(), false, 0)
	child := &manifest.HelmRelease{
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: source.Name},
		Name:      "consumer",
		Namespace: "apps",
		Chart:     manifest.HelmChart{Source: source.Named()},
	}
	index := &manifest.DiscoveryIndex{
		Records: map[manifest.NamedResource]manifest.DiscoveryRecord{parent: {File: "parent.yaml"}},
	}
	filterLoader, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{"parent.yaml"}, []string{"parent.yaml"}),
			Index:     index,
			Inventory: s,
			Root:      "/repo",
		},
	)
	admissiontest.Commit(t, filterLoader.Options.Session, nil)
	filter := filterLoader.Options.Session
	c.Configure(Options{Session: filter, Index: index, Loader: filterLoader})
	captured := new(Execution)
	captured.Init(c, source.Named())
	defer captured.Close()
	captured.Reads.GetObject(source.Named())
	assert.Equal(t, captured.Reads.Admitted(), false)
	captured.Reads.Accept(store.AssessmentReconciled)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(2)
	for range 2 {
		slots.Go(t.Context(), "admit", func(context.Context) {
			ready.Done()
			<-start
			c.KeepEmitted(
				t.Context(),
				parent,
				selection.PrepareRequest{Generation: []store.Child{{Obj: child}}, Reads: nil},
			)
		})
	}
	ready.Wait()
	close(start)
	slots.BlockTillDone()
	assert.Equal(t, slots.Failures(), 0)
	assert.Diff(t, slices.Collect(s.Sweep()), []manifest.NamedResource{source.Named()})
	assert.Equal(t, captured.Reads.Valid(), false)
	assert.Equal(t, len(slices.Collect(s.Sweep())), 0)
	assert.Equal(t, filter.Snapshot().Reconcile(source.Named()), true)
}

func TestFingerprintDedup_IncomingSelectionEvidence(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"emit", "matching", "replacing", "cached", "accepted"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			testFingerprintDedupIncomingSelectionEvidenceCase(
				t,
				&mode,
			)
		},
		)
	}
}

func TestRequire_PromotesPresentRuntimeInput(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"readiness", "dispatch"} {
		t.Run(

			first,

			func(t *testing.T) {
				t.Parallel()
				st := store.New()
				var tree manifest.WorkRecorder
				tree.Key.Tree = manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead}
				st.SetWorkTree(tree.Key.Tree, tree.Scope())
				consumer := &manifest.HelmRelease{Name: "consumer", Namespace: "apps"}
				input := &manifest.HelmChartSource{Name: "generated", Namespace: "apps"}
				for _, object := range []manifest.BaseManifest{
					consumer,
					input,
				} {
					st.AddObject(object)
				}
				l, _ := admissiontest.New(
					t,
					admissiontest.Config{
						Inventory: st,
						Request:   selection.Request{Roots: []manifest.NamedResource{consumer.Named()}},
					},
				)
				admissiontest.Commit(t, l.Options.Session, nil)
				st.SetIncluded(input.Named(), false, 0)
				c := New(st, task.NewBounded(2))
				c.Configure(Options{Loader: l, Session: l.Options.Session, Index: l.Index})
				var execution Execution
				execution.Init(c, consumer.Named())
				defer execution.Close()
				dispatch := func() {
					_, err := c.KeepEmitted(
						t.Context(),
						manifest.NamedResource{},
						selection.PrepareRequest{Generation: []store.Child{{Obj: consumer}}, Reads: &execution.Reads},
					)
					assert.NoError(t, err)
				}
				if first == "dispatch" {
					dispatch()
				}
				err := execution.Require(
					t.Context(),
					[]manifest.DependencyRef{
						{
							NamedResource: input.Named(),
							Artifact:      true,
							ChartSource:   true,
						},
					},
					manifest.DrainNone,
				)
				assert.FatalIf(t, err == nil, "%v", "the input without acquired content did not block")
				assert.FatalIf(
					t,
					!l.Options.Session.Snapshot().Reconcile(input.Named()),
					"%v",
					"a present runtime input was left excluded from acquisition",
				)
				if first == "readiness" {
					dispatch()
				}
				assert.Equal(
					t,
					execution.Reads.Work().Scope().Admission().Counts,
					manifest.WorkCounts{
						Attempts:      2,
						Completed:     2,
						OwnerPrepares: 2,
					},
				)
			},
		)
	}
}

func TestKeepEmitted_RequiredDeclarationSurvivesAdmissionRetry(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{LocalPath: root, FS: fstest.MapFS{
		"owner.yaml":             manifesttest.ManifestFile(manifesttest.Kustomization("apps", "owner", "./app")),
		"app/kustomization.yaml": {Data: []byte(manifesttest.Resources("cm.yaml"))},
		"app/cm.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "input", map[string]string{"value": "test"}),
		),
	}})
	l := loader.New(st)
	l.SourceRoot = root
	l.Options.Changes = detectChanges(t, []string{"unrelated.yaml"}, []string{"unrelated.yaml"})
	l.Options.Session, _ = selection.New(st, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, false))
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "input"}
	st.SetIncluded(input, true, store.DemandOrdinary)
	c := New(st, task.NewBounded(2))
	c.Configure(Options{Loader: l, Session: l.Options.Session, Index: l.Index})
	var reads store.ReadSet
	reads.Init(st, manifest.NamedResource{}, nil)
	defer reads.Retire()
	reads.RequireData(input)
	_, err = c.KeepEmitted(
		t.Context(),
		manifest.NamedResource{},
		selection.PrepareRequest{Generation: nil, Reads: &reads},
	)
	assert.NoError(t, err)
	owner := testutil.KustomizationID("apps", "owner")
	assert.Equal(t, l.Options.Session.Snapshot().Reconcile(owner), true)
	assert.Equal(t, st.GetDeclaration(owner) != nil, true)
}

func TestKeepEmitted_DirtyInputDoesNotConsumeReaders(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{LocalPath: root, FS: fstest.MapFS{
		"input.yaml": manifesttest.ManifestFile(
			manifesttest.ConfigMap("apps", "input", map[string]string{"VALUE": "stable"}),
		),
		"consumer.yaml": manifesttest.ManifestFile(
			&kustomizev1.Kustomization{
				Name:      "consumer",
				Namespace: "apps",
				Spec: kustomizev1.KustomizationSpec{
					Path: "./app",
					PostBuild: &kustomizev1.PostBuild{
						SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "input"}},
					},
				},
			},
		),
	}})
	l := loader.New(st)
	l.SourceRoot = root
	l.Options.Changes = detectChanges(t, nil, nil)
	l.Options.Session, _ = selection.New(st, l, selection.Request{Changed: true})
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	input := &manifest.ConfigMap{Name: "input", Namespace: "apps", Data: map[string]any{"VALUE": "stable"}}
	consumer := &manifest.Kustomization{
		Name:      "consumer",
		Namespace: "apps",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "input"}},
		},
	}
	for _, object := range []manifest.BaseManifest{input, consumer} {
		st.AddObject(object)
	}
	c := New(st, nil)
	c.Configure(Options{Loader: l, Session: l.Options.Session, Index: l.Index})
	var initial store.ReadSet
	initial.Init(st, manifest.NamedResource{}, nil)
	initial.RequireData(input.Named())
	_, initialErr := c.KeepEmitted(t.Context(), manifest.NamedResource{}, selection.PrepareRequest{Reads: &initial})
	assert.NoError(t, initialErr)
	initial.Close()
	var reads store.ReadSet
	reads.Init(st, input.Named(), nil)
	defer reads.Retire()
	reads.GetObject(input.Named())
	_, err = c.KeepEmitted(
		t.Context(),
		manifest.NamedResource{},
		selection.PrepareRequest{Generation: []store.Child{{Obj: input}}, Reads: &reads},
	)
	assert.NoError(t, err)
	assert.Equal(t, reads.Valid(), true)
	st.DeleteObject(consumer.Named())
	assert.FatalIf(t, !reads.Valid(), "%v", "reader publication invalidated the input that only admitted it")
}

func TestDispatch_AdmissionDoesNotConsumeProducerInventory(t *testing.T) {
	t.Parallel()
	st := store.New()
	producer := &manifest.ResourceSet{Name: "producer", Namespace: "apps"}
	child := &manifest.ExternalArtifact{Name: "child", Namespace: "apps"}
	st.AddObject(producer)
	var publication store.ReadSet
	publication.Init(st, producer.Named(), nil)
	defer publication.Close()
	_, _, first := publication.GetEmission(producer.Named())
	defer first.Finish()
	first.Children = []store.Child{{Obj: child}}
	publication.Bind(&first)
	st.RecordEmitted(producer.Named(), &first, nil)
	assert.Equal(t, st.GetObject(child.Named()), manifest.BaseManifest(child))
	l := loader.New(st)
	l.Options.Changes = detectChanges(t, nil, nil)
	l.Options.Session, _ = selection.New(st, l, selection.Request{Changed: true})
	admissiontest.Commit(t, l.Options.Session, nil)
	c := New(st, nil)
	c.Configure(Options{Loader: l, Session: l.Options.Session, Index: l.Index})
	var execution Execution
	execution.Init(c, child.Named())
	defer execution.Close()
	execution.Dispatch(
		t.Context(),
		manifest.DrainNone,
		struct{}{},
		func(struct{}, context.Context, *manifest.ExternalArtifact, manifest.DrainLevel) error {
			t.Error("excluded child reconciled")
			return nil
		},
	)
	assert.Equal(t, execution.Reads.Valid(), true)
	_, _, next := publication.GetEmission(producer.Named())
	defer next.Finish()
	next.Children = []store.Child{{Obj: &manifest.ExternalArtifact{Name: "unrelated", Namespace: "apps"}}}
	publication.Bind(&next)
	st.RecordEmitted(producer.Named(), &next, nil)

	assert.FatalIf(
		t,
		!execution.Reads.Valid(),
		"%v",
		"unrelated partial publication invalidated the child's admission-only inventory proof",
	)
}

func TestDispatch_ReusesStableDeclarationGeneration(t *testing.T) {
	t.Parallel()
	st := store.New()
	object := &manifest.Kustomization{Name: "app", Namespace: "apps", Path: "original"}
	id := object.Named()
	st.AddObject(object)
	l, session := admissiontest.New(t, admissiontest.Config{
		Inventory: st, Changes: detectChanges(t, nil, nil),
	})
	admissiontest.Commit(t, session, nil)
	c := New(st, nil)
	c.Configure(Options{Loader: l, Session: session, Index: l.Index})
	reconcile := func(struct{}, context.Context, *manifest.Kustomization, manifest.DrainLevel) error {
		t.Error("unchanged declaration reconciled")
		return nil
	}
	var first, repeated, changed Execution
	first.Init(c, id)
	t.Cleanup(first.Close)
	first.Dispatch(t.Context(), manifest.DrainNone, struct{}{}, reconcile)
	generation := first.dispatchGeneration
	assert.FatalIf(t, len(generation) != 1, "generation length = %d", len(generation))

	repeated.Init(c, id)
	t.Cleanup(repeated.Close)
	repeated.Take(schedule.Result{Assessment: &first})
	repeated.Dispatch(t.Context(), manifest.DrainNone, struct{}{}, reconcile)
	assert.Equal(t, &repeated.dispatchGeneration[0], &generation[0])

	replacement := object.Clone()
	replacement.Path = "replacement"
	st.AddObject(replacement)
	changed.Init(c, id)
	t.Cleanup(changed.Close)
	changed.Take(schedule.Result{Assessment: &repeated})
	changed.Dispatch(t.Context(), manifest.DrainNone, struct{}{}, reconcile)
	assert.Equal(t, changed.dispatchGeneration[0].Obj, manifest.BaseManifest(replacement))
	assert.Equal(t, generation[0].Obj, manifest.BaseManifest(object))
}

func TestDispatch_AssessesAcceptedOrderingWithoutReadmission(t *testing.T) {
	t.Parallel()
	st := store.New()
	target := &manifest.Kustomization{Name: "target", Namespace: "apps", Path: "target"}
	reader := &manifest.Kustomization{
		Name: "reader", Namespace: "apps", Path: "reader",
		DependsOn: []kustomizev1.DependencyReference{{Name: target.Name}},
	}
	for _, obj := range []*manifest.Kustomization{target, reader} {
		st.AddObject(obj)
	}
	const edited = "reader.yaml"
	l, session := admissiontest.New(t, admissiontest.Config{
		Inventory: st, Changes: detectChanges(t, []string{edited}, []string{edited}),
		Index: &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			reader.Named(): {File: edited},
		}},
	})
	admissiontest.Commit(t, session, nil)
	id := target.Named()
	assert.Equal(t, session.Snapshot().ReadinessDemand(id), true)
	assert.Equal(t, session.Snapshot().EvaluationOnly(id), true)
	c := New(st, nil)
	c.Configure(Options{Loader: l, Session: session, Index: l.Index})
	var execution Execution
	execution.Init(c, id)
	t.Cleanup(execution.Close)
	execution.Dispatch(t.Context(), manifest.DrainNone, struct{}{},
		func(struct{}, context.Context, *manifest.Kustomization, manifest.DrainLevel) error {
			t.Error("evaluation-only prerequisite reconciled")
			return nil
		})
	assert.Equal(t, execution.Reads.OrderingAssessed(), true)
	assert.Equal(t, len(execution.dispatchGeneration), 0)
}

func TestCaptureRequirements_WithdrawsOrdering(t *testing.T) {
	t.Parallel()
	st := store.New()
	reader := &manifest.Kustomization{Name: "reader", Namespace: "apps", Path: "reader"}
	target := &manifest.Kustomization{Name: "target", Namespace: "apps", Path: "target"}
	st.AddObject(reader)
	st.AddObject(target)
	const edited = "reader.yaml"
	l, session := admissiontest.New(t, admissiontest.Config{
		Inventory: st, Changes: detectChanges(t, []string{edited}, []string{edited}),
		Index: &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			reader.Named(): {File: edited},
		}},
	})
	admissiontest.Commit(t, session, nil)
	c := New(st, nil)
	c.Configure(Options{Loader: l, Session: session, Index: l.Index})
	var first, next Execution
	first.Init(c, reader.Named())
	t.Cleanup(first.Close)
	first.Reads.RequireOrdering(&store.OrderingEdge{Target: target.Named()})
	assert.NoError(t, first.captureRequirements(t.Context(), nil))

	var unchanged Execution
	unchanged.Init(c, reader.Named())
	t.Cleanup(unchanged.Close)
	unchanged.Reads.RequireOrdering(&store.OrderingEdge{Target: target.Named()})
	assert.NoError(t, unchanged.captureRequirements(t.Context(), nil))
	assert.ErrorIf(t, unchanged.AdmissionPreparation != nil, "matching ordering edges prepared an admission")

	next.Init(c, reader.Named())
	t.Cleanup(next.Close)
	next.Reads.AssessOrdering()
	before := session.Snapshot()
	assert.Equal(t, before.HasOrderingFor(reader.Named()), true)
	assert.Equal(t, before.ReadinessDemand(target.Named()), true)
	assert.NoError(t, next.captureRequirements(t.Context(), nil))
	after := session.Snapshot()
	assert.Equal(t, after.HasOrderingFor(reader.Named()), false)
	assert.Equal(t, after.ReadinessDemand(target.Named()), false)
}

func testKeepEmittedLatePromotionConvergesCase(
	t *testing.T,
	testCaseInput *bool,
) {
	t.Helper()

	for range 2 {
		s := store.New()
		tasks := task.NewBounded(2)
		c := New(s, tasks)
		parent := &manifest.Kustomization{Name: "dependency", Namespace: "apps"}
		primary := &manifest.Kustomization{
			Name:      "changed",
			Namespace: "apps",
			PostBuild: &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: "settings"},
				},
			},
		}
		settings := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "settings"}
		source := &manifest.GitRepository{Name: "late-source", Namespace: "apps"}
		child := &manifest.Kustomization{
			Name:      "late-consumer",
			Namespace: "apps",
			SourceRef: kustomizev1.CrossNamespaceSourceReference{
				Kind: manifest.KindGitRepository,
				Name: source.Name,
			},
		}
		for _, object := range []manifest.BaseManifest{parent, primary} {
			s.AddObject(object)
		}
		index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			primary.Named(): {File: "changed.yaml"},
			settings: {
				Productions: []manifest.Production{{Owner: parent.Named(), Source: manifest.BootstrapSourceID}},
			},
		}}
		filterLoader, _ := admissiontest.New(
			t,
			admissiontest.Config{
				Changes:   detectChanges(t, []string{"changed.yaml"}, []string{"changed.yaml"}),
				Index:     index,
				Inventory: s,
				Root:      "",
			},
		)
		admissiontest.Commit(t, filterLoader.Options.Session, nil)
		filter := filterLoader.Options.Session
		c.Configure(Options{Session: filter, Index: index, Loader: filterLoader})
		var rendered string
		arrived := false
		stop := s.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, _ any) {
			if id != child.Named() {
				return
			}
			arrived = true
			run := func() bool {
				execution := new(Execution)
				execution.Init(c, id)
				defer execution.Close()
				execution.Dispatch(
					t.Context(),
					manifest.DrainNone,
					execution,
					func(execution *Execution, _ context.Context, obj *manifest.Kustomization, _ manifest.DrainLevel) error {
						rendered = "late consumer reconciled\n"
						_, _, next := execution.Reads.GetEmission(obj.Named())
						defer next.Finish()
						next.Complete = true
						next.Manifests = testutil.DocumentOccurrences([]map[string]any{{"value": rendered}})
						return execution.Emit(t.Context(), obj.Named(), &next, nil)
					},
				)
				return execution.Valid()
			}
			if !run() {
				assert.Equal(t, run(), true)
			}
		}, false)
		admitted, promoted := make(chan struct{}), make(chan struct{})
		tasks.Go(t.Context(), "admission", func(context.Context) {
			if *testCaseInput {
				<-promoted
			}
			c.KeepEmitted(
				t.Context(),
				parent.Named(),
				selection.PrepareRequest{Generation: []store.Child{{Obj: child}}, Reads: nil},
			)
			close(admitted)
			if !(*testCaseInput) {
				<-promoted
			}
			s.RecordEmitted(
				parent.Named(),
				captureEmission(
					s,
					parent.Named(),
					&store.Emission{Children: []store.Child{{Obj: child}}, Complete: true},
				),
				nil,
			)
		})
		tasks.Go(t.Context(), "promotion", func(context.Context) {
			if !(*testCaseInput) {
				<-admitted
			}
			assert.Equal(t, s.GetObject(child.Named()) == nil, true)
			(&Execution{Controller: c}).emit(
				t.Context(),
				primary.Named(),
				captureEmission(
					s,
					primary.Named(),
					&store.Emission{Children: []store.Child{{Obj: source}}, Complete: true},
				),
				nil,
			)
			close(promoted)
		})
		tasks.BlockTillDone()
		stop()
		assert.Equal(t, tasks.Failures(), 0)
		assert.Equal(t, arrived, true)
		assert.Equal(t, filter.Snapshot().Reconcile(child.Named()), true)
		assert.Equal(t, rendered, "late consumer reconciled\n")
		output, ok := s.GetArtifact(child.Named(), store.ArtifactContent).(*store.Emission)

		assert.FatalIf(t, !ok, "%v", "missing selected output")

		assert.Diff(
			t,
			testutil.DocumentMaps(output.Manifests),
			[]map[string]any{{"value": "late consumer reconciled\n"}},
		)
	}
}

func testFingerprintDedupIncomingSelectionEvidenceCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	s := store.New()
	c := New(s, nil)
	parent := &manifest.Kustomization{Name: "dependency", Namespace: "apps"}
	s.AddObject(parent)
	index := &manifest.DiscoveryIndex{}
	child := store.Child{
		Obj: &manifest.ConfigMap{
			Name:      "settings",
			Namespace: "apps",
			Data:      map[string]any{"VALUE": "incoming"},
		},
		Productions: []manifest.Production{
			{Owner: parent.Named(), Source: manifest.BootstrapSourceID, File: "incoming.yaml"},
		},
	}
	filterLoader, _ := admissiontest.New(
		t,
		admissiontest.Config{
			Changes:   detectChanges(t, []string{"incoming.yaml"}, []string{"incoming.yaml"}),
			Index:     index,
			Inventory: s,
			Root:      "/repo",
		},
	)
	admissiontest.Commit(t, filterLoader.Options.Session, nil)
	admissiontest.Require(t, s, filterLoader.Options.Session, []manifest.NamedResource{parent.Named()}, true)
	attempt := captureEmission(
		s,
		parent.Named(),
		&store.Emission{
			Fingerprint: manifest.Fingerprint("same"),
			Children:    []store.Child{child},
			Complete:    true,
		},
	)
	filter := filterLoader.Options.Session
	switch *testCaseInput {
	case "matching":
		s.AddObject(child.Obj)
		s.SetIncluded(child.Obj.Named(), false, 0)
	case "replacing":
		s.AddObject(
			&manifest.ConfigMap{Name: "settings", Namespace: "apps", Data: map[string]any{"VALUE": "provisional"}},
		)
		s.SetIncluded(child.Obj.Named(), false, 0)
	}
	if (*testCaseInput) == "cached" {
		s.RecordEmitted(parent.Named(), attempt, nil)
	}
	if (*testCaseInput) == "accepted" {
		s.RecordEmitted(parent.Named(), attempt, nil)
		replacement := parent.Clone()
		replacement.Path = "replacement"
		s.AddObject(replacement)
	}
	assert.Equal(t, filter.Snapshot().Reconcile(child.Obj.Named()), false)
	run := new(Execution)
	run.Init(c, parent.Named())
	defer run.Close()
	c.Configure(Options{Session: filter, Index: index, Loader: filterLoader})
	arrivals := 0
	stop := s.AddListener(store.EventObjectAdded, func(id manifest.NamedResource, payload any) {
		if id == child.Obj.Named() && payload != nil {
			arrivals++
			assert.Equal(t, payload, any(child.Obj))
			assert.Equal(t, s.GetObject(id), child.Obj)

			assert.ErrorIf(
				t,
				!filter.Snapshot().Reconcile(id),
				"%v",
				"incoming contribution was not selected before arrival",
			)
		}
	}, false)
	defer stop()
	emits := *testCaseInput == "emit" || *testCaseInput == "matching" || *testCaseInput == "replacing"
	if emits {
		assert.NoError(t, run.Emit(t.Context(), parent.Named(), attempt, nil))
	} else {
		fingerprintDedupResult, err := run.FingerprintDedup(t.Context(), parent.Named(), "same", &store.Emission{})
		handled := fingerprintDedupResult.Reused
		assert.NoError(t, err)
		assert.Equal(t, handled, true)
	}
	assert.Equal(t, filter.Snapshot().Reconcile(child.Obj.Named()), true)
	if emits {
		assert.Equal(t, arrivals, 1)
	}
	if (*testCaseInput) == "cached" {
		return
	}
	obj, ok := s.Get[*manifest.ConfigMap](child.Obj.Named())

	assert.FatalIf(t, !ok, "%v", "selected incoming output is missing")

	assert.Diff(t, obj.Data, map[string]any{"VALUE": "incoming"})
}
