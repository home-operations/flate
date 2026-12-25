package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type r4Fixture struct {
	o                        *Orchestrator
	reader, supplier, target manifest.NamedResource
}

func (f *r4Fixture) rendered() bool {
	output, _ := f.o.store.GetArtifact(f.reader, store.ArtifactContent).(*store.Emission)
	return output != nil && output.Complete
}

func newR4Fixture(t *testing.T, readerKind, result string, required bool) r4Fixture {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(t, root, "empty/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "supplier/kustomization.yaml", manifesttest.Resources("input.yaml"))
	data := map[string]string{"GREETING": "exact"}
	if readerKind == manifest.KindHelmRelease {
		data = map[string]string{"values.yaml": manifesttest.YAML(map[string]string{"greeting": "exact"})}
	}
	testutil.WriteManifests(t, root, "supplier/input.yaml", manifesttest.ConfigMap("flux-system", "input", data))
	if result == "empty" {
		testutil.WriteFile(t, root, "supplier/kustomization.yaml", manifesttest.Resources())
	}
	if result == "failed" {
		testutil.WriteFile(t, root, "supplier/kustomization.yaml", manifesttest.Resources("missing.yaml"))
	}
	testutil.WriteFile(t, root, "reader/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"reader/output.yaml",
		manifesttest.ConfigMap("flux-system", "output", map[string]string{"greeting": "${GREETING:=fallback}"}),
	)
	testutil.WriteFile(t, root, "chart/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
	testutil.WriteFile(
		t,
		root,
		"chart/templates/output.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"flux-system",
				"output",
				map[string]string{"greeting": "{{ .Values.greeting | default \"fallback\" }}"},
			),
		),
	)
	o, err := newTestOrchestrator(t, Tree{Path: root, RepoRoot: root}, Config{CacheDir: t.TempDir(), Concurrency: 2})
	assert.NoError(t, err)
	t.Cleanup(func() { o.stop() })
	location, err := gitrepo.Locate(t.Context(), root, "")
	assert.NoError(t, err)
	inputDirectory, err := gittree.OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	input := inputDirectory.Artifact()
	assert.NoError(t, inputDirectory.Close())
	o.store.SetArtifact(manifest.BootstrapSourceID, input)
	o.src.Fetchers[manifest.KindGitRepository] = emptySourceFetcher{}
	o.store.AddObject(
		&manifest.GitRepository{Name: manifest.BootstrapSourceID.Name, Namespace: manifest.BootstrapSourceID.Namespace},
	)
	o.store.UpdateStatus(
		manifest.BootstrapSourceID,
		store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""},
	)
	supplier := &manifest.Kustomization{Name: "supplier", Namespace: "flux-system", Path: "supplier"}
	target := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "input"}
	var reader manifest.BaseManifest
	if readerKind == manifest.KindKustomization {
		ks := &manifest.Kustomization{
			Name:      "reader",
			Namespace: "flux-system",
			Path:      "reader",
			PostBuild: &kustomizev1.PostBuild{
				SubstituteStrategy: kustomizev1.SubstituteStrategyAlways,
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: target.Kind, Name: target.Name, Optional: true},
				},
			},
		}
		if required {
			ks.PostBuild.SubstituteFrom = append(
				ks.PostBuild.SubstituteFrom,
				kustomizev1.SubstituteReference{Kind: target.Kind, Name: "cluster-vars"},
			)
		}
		reader = ks
	} else {
		hr := &manifest.HelmRelease{
			Name:      "reader",
			Namespace: "flux-system",
			Chart: manifest.HelmChart{
				Name: "chart",
				Source: manifest.NamedResource{
					Group:     manifest.SourceDomain,
					Kind:      manifest.KindGitRepository,
					Namespace: manifest.BootstrapSourceID.Namespace,
					Name:      manifest.BootstrapSourceID.Name,
				},
			},
			HelmReleaseSpec: helmv2.HelmReleaseSpec{
				Chart: &helmv2.HelmChartTemplate{
					Spec: helmv2.HelmChartTemplateSpec{
						Chart:   "chart",
						Version: "",
						SourceRef: &helmv2.CrossNamespaceObjectReference{
							Kind:       manifest.KindGitRepository,
							Name:       manifest.BootstrapSourceID.Name,
							Namespace:  manifest.BootstrapSourceID.Namespace,
							APIVersion: manifest.SourceDomain + "/v1",
						},
					},
				},
				ValuesFrom: []manifest.ValuesReference{{Kind: target.Kind, Name: target.Name, Optional: true}},
			},
		}
		if required {
			hr.ValuesFrom = append(hr.ValuesFrom, manifest.ValuesReference{Kind: target.Kind, Name: "cluster-vars"})
		}
		reader = hr
	}
	o.index = &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		target: {Productions: []manifest.Production{{Owner: supplier.Named()}}},
		{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "output"}: {
			Productions: []manifest.Production{{Owner: reader.Named()}},
		},
		{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "second"}: {
			Productions: []manifest.Production{{Owner: testutil.KustomizationID("flux-system", "extra")}},
		},
	}}
	o.store.AddObject(supplier)
	o.store.AddObject(reader)
	o.loader.Index = o.index
	o.store.UpdateStatus(supplier.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: "retained"})
	return r4Fixture{o: o, reader: reader.Named(), supplier: supplier.Named(), target: target}
}

type r4Tasks struct {
	tasks *task.Service
	after func(string)
}

func (r r4Tasks) Go(ctx context.Context, name string, fn func(context.Context)) {
	r.tasks.Go(ctx, name, func(ctx context.Context) {
		fn(ctx)
		if r.after != nil {
			r.after(name)
		}
	})
}

func (r r4Tasks) BlockTillDone() { r.tasks.BlockTillDone() }

func TestResolve_OptionalRunningReady(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			testR4Running(t, kind, "data", false)
		})
	}
}

func TestResolve_OptionalExhaustedSuccessor(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		for _, result := range []string{"failed", "empty", "before/failed", "before/empty"} {
			for _, required := range []bool{false, true} {
				t.Run(
					fmt.Sprintf("%s/%s/required=%t", kind, result, required),
					func(t *testing.T) {
						t.Parallel()
						testR4Running(t, kind, result, required)
					},
				)
			}
		}
	}
}

func testR4Running(t *testing.T, kind, result string, required bool) {
	t.Helper()
	result, before := strings.CutPrefix(result, "before/")
	f := newR4Fixture(t, kind, result, required)
	f.o.configureControllers()
	started, release, supplierDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	parked := make(chan struct{}, 1)
	var readerDispatches, publications atomic.Int64
	var first sync.Once
	d := fixtureDispatcher{
		store: f.o.store,
		dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, _ schedule.Result) schedule.Result {
			if id == f.supplier {
				close(started)
				f.waitForRelease(before, release)
			}
			if id == f.reader {
				readerDispatches.Add(1)
				f.o.tasks.YieldSlot(func() {
					waitForR4Supplier(before, supplierDone, started)
				})
			}
			assessment := (dagDispatcher{f.o}).Dispatch(ctx, id, level, schedule.Result{})
			if id == f.reader && !before {
				first.Do(func() {
					assert.ErrorIf(
						t,
						assessment.Assessment.Outcome() != schedule.Blocked || f.rendered(),
						"%v",
						"running Ready supplier admitted frozen absence",
					)
					parked <- struct{}{}
				})
			}
			return assessment
		},
	}
	unsubArtifact := f.o.store.AddListener(store.EventArtifactUpdated, func(id manifest.NamedResource, value any) {
		output, _ := value.(*store.Emission)
		if id == f.reader && output != nil && output.Complete {
			publications.Add(1)
		}
	}, false)
	defer unsubArtifact()
	tasks := r4Tasks{tasks: f.o.tasks, after: func(name string) {
		if name == "schedule/"+f.supplier.String() {
			close(supplierDone)
		}
	}}
	sched := schedule.New(tasks, d)
	unsub := f.o.watchDAG(sched)
	defer unsub()
	sched.Seed([]schedule.NodeID{f.reader, f.supplier})
	done := make(chan error, 1)
	go func() { done <- sched.Run(t.Context()) }()
	if !before {
		awaitR4Parking(t, parked, done)
		assert.ErrorIf(t, f.rendered(), "%v", "reader published before supplier settled")
		close(release)
	}
	assert.NoError(t, <-done)
	f.assertOutcome(t, required, result)
	assert.FatalIf(t, readerDispatches.Load() > 4 || publications.Load() > 2,
		"unbounded replay: dispatches=%d publications=%d", readerDispatches.Load(), publications.Load())

	f.assertWarnings(t)
	assert.Equal(t, f.o.tasks.Failures(), int64(0))
}

func TestResolve_OptionalBindingArrival(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newR4Fixture(t, kind, "data", false)
			f.o.configureControllers()
			var sched *schedule.Scheduler
			var admitted atomic.Bool
			d := fixtureDispatcher{
				store: f.o.store,
				dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, _ schedule.Result) schedule.Result {
					result := (dagDispatcher{f.o}).Dispatch(ctx, id, level, schedule.Result{})
					if id == f.reader && admitted.CompareAndSwap(false, true) {
						assert.ErrorIf(
							t,
							result.Assessment.Outcome() != schedule.Blocked,
							"%v",
							"unadmitted supplier did not retain a wait",
						)
						sched.OnArrival(f.supplier, true)
					}
					return result
				},
			}
			sched = schedule.New(f.o.tasks, d)
			unsub := f.o.watchDAG(sched)
			defer unsub()
			sched.Seed([]schedule.NodeID{f.reader})
			assert.NoError(t, sched.Run(t.Context()))
			output, _ := f.o.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: f.reader.Namespace, Name: "output"},
			)
			assert.FatalIf(t, output == nil || output.Data["greeting"] != "exact", "arrival output=%+v", output)
		})
	}
}

func TestResolve_OptionalSuccessorBeforePark(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newR4Fixture(t, kind, "data", false)
			f.o.configureControllers()
			release, supplied := make(chan struct{}), make(chan struct{})
			var first sync.Once
			d := fixtureDispatcher{
				store: f.o.store,
				dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, _ schedule.Result) schedule.Result {
					if id == f.supplier {
						f.o.tasks.YieldSlot(func() { <-release })
					}
					result := (dagDispatcher{f.o}).Dispatch(ctx, id, level, schedule.Result{})
					if id == f.reader {
						first.Do(func() {
							assert.ErrorIf(
								t,
								result.Assessment.Outcome() != schedule.Blocked,
								"%v",
								"missing supplier did not park",
							)
							close(release)
							f.o.tasks.YieldSlot(func() { <-supplied })
							assert.ErrorIf(
								t,
								result.Assessment.Valid(),
								"%v",
								"publication before park retained stale absence",
							)
						})
					}
					return result
				},
			}
			tasks := r4Tasks{tasks: f.o.tasks, after: func(name string) {
				if name == "schedule/"+f.supplier.String() {
					close(supplied)
				}
			}}
			sched := schedule.New(tasks, d)
			unsub := f.o.watchDAG(sched)
			defer unsub()
			sched.Seed([]schedule.NodeID{f.reader, f.supplier})
			assert.NoError(t, sched.Run(t.Context()))
			output, _ := f.o.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: f.reader.Namespace, Name: "output"},
			)
			assert.FatalIf(
				t,
				output == nil || output.Data["greeting"] != "exact",
				"pre-registration arrival=%+v",
				output,
			)
		})
	}
}

func TestResolve_OptionalBindingSetChange(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newR4Fixture(t, kind, "data", false)
			f.o.configureControllers()
			var changed atomic.Bool
			d := fixtureDispatcher{
				store: f.o.store,
				dispatch: func(ctx context.Context, id schedule.NodeID, level manifest.DrainLevel, _ schedule.Result) schedule.Result {
					result := (dagDispatcher{f.o}).Dispatch(ctx, id, level, schedule.Result{})
					if id == f.reader && changed.CompareAndSwap(false, true) {
						switch reader := f.o.store.GetObject(id).(type) {
						case *manifest.Kustomization:
							fresh := reader.Clone()
							fresh.PostBuild.SubstituteFrom = append(
								fresh.PostBuild.SubstituteFrom,
								kustomizev1.SubstituteReference{
									Kind:     manifest.KindConfigMap,
									Name:     "second",
									Optional: true,
								},
							)
							f.o.store.AddObject(fresh)
						case *manifest.HelmRelease:
							fresh := reader.Clone()
							fresh.ValuesFrom = append(
								fresh.ValuesFrom,
								manifest.ValuesReference{Kind: manifest.KindConfigMap, Name: "second", Optional: true},
							)
							f.o.store.AddObject(fresh)
						}
						assert.ErrorIf(
							t,
							result.Assessment.Valid(),
							"%v",
							"changed reference set reused assessment",
						)
						f.o.store.AddObject(
							&manifest.Kustomization{Name: "extra", Namespace: f.reader.Namespace, Path: "empty"},
						)
					}
					return result
				},
			}
			sched := schedule.New(f.o.tasks, d)
			unsub := f.o.watchDAG(sched)
			defer unsub()
			sched.Seed([]schedule.NodeID{f.reader, f.supplier})
			assert.NoError(t, sched.Run(t.Context()))
			output, _ := f.o.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: f.reader.Namespace, Name: "output"},
			)
			assert.FatalIf(
				t,
				output == nil || output.Data["greeting"] != "exact",
				"reference-set output=%+v",
				output,
			)
		})
	}
}

func TestResolve_OptionalForceCut(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f := newR4Fixture(t, kind, "data", false)
			supplier, _ := f.o.store.Get[*manifest.Kustomization](f.supplier)
			supplier = supplier.Clone()
			supplier.PostBuild = &kustomizev1.PostBuild{
				SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: "output", Optional: true},
				},
			}
			f.o.store.AddObject(supplier)
			f.o.configureControllers()
			sched := schedule.New(f.o.tasks, dagDispatcher{f.o})
			unsub := f.o.watchDAG(sched)
			defer unsub()
			sched.Seed([]schedule.NodeID{f.reader, f.supplier})
			assert.NoError(t, sched.Run(t.Context()))
			for _, id := range []manifest.NamedResource{f.reader, f.supplier} {
				info, _ := f.o.store.GetStatus(id)
				assert.Equal(t, info.Status, store.StatusReady)
			}
			output, _ := f.o.store.Get[*manifest.ConfigMap](
				manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: f.reader.Namespace, Name: "output"},
			)
			assert.FatalIf(t, output == nil || output.Data["greeting"] != "exact", "cycle output=%+v", output)
		})
	}
}

func TestResolve_OptionalDeterminism(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindKustomization, manifest.KindHelmRelease} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var previous []byte
			var warnings []manifest.Warning
			for run := range 2 {
				f := newR4Fixture(t, kind, "empty", false)
				f.o.configureControllers()
				sched := schedule.New(f.o.tasks, dagDispatcher{f.o})
				unsub := f.o.watchDAG(sched)
				sched.Seed([]schedule.NodeID{f.reader, f.supplier})
				assert.NoError(t, sched.Run(t.Context()))
				unsub()
				art, ok := f.o.store.GetArtifact(f.reader, store.ArtifactContent).(*store.Emission)
				assert.FatalIf(t, !ok, "%v", "reader did not complete")
				output, err := json.Marshal(art.Manifests)
				assert.NoError(t, err)
				currentWarnings := f.o.store.Warnings()
				if run == 1 {
					assert.Diff(t, output, previous)
					assert.Diff(t, currentWarnings, warnings)
				}
				previous, warnings = output, currentWarnings
			}
		})
	}
}

func TestResolve_ResourceSetInput(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/changed=%t", kind, changed), func(t *testing.T) {
				t.Parallel()
				testResolveResourceSetInputCase(
					t,
					testResolveResourceSetInputCaseInputs{kind: &kind, changed: &changed},
				)
			},
			)
		}
	}
}

type testResolveResourceSetInputCaseInputs struct {
	kind    *string
	changed *bool
}

func testResolveResourceSetInputCase(t *testing.T, testCaseInput testResolveResourceSetInputCaseInputs) {
	t.Helper()

	root := t.TempDir()
	owner := manifesttest.KustomizationFrom(
		"apps",
		"reader",
		"./reader",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: *testCaseInput.kind, Name: "input", Optional: true}},
	}
	testutil.WriteManifests(t, root, "reader.yaml", owner)
	testutil.WriteFile(t, root, "reader/kustomization.yaml", manifesttest.Resources("output.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"reader/output.yaml",
		manifesttest.ConfigMap("apps", "output", map[string]string{"greeting": "${GREETING:=fallback}"}),
	)
	settings := manifesttest.ConfigMap("", "input", map[string]string{"GREETING": "exact"})
	input := manifesttest.JSON(settings)
	if *testCaseInput.kind == manifest.KindSecret {
		input = manifesttest.JSON(&corev1.Secret{Name: settings.Name, StringData: settings.Data})
	}
	testutil.WriteManifests(
		t,
		root,
		"supplier.yaml",
		&fluxopv1.ResourceSet{
			Name:      "supplier",
			Namespace: "apps",
			Spec:      fluxopv1.ResourceSetSpec{Resources: []*apix.JSON{input}},
		},
	)
	var previous map[manifest.NamedResource][]map[string]any
	closeAssessments := make([]func(), 0, 2)
	defer func() {
		for _, closeAssessment := range slices.Backward(closeAssessments) {
			closeAssessment()
		}
	}()
	for range 2 {
		cfg := treeConfig{CacheDir: t.TempDir(), Concurrency: 2, Path: root, RepoRoot: root}
		if *testCaseInput.changed {
			cfg.ExternalChanges = detectChanges(t, []string{"reader/output.yaml"}, []string{"reader/output.yaml"})
		}
		o, err := newTestOrchestrator(t, cfg.Tree, cfg.Config)
		assert.NoError(t, err)
		t.Cleanup(func() { o.stop() })
		reader := testutil.KustomizationID("apps", "reader")
		supplier := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "apps",
			Name:      "supplier",
		}
		target := manifest.NamedResource{Kind: (*testCaseInput.kind), Namespace: "apps", Name: "input"}
		for _, file := range []string{"reader.yaml", "supplier.yaml"} {
			var docs []map[string]any
			body, readErr := os.ReadFile(filepath.Join(root, file))
			assert.NoError(t, readErr)
			docs, err = testutil.DecodeDocs(strings.NewReader(string(body)))
			assert.NoError(t, err)
			parsed, parseErr := manifest.ParseDoc(docs[0], manifest.ParseDocOptions{})
			obj := parsed.Object
			assert.NoError(t, parseErr)
			o.store.AddObject(obj)
		}
		o.index = &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
			target: {
				Productions: []manifest.Production{{Owner: supplier, Source: manifest.BootstrapSourceID}},
			},
			reader: {File: "reader.yaml", Refs: []manifest.NamedResource{target}},
		}, Claims: map[string][]manifest.NamedResource{"reader/": {reader}}}
		o.store.SetDiscoveryIndex(o.index)
		o.loader, o.selection = admissiontest.New(
			t,
			admissiontest.Config{
				Changes:   cfg.ExternalChanges,
				Index:     o.index,
				Inventory: o.store,
				Root:      "",
			},
		)
		admissiontest.Commit(t, o.selection, nil)

		location, locateErr := gitrepo.Locate(t.Context(), root, "")
		assert.NoError(t, locateErr)
		inputDirectory2, admitErr := gittree.OpenDirectory(t.Context(), location)
		assert.NoError(t, admitErr)
		input := inputDirectory2.Artifact()
		assert.NoError(t, inputDirectory2.Close())
		o.store.SetArtifact(manifest.BootstrapSourceID, input)
		o.src.Fetchers[manifest.KindGitRepository] = emptySourceFetcher{}
		o.store.AddObject(
			&manifest.GitRepository{
				Name:      manifest.BootstrapSourceID.Name,
				Namespace: manifest.BootstrapSourceID.Namespace,
			},
		)
		o.store.UpdateStatus(
			manifest.BootstrapSourceID,
			store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""},
		)
		facts := o.store.ReferenceFacts(target, o.index, manifest.NamedResource{})

		assert.FatalIf(t, !slices.ContainsFunc(
			facts.Productions,
			func(p manifest.Production) bool { return p.Owner == supplier },
		) ||
			!o.selection.Snapshot().Reconcile(supplier), "ResourceSet supplier unreachable: %+v", facts)

		o.configureControllers()
		d := dagDispatcher{o}
		assessment := d.Dispatch(t.Context(), reader, manifest.DrainNone, schedule.Result{}).Assessment
		closeAssessments = append(closeAssessments, assessment.Close)
		assert.FatalIf(
			t,
			assessment.Outcome() != schedule.Blocked,
			"%v",
			"reader did not wait for ResourceSet",
		)
		sched := schedule.New(d, d)
		unsubscribe := o.watchDAG(sched)
		seeds, err := o.seedNodes()
		assert.NoError(t, err)
		sched.Seed(seeds)
		assert.NoError(t, sched.Run(t.Context()))
		unsubscribe()
		output, _ := o.store.Get[*manifest.ConfigMap](
			manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "output"},
		)
		assert.FatalIf(t, output == nil || output.Data["greeting"] != "exact" ||
			o.store.EmissionOwner(target) != supplier, "ResourceSet input not consumed: %+v", output)
		result := outputByParent(o.collectManifests())
		if previous != nil {
			assert.Diff(t, result, previous)
		}
		previous = result
	}
}

func (f *r4Fixture) waitForRelease(before bool, release <-chan struct{}) {
	if !before {
		f.o.tasks.YieldSlot(func() { <-release })
	}
}

func waitForR4Supplier(before bool, supplierDone, started <-chan struct{}) {
	if before {
		<-supplierDone
	} else {
		<-started
	}
}

func awaitR4Parking(t *testing.T, parked <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-parked:
	case err := <-done:
		t.Fatalf("scheduler ended while supplier was running: %v", err)
	}
}

func (f *r4Fixture) assertOutcome(t *testing.T, required bool, result string) {
	t.Helper()
	info, _ := f.o.store.GetStatus(f.reader)
	if required {
		missing := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "cluster-vars"}
		assert.Equal(t, info.Status, store.StatusFailed)
		assert.Equal(
			t,
			info.Message,
			"dependencies failed: ConfigMap/flux-system/cluster-vars: not found; supply a readable document",
		)
		assert.Diff(t, info.BlockedBy(), []manifest.NamedResource{missing})
	} else {
		assert.Equal(t, info.Status, store.StatusReady)
		output, _ := f.o.store.Get[*manifest.ConfigMap](
			manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: f.reader.Namespace, Name: "output"},
		)
		want := "fallback"
		if result == "data" {
			want = "exact"
		}
		assert.FatalIf(t, output == nil || output.Data["greeting"] != want, "output=%+v want=%s", output, want)
	}
}

func (f *r4Fixture) assertWarnings(t *testing.T) {
	t.Helper()
	{
		wValues := f.o.store.Warnings()
		for wIndex := range wValues {
			w := wValues[wIndex]

			assert.ErrorIf(t, w.Resource == f.reader &&
				slices.Contains(
					[]string{manifest.WarnOmittedValues, manifest.WarnUnresolvedSubstitution},
					w.Category,
				), "optional warning=%+v", w)
		}
	}
}
