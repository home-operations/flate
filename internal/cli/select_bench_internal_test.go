package cli

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/cli/testrunner"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func completedScopeFixture(tb testing.TB, count int, failures, cycle bool) orchestrator.Rendered {
	tb.Helper()
	o, err := completedOrchestrator(tb)
	if err != nil {
		tb.Fatal(err)
	}
	ids := make([]manifest.NamedResource, count-1)
	for i := range ids {
		ids[i] = testutil.KustomizationID(fmt.Sprintf("ns-%d", i%8), fmt.Sprintf("item-%05d", i))
		o.Store().AddObject(&manifest.Kustomization{Name: ids[i].Name, Namespace: ids[i].Namespace})
	}
	res := &orchestrator.Result{
		Manifests: make([]manifest.DocumentBatch, 0, count),
		Blocked:   make(map[manifest.NamedResource][]manifest.NamedResource),
	}
	completedScopeFixtureLoop(struct {
		ids   *[]manifest.NamedResource
		o     **orchestrator.Orchestrator
		cycle *bool
		res   **orchestrator.Result
	}{ids: &ids, o: &o, cycle: &cycle, res: &res})
	for i, id := range ids {
		o.Store().UpdateStatus(id, store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
		if failures && i%4 == 0 {
			o.Store().UpdateFailure(id, errors.New("render failed"))
		}
		if failures && i%4 == 1 {
			blockers := []manifest.NamedResource{ids[i-1]}
			o.Store().UpdateFailure(id, &manifest.DependencyFailedError{Parent: id, Failed: blockers})
			res.Blocked[id] = blockers
		}
	}
	res.Failed = o.Store().FailedResources()
	var runErr error
	if len(res.Failed) != 0 {
		runErr = &selection.FailuresError{Message: "raw resource failures"}
	}
	run := orchestrator.Rendered{Orchestrator: o, Result: res, Err: runErr}
	roots := []manifest.NamedResource{{Group: kustomizev1.GroupVersion.Group, Kind: kustomizev1.KustomizationKind}}
	projectedResults0, projectionErrors0 := orchestrator.Select([]orchestrator.Rendered{run}, runErr, roots, nil)
	selected, _, _ := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
	documents := 0
	for _, batch := range selected[0].Manifests {
		documents += len(batch.Documents)
	}
	wantFailures := 0
	if failures {
		wantFailures = (count+2)/4 + (count+1)/4
	}
	if len(selected[0].Objects) != count-1 || documents != 3*(count-1) || len(selected[0].Failed) != wantFailures {
		tb.Fatalf(
			"selection workload: objects=%d documents=%d failures=%d; want %d/%d/%d",
			len(selected[0].Objects),
			documents,
			len(selected[0].Failed),
			count-1,
			3*(count-1),
			wantFailures,
		)
	}
	return run
}

func TestCompletedScopeFixture_SelectionCounts(t *testing.T) {
	t.Parallel()
	for _, count := range []int{100, 5000} {
		for _, failures := range []bool{false, true} {
			for _, cycle := range []bool{false, true} {
				t.Run(fmt.Sprintf("keep_%d/failures_%t/cycle_%t", count, failures, cycle), func(t *testing.T) {
					t.Parallel()
					completedScopeFixture(t, count, failures, cycle)
				})
			}
		}
	}
}

func keepSetFixture(tb testing.TB, count, sides int) []orchestrator.Rendered {
	tb.Helper()
	runs := make([]orchestrator.Rendered, sides)
	want := make([][]manifest.NamedResource, sides)
	for i := range runs {
		root := tb.TempDir()
		paths := make([]string, count)
		want[i] = make([]manifest.NamedResource, count)
		for j := range paths {
			id := testutil.KustomizationID(fmt.Sprintf("side-%d-ns-%d", i, j%8), fmt.Sprintf("item-%05d", j))
			want[i][j] = id
			paths[j] = id.Name + ".yaml"
			owner := manifesttest.Kustomization(id.Namespace, id.Name, "")
			owner.Spec.Suspend = true
			body, err := yaml.JSONToYAML([]byte(manifesttest.MergePatch(owner)))
			assert.NoError(tb, err)
			testutil.WriteFile(tb, root, paths[j], string(body))
		}
		side := manifest.TreeHead
		if sides == 2 && i == 0 {
			side = manifest.TreeBase
		}
		id := manifest.TreeID{Cluster: ".", Side: side}
		rendered, err := renderTreesForTest(tb.Context(), tb, []orchestrator.Tree{{
			ID: id, RepoRoot: root, Path: root, ExternalChanges: detectChanges(tb, paths, paths),
		}}, orchestrator.Config{Concurrency: 2})
		assert.NoError(tb, err)
		if len(rendered) != 1 || rendered[0].Absent || rendered[0].Orchestrator == nil || rendered[0].Result == nil {
			tb.Fatal("missing completed keep-set run")
		}
		runs[i] = rendered[0]
		assert.Equal(tb, runs[i].ID, id)
		assert.NoError(tb, runs[i].Err)
		sentinel := testutil.KustomizationID(fmt.Sprintf("side-%d-ns-0", 1-i), "off-scope")
		runs[i].Store().AddObject(&manifest.Kustomization{Name: sentinel.Name, Namespace: sentinel.Namespace})
		if runs[i].Store().GetObject(sentinel) == nil {
			tb.Fatal("missing local off-scope sentinel")
		}
		projectedResults1, projectionErrors1 := orchestrator.Select([]orchestrator.Rendered{runs[i]}, nil,
			[]manifest.NamedResource{testutil.KustomizationID(sentinel.Namespace, "")}, nil)
		explicit, err, remainder := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
		assert.NoError(tb, err)
		assert.NoError(tb, remainder)
		if len(explicit[0].Objects) != 1 {
			tb.Fatalf("explicit namespace selected %d objects; want sentinel only", len(explicit[0].Objects))
		}
		assert.Equal(tb, explicit[0].Objects[0].Named(), sentinel)
		assert.Equal(tb, explicit[0].Counts[manifest.KindKustomization], 1)
	}
	if sides == 2 && runs[0].Store() == runs[1].Store() {
		tb.Fatal("comparison sides share a store")
	}
	projectedResults2, projectionErrors2 := orchestrator.Select(
		runs,
		nil,
		[]manifest.NamedResource{testutil.KustomizationID("", "")},
		nil,
	)
	selected, err, remainder := projectedResults2, projectionErrors2.Selected, projectionErrors2.Remaining
	assert.NoError(tb, err)
	assert.NoError(tb, remainder)
	assert.Equal(tb, len(selected), sides)
	for i, side := range selected {
		got := make([]manifest.NamedResource, len(side.Objects))
		for j, obj := range side.Objects {
			got[j] = obj.Named()
		}
		slices.SortFunc(got, manifest.NamedResource.Compare)
		slices.SortFunc(want[i], manifest.NamedResource.Compare)
		assert.Diff(tb, got, want[i])
		assert.Equal(tb, side.Counts[manifest.KindKustomization], count)
	}
	return runs
}

func TestKeepSetFixture_InferredScope(t *testing.T) {
	t.Parallel()
	for _, sides := range []int{1, 2} {
		t.Run(fmt.Sprintf("sides_%d", sides), func(t *testing.T) {
			t.Parallel()
			keepSetFixture(t, 16, sides)
		})
	}
}

func BenchmarkIncludeNamespace_KeepSet(b *testing.B) {
	for _, count := range []int{100, 5000} {
		for _, sides := range []int{1, 2} {
			b.Run(fmt.Sprintf("keep_%d/sides_%d", count, sides), func(b *testing.B) {
				runs := keepSetFixture(b, count, sides)
				roots := []manifest.NamedResource{testutil.KustomizationID("", "")}
				b.ReportAllocs()
				for b.Loop() {
					projectedResults3, projectionErrors3 := orchestrator.Select(runs, nil, roots, nil)
					_, _, _ = projectedResults3, projectionErrors3.Selected, projectionErrors3.Remaining
				}
			})
		}
	}
}

func BenchmarkSelect_Narrow(b *testing.B) {
	runs := []orchestrator.Rendered{completedScopeFixture(b, 5000, false, false)}
	for _, tc := range []struct {
		scope, namespace, name string
		want                   int
	}{
		{"name", "", "item-00000", 1},
		{"missing", "", "missing", 0},
		{"namespace", "ns-0", "", 625},
		{"both", "ns-0", "item-00000", 1},
	} {
		b.Run(tc.scope, func(b *testing.B) {
			roots := []manifest.NamedResource{testutil.KustomizationID(tc.namespace, tc.name)}
			b.ReportAllocs()
			for b.Loop() {
				selected, errs := orchestrator.Select(runs, nil, roots, nil)
				if errs.Selected != nil {
					b.Fatal(errs.Selected)
				}
				objects, batches := len(selected[0].Objects), len(selected[0].Manifests)
				if objects != tc.want || batches != tc.want {
					b.Fatalf("got %d objects and %d batches, want %d of each", objects, batches, tc.want)
				}
			}
		})
	}
}

func BenchmarkSelect_CompletedScope(b *testing.B) {
	for _, count := range []int{100, 5000} {
		for _, failures := range []bool{false, true} {
			for _, cycle := range []bool{false, true} {
				for _, command := range []string{"test", "documents", "images"} {
					b.Run(
						fmt.Sprintf("keep_%d/failures_%t/cycle_%t/%s", count, failures, cycle, command),
						func(b *testing.B) {
							benchmarkSelectCompletedScopeCase(b, &count, &failures, struct {
								cycle   *bool
								command *string
							}{cycle: &cycle, command: &command})
						},
					)
				}
			}
		}
	}
}

func benchmarkSelectCompletedScopeCase(b *testing.B, count *int, failures *bool, capturedInputs struct {
	cycle   *bool
	command *string
},
) {
	b.Helper()

	current := completedScopeFixture(b, (*count), (*failures), (*capturedInputs.cycle))
	runs := []orchestrator.Rendered{current}
	if (*capturedInputs.command) != "test" {
		orig := completedScopeFixture(b, (*count), false, (*capturedInputs.cycle))
		runs = []orchestrator.Rendered{orig, current}
		for _, docs := range current.Result.Manifests {
			spec := docs.Documents[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			spec["containers"].([]any)[0].(map[string]any)["image"] = "example.test/app:v2"
		}
	}
	roots := []manifest.NamedResource{testutil.KustomizationID("", "")}
	opts := diff.Options{Format: diff.FormatJSON}
	b.ReportAllocs()
	for b.Loop() {
		projectedResults4, projectionErrors4 := orchestrator.Select(runs, current.Err, roots, nil)
		selected, selectedErr, _ := projectedResults4, projectionErrors4.Selected, projectionErrors4.Remaining
		switch *capturedInputs.command {
		case "test":
			_ = failureModel(selected[0])
			_ = testrunner.Run(selected[0])
		case "documents", "images":
			orig := diff.Snapshot{
				Manifests:   selected[0].Manifests,
				Unavailable: selected[0].Unavailable,
				Bindings:    selected[0].Bindings,
			}
			current := diff.Snapshot{
				Manifests:   selected[1].Manifests,
				Unavailable: selected[1].Unavailable,
				Bindings:    selected[1].Bindings,
			}
			if (*capturedInputs.command) == "documents" {
				comparison1, preparationErr1 := diff.Compare(
					[]diff.Group{{Orig: orig, Current: current, SelectedErr: selectedErr}},
					opts,
				)
				var comparisonOutput1 bytes.Buffer
				writeErr1 := comparison1.Write(&comparisonOutput1, nil)
				_, _, _, _ = comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
					preparationErr1,
					writeErr1,
				)
			} else {
				_, _, _ = diff.CompareImages(orig, current, selectedErr, false)
			}
		}
	}
}

func completedScopeFixtureLoop(loopInputs struct {
	ids   *[]manifest.NamedResource
	o     **orchestrator.Orchestrator
	cycle *bool
	res   **orchestrator.Result
},
) {
	app := &appsv1.Deployment{}
	app.Spec.Template.Spec.Containers = []corev1.Container{{Name: "app", Image: "example.test/app:v1"}}
	service := &corev1.Service{}
	service.Spec.Ports = []corev1.ServicePort{{Port: 80}}
	deployment, exposure := manifesttest.Document(app), manifesttest.Document(service)
	// Keep the measured documents sparse even when the API emits defaults.
	delete(deployment, "status")
	delete(exposure, "status")
	spec := deployment["spec"].(map[string]any)
	delete(spec, "strategy")
	delete(spec, "selector")
	template := spec["template"].(map[string]any)
	delete(template, "metadata")
	pod := template["spec"].(map[string]any)
	delete(pod["containers"].([]any)[0].(map[string]any), "resources")
	ports := exposure["spec"].(map[string]any)["ports"].([]any)
	delete(ports[0].(map[string]any), "targetPort")
	config := manifesttest.ConfigMap("", "", map[string]string{"mode": "fixture"})
	templates := [...]unstructured.Unstructured{
		{Object: deployment}, {Object: exposure}, {Object: manifesttest.Document(config)},
	}
	for i, id := range *loopInputs.ids {
		if i%64 != 0 {
			_, _, next := (*loopInputs.o).Store().GetEmission((*loopInputs.ids)[i-1])
			next.Children, next.Complete = []store.Child{{Obj: (*loopInputs.o).Store().GetObject(id)}}, true
			(*loopInputs.o).Store().RecordEmitted((*loopInputs.ids)[i-1], &next, nil)
			next.Finish()
		}
		if (*loopInputs.cycle) && (i%64 == 63 || i == len((*loopInputs.ids))-1) {
			_, _, next := (*loopInputs.o).Store().GetEmission(id)
			next.Children, next.Complete = []store.Child{
				{Obj: (*loopInputs.o).Store().GetObject((*loopInputs.ids)[i-i%64])},
			}, true
			(*loopInputs.o).Store().RecordEmitted(id, &next, nil)
			// A closed ownership cycle needs independent file-indexed support.
			(*loopInputs.o).Store().AddObject(next.Children[0].Obj)
			next.Finish()
		}

		// The upstream converter sizes each map for the full API struct. DeepCopy retains only populated fields.
		docs := make([]map[string]any, len(templates))
		for j := range templates {
			object := templates[j].DeepCopy()
			object.SetName(id.Name)
			object.SetNamespace(id.Namespace)
			docs[j] = object.Object
		}
		(*loopInputs.res).Manifests = append(
			(*loopInputs.res).Manifests,
			testutil.DocumentBatch((*loopInputs.o).Store().GetObject(id), docs),
		)
	}
}
