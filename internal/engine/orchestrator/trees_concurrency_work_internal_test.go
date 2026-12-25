package orchestrator

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ConcurrencyWork(t *testing.T) {
	t.Parallel()
	root, _ := writeMemoryCluster(t, 16)
	want := map[manifest.NamedResource]uint64{}
	for i := 1; i < 16; i += 2 {
		name := fmt.Sprintf("producer-%04d", i)
		group := fmt.Sprintf("group-%d", i/4)
		file := "flux/" + name + ".yaml"
		body, err := os.ReadFile(filepath.Join(root, file))
		assert.NoError(t, err)
		testutil.WriteFile(t, root, file, strings.ReplaceAll(string(body), "charts/shared", "charts/"+group))
		testutil.WriteFile(
			t,
			root,
			"charts/"+group+"/Chart.yaml",
			manifesttest.ChartMetadata(group, "1.0.0"),
		)
		testutil.WriteManifests(
			t,
			root,
			"charts/"+group+"/templates/cm.yaml",
			manifesttest.ConfigMap("", "{{ .Release.Name }}", nil),
		)
		want[testutil.HelmReleaseID("flux-system", name)] = 1
	}
	var output [2][]byte
	var logical [2]map[manifest.WorkPhase]map[manifest.NamedResource]uint64
	var preparation [2]map[manifest.WorkKey]manifest.WorkCounts
	t.Cleanup(func() {
		assert.Diff(t, output[1], output[0])
		assert.Diff(t, logical[1], logical[0])
		assert.Diff(t, preparation[1], preparation[0])
	})
	for index, workers := range []int{1, 8} {
		t.Run(
			fmt.Sprintf("concurrency_%d", workers),
			func(t *testing.T) {
				t.Parallel()
				runs, err := renderTreesForTest(t.Context(), t,
					[]Tree{
						{
							ID: manifest.TreeID{
								Cluster: ".",
								Side:    manifest.TreeHead,
							},
							RepoRoot: root,
							Path: filepath.Join(
								root,
								"flux",
							),
						},
					},
					Config{
						RecordWork:  true,
						Concurrency: workers,
					},
				)
				assert.NoError(t, err)
				result := runs[0].Result
				assert.Diff(t, witnessWork(result.Work, manifest.WorkHelm), want)
				preparation[index] = map[manifest.WorkKey]manifest.WorkCounts{}
				for recordIndex := range result.Work {
					record := result.Work[recordIndex]
					if record.Key.Phase == manifest.WorkPreparation {
						preparation[index][record.Key] = record.Counts
					}
				}
				assertChartDecodes(t, result, workers)
				data, err := json.Marshal(result.Manifests)
				assert.NoError(t, err)
				output[index] = data
				logical[index] = make(map[manifest.WorkPhase]map[manifest.NamedResource]uint64)
				for _, phase := range []manifest.WorkPhase{
					manifest.WorkAdmission,
					manifest.WorkKustomize,
					manifest.WorkHelm,
					manifest.WorkSubstitution,
					manifest.WorkPostRender,
				} {
					logical[index][phase] = witnessWork(result.Work, phase)
				}
			},
		)
	}
}

func assertChartDecodes(t *testing.T, result *Result, workers int) {
	t.Helper()
	var decodes uint64
	var peak uint64
	for recordIndex := range result.Work {
		record := result.Work[recordIndex]
		if record.Key.Phase == manifest.WorkChartDecode {
			assert.Equal(t, record.Counts.Attempts, uint64(1))
			assert.Equal(t, record.Counts.Completed, uint64(1))
			decodes += record.Counts.Attempts
			peak = max(peak, record.Counts.PeakConcurrent)
		}
	}
	assert.Equal(t, decodes, uint64(4))
	if peak == 0 || peak > uint64(workers) {
		t.Fatalf("actual chart decoder high-water=%d exceeds concurrency=%d", peak, workers)
	}
	t.Logf("chart keys=%d decodes=%d high-water=%d", 4, decodes, peak)
}

func TestRenderTrees_ThreeClusterSharedInput(t *testing.T) {
	t.Parallel()
	app := testutil.KustomizationID("apps", "app")
	trees := sharedClusterTrees(t)
	full := make(map[manifest.TreeID]*Result)
	for _, tree := range trees {
		isolated, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(isolated), 1)
		full[tree.ID] = isolated[0].Result
	}
	var first []byte
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 6)
		raw := map[string]manifest.WorkCounts{}
		outputs := make([]map[string][]map[string]any, 0, len(runs))
		for _, run := range runs {
			assert.Equal(t, run.cfg.missing == runs[0].cfg.missing, true)
			assert.Equal(t, run.loader.Options.Missing == run.cfg.missing, true)
			owners := []manifest.NamedResource{app}
			if run.ID.Cluster == "third" {
				owners = nil
			}
			got := visibleWitnessOutput(run.Result)
			assert.Diff(t, got, witnessOutput(full[run.ID], owners))
			assertSharedClusterWork(t, run, raw)
			encoded := make(map[string][]map[string]any, len(got))
			for id, documents := range got {
				encoded[id.String()] = documents
			}
			outputs = append(outputs, encoded)
		}
		assert.Equal(t, len(raw), 2)
		for _, counts := range raw {
			assert.Equal(t, counts, manifest.WorkCounts{Attempts: 1, Completed: 1})
		}
		body, err := json.Marshal(outputs)
		assert.NoError(t, err)
		if repeat == 0 {
			first = body
		} else {
			assert.Equal(t, string(body), string(first))
		}
	}
}
