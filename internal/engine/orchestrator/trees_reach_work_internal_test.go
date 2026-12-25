package orchestrator

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_ColdReleaseReach(t *testing.T) {
	t.Parallel()
	owner := testutil.KustomizationID("apps", "owner")
	release := testutil.HelmReleaseID("apps", "release")
	files := map[string]string{
		"flux/kustomization.yaml": manifesttest.Resources("owner.yaml", "unrelated.yaml"),

		"flux/owner.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom("apps", "owner", "./apps/owner", manifesttest.GitSource("", "cluster")),
		),

		"flux/unrelated.yaml": manifesttest.YAML(
			manifesttest.KustomizationFrom(
				"apps",
				"unrelated",
				"./apps/unrelated",
				manifesttest.GitSource("", "cluster"),
			),
		),

		"apps/owner/kustomization.yaml": manifesttest.Resources("release.yaml"),

		"apps/owner/release.yaml": workWitnessFiles()["flux/release.yaml"],

		"apps/unrelated/kustomization.yaml": manifesttest.Resources("cm.yaml"),

		"apps/unrelated/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("apps", "unrelated", nil)),

		"charts/demo/Chart.yaml": workWitnessFiles()["charts/demo/Chart.yaml"],

		"charts/demo/templates/cm.yaml": workWitnessFiles()["charts/demo/templates/cm.yaml"],
	}
	before := testutil.WriteTree(t, files)
	edited := maps.Clone(files)
	edited["apps/owner/release.yaml"] = strings.Replace(
		edited["apps/owner/release.yaml"],
		"value: old",
		"value: new",
		1,
	)
	after := testutil.WriteTree(t, edited)
	roots := []string{before, after}
	var scoped [2]*Result
	for side, root := range roots {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{
				witnessTree(
					root,
					manifest.TreeSide(
						side,
					),
				),
			},
			Config{
				RecordWork:  true,
				Concurrency: 2,
				Selection: selection.Request{
					Roots: []manifest.NamedResource{
						release,
					},
				},
			},
		)
		assert.NoError(t, err)
		scoped[side] = runs[0].Result
		assert.Diff(t, witnessWork(scoped[side].Work, manifest.WorkHelm), map[manifest.NamedResource]uint64{release: 1})
		assert.Diff(
			t,
			witnessWork(scoped[side].Work, manifest.WorkKustomize),
			map[manifest.NamedResource]uint64{owner: 1},
		)
	}
	var first []byte
	for repeat := range 2 {
		trees := []Tree{witnessTree(before, manifest.TreeBase), witnessTree(after, manifest.TreeHead)}
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		var decoded uint64
		for side, run := range runs {
			assert.Diff(
				t,
				witnessWork(run.Result.Work, manifest.WorkAdmission),
				witnessWork(scoped[side].Work, manifest.WorkAdmission),
			)
			assert.Diff(
				t,
				witnessWork(run.Result.Work, manifest.WorkKustomize),
				map[manifest.NamedResource]uint64{owner: 1},
			)
			assert.Diff(
				t,
				witnessWork(run.Result.Work, manifest.WorkHelm),
				map[manifest.NamedResource]uint64{release: 1},
			)
			assert.Diff(t, visibleWitnessOutput(run.Result), visibleWitnessOutput(scoped[side]))
			decoded += workCounts(run.Result.Work, manifest.NamedResource{}, manifest.WorkChartDecode).Attempts
			for recordIndex := range run.Result.Work {
				record := run.Result.Work[recordIndex]
				assert.Equal(t, record.Counts.RemoteTransfers, uint64(0))
			}
		}
		assert.Equal(t, decoded, uint64(1))
		output := make([]map[string]any, 0, len(runs))
		for side, run := range runs {
			output = append(
				output,
				map[string]any{"side": side, "documents": outputByParent(run.Result.Manifests)[release]},
			)
		}
		encoded, err := json.Marshal(output)
		assert.NoError(t, err)
		if repeat == 0 {
			first = encoded
		} else {
			assert.Equal(t, string(encoded), string(first))
		}
	}
}
