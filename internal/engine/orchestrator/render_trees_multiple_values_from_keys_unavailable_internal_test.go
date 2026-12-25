package orchestrator

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_UnavailableValuesPairedSides(t *testing.T) {
	t.Parallel()
	for _, unavailable := range []string{"encrypted", "produced"} {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reverse=%t", unavailable, reverse), func(t *testing.T) {
				t.Parallel()
				testRenderTreesUnavailableValuesPairedSides(t, unavailable, reverse)
			})
		}
	}
}

func testRenderTreesUnavailableValuesPairedSides(t *testing.T, unavailable string, reverse bool) {
	t.Helper()
	trees := make([]Tree, 2)
	states := [2]string{"readable", "readable"}
	for side := range trees {
		if (side == 0) != reverse {
			states[side] = unavailable
		}
		trees[side] = writeUnavailableValuesTree(t, states[side], side)
	}
	consumer := testutil.HelmReleaseID("apps", "consumer")
	var expected [2][]byte
	for side, tree := range trees {
		runs, err := renderTreesForTest(
			t.Context(),
			t,
			[]Tree{tree},
			Config{CacheDir: t.TempDir(), Concurrency: 2, AllowMissingKinds: []string{manifest.KindSecret}},
		)
		assert.NoError(t, err)
		expected[side] = unavailableValuesBytes(t, runs[0], states[side])
		trees[side].ExternalChanges = detectChanges(t, []string{"app/input.yaml"}, []string{"app/input.yaml"})
	}
	for range 2 {
		runs, err := renderTreesForTest(
			t.Context(),
			t,
			trees,
			Config{CacheDir: t.TempDir(), Concurrency: 2, AllowMissingKinds: []string{manifest.KindSecret}},
		)
		assert.NoError(t, err)
		for side, run := range runs {
			assert.Equal(t, run.selection.Snapshot().Output(consumer), true)
			assert.Equal(t, run.selection.Snapshot().Changed(consumer), true)
			got := unavailableValuesBytes(t, run, states[side])
			assert.Equal(t, string(got), string(expected[side]))
		}
	}
}

func writeUnavailableValuesTree(t *testing.T, state string, side int) Tree {
	t.Helper()
	root := t.TempDir()

	app := manifesttest.KustomizationFrom(
		"flux-system",
		"app",
		"./app",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	app.Spec.Interval.Duration = time.Minute
	testutil.WriteManifests(t, root, "flux/app.yaml", app)
	testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("release.yaml", "input.yaml"))
	consumer := testutil.HelmRelease("consumer", "apps", "charts/demo", manifest.BootstrapSourceID)
	consumer.Spec.ValuesFrom = []helmv2.ValuesReference{
		{Kind: "Secret", Name: "input", ValuesKey: "value", TargetPath: "value"},
		{Kind: "Secret", Name: "input", ValuesKey: "value", TargetPath: "value"},
		{Kind: "Secret", Name: "input", ValuesKey: "keep", TargetPath: "keep"},
	}
	testutil.WriteManifests(t, root, "app/release.yaml", consumer)
	value := "readable"
	unknown := state != "readable"
	if unknown && state == "encrypted" {
		value = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	}
	input := manifesttest.YAML(
		&corev1.Secret{
			Name:       "input",
			Namespace:  "apps",
			StringData: map[string]string{"value": value, "keep": "retained"},
		},
	)
	if unknown && state == "produced" {
		input = manifesttest.YAML(manifesttest.ExternalSecret("apps", "cluster", "input"))
	}
	testutil.WriteFile(t, root, "app/input.yaml", input)
	testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("fixture", "1.0.0"))
	testutil.WriteFile(
		t,
		root,
		"charts/demo/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"output",
				map[string]string{
					"value": "{{ .Values.value | default \"fallback\" }}",
					"keep":  "{{ .Values.keep | default \"fallback\" }}",
				},
			),
		),
	)
	return Tree{
		RepoRoot: root,
		Path:     filepath.Join(root, "flux"),
		ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
	}
}

func unavailableValuesBytes(t *testing.T, run Rendered, state string) []byte {
	t.Helper()
	assert.NoError(t, run.Err)
	consumer := testutil.HelmReleaseID("apps", "consumer")
	docs := outputByParent(run.Result.Manifests)[consumer]
	assert.FatalIf(t, len(docs) != 1, "state=%s documents=%+v", state, docs)
	wantValue, wantKeep := "readable", "retained"
	if state != "readable" {
		wantValue = "fallback"
	}
	if state == "produced" {
		wantKeep = "fallback"
	}
	assert.Diff(t, docs[0]["data"], map[string]any{"value": wantValue, "keep": wantKeep})
	var omissions []string
	for i := range run.Result.Warnings {
		warning := &run.Result.Warnings[i]
		if warning.Resource == consumer && warning.Category == manifest.WarnOmittedValues {
			omissions = append(omissions, warning.Message)
			assert.Equal(t, warning.Count, 1)
		}
	}
	const prefix = "valuesFrom Secret/apps/input omitted from offline render: "
	var wantOmissions []string
	switch state {
	case "encrypted":
		wantOmissions = []string{prefix + `key "value" is SOPS-encrypted and unreadable; supply a readable document`}
	case "produced":
		const cause = " offline because the input is produced in the cluster with unknown data; supply a readable document"
		wantOmissions = []string{prefix + `cannot read key "keep"` + cause, prefix + `cannot read key "value"` + cause}
	}
	assert.Diff(t, omissions, wantOmissions)
	result, err := json.Marshal(docs)
	assert.NoError(t, err)
	return result
}
