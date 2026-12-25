package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"helm.sh/helm/v4/pkg/chart/common"
	helmregistry "helm.sh/helm/v4/pkg/registry"

	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The test replaces the process-wide logger.
func TestRenderTrees_UnchangedDeclarationMove(t *testing.T) {
	registryConfig := filepath.Join(t.TempDir(), "config.json")
	registry := testutil.NewChartRegistry(t, []map[string]string{inlineChartFiles(t)}, false)
	host := strings.TrimSuffix(strings.TrimPrefix(registry.URL, "oci://"), "/demo")
	testutil.WriteFileAt(t, registryConfig, fmt.Sprintf(`{"auths":{%q:{"auth":"Zml4dHVyZTpwYXNzd29yZA=="}}}`, host))
	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		testutil.WriteManifests(
			t,
			root,
			"flux/owners.yaml",
			substitutionOwner("old-owner", "old"),
			substitutionOwner("new-owner", "new"),
			substitutionOwner("reader", "reader"),
		)
		for i, owner := range []string{"old", "new"} {
			resources := manifesttest.Resources()
			if i == side {
				resources = manifesttest.Resources("source.yaml")
				testutil.WriteManifests(
					t,
					root,
					owner+"/source.yaml",
					&sourcev1.OCIRepository{
						Name:      "chart",
						Namespace: "apps",
						Spec: sourcev1.OCIRepositorySpec{
							Interval:  &metav1.Duration{Duration: time.Hour},
							URL:       registry.URL,
							Insecure:  true,
							Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
							LayerSelector: &sourcev1.OCILayerSelector{
								MediaType: helmregistry.ChartLayerMediaType,
								Operation: "copy",
							},
						},
					},
				)
			}
			testutil.WriteFile(t, root, owner+"/kustomization.yaml", resources)
		}
		testutil.WriteFile(t, root, "reader/kustomization.yaml", manifesttest.Resources("release.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"reader/release.yaml",
			&helmv2.HelmRelease{
				Name:      "demo",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Hour},
					ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
				},
			},
		)
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	delta := func(runs []Rendered) []byte {
		t.Helper()
		projectedResults0, projectionErrors0 := Select(
			runs,
			nil,
			[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")},
			nil,
		)
		selected, selectedErr, err := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
		assert.NoError(t, err)

		comparison1, preparationErr1 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
			Subjects:    selected[0].Subjects,
			Manifests:   selected[0].Manifests,
			Bindings:    selected[0].Bindings,
			Unavailable: selected[0].Unavailable,
		}, Current: diff.Snapshot{
			Subjects:    selected[1].Subjects,
			Manifests:   selected[1].Manifests,
			Bindings:    selected[1].Bindings,
			Unavailable: selected[1].Unavailable,
		}, SelectedErr: selectedErr}}, diff.Options{Format: diff.FormatJSON})

		var comparisonOutput1 bytes.Buffer

		writeErr1 := comparison1.Write(&comparisonOutput1, nil)

		body, warnings, suppressed, err := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
			preparationErr1,
			writeErr1,
		)
		assert.NoError(t, err)
		assert.Equal(t, len(warnings), 0)
		assert.Equal(t, len(suppressed), 0)
		return body
	}
	full := make([]Rendered, 2)
	for side, tree := range trees {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{tree},
			Config{Concurrency: 2, CacheDir: t.TempDir(), RegistryConfig: registryConfig},
		)
		assert.NoError(t, err)
		full[side] = runs[0]
	}
	want := delta(full)
	for run := range 2 {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		runs, err := renderTreesForTest(t.Context(), t,
			trees,
			Config{Concurrency: 2, CacheDir: t.TempDir(), RegistryConfig: registryConfig},
		)
		slog.SetDefault(previous)
		assert.NoError(t, err)
		builds := map[string]int{}
		renders := 0
		for line := range bytes.Lines(logs.Bytes()) {
			var event struct {
				Msg  string `json:"Msg"`
				Path string `json:"Path"`
			}
			assert.NoError(t, json.Unmarshal(line, &event))
			if event.Msg == "kustomize: build" {
				builds[event.Path]++
			}
			if event.Msg == "helm: render" {
				renders++
			}
		}
		t.Logf("run=%d builds=%v Helm renders=%d", run, builds, renders)
		assert.Equal(t, fmt.Sprint(builds), "map[./new:2 ./old:2]")
		assert.Equal(t, renders, 0)
		assert.Diff(t, string(delta(runs)), string(want))
	}
}

func TestRenderTrees_DeclarationMoveChanges(t *testing.T) {
	t.Parallel()

	for _, scenario := range []string{"changed", "added", "removed", "build_input"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRenderTreesDeclarationMoveChangesCase(
				t,
				&scenario,
			)
		},
		)
	}
}

func testRenderTreesDeclarationMoveChangesCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	files := inlineChartFiles(t)
	files["demo/templates/configmap.yaml"] = manifesttest.YAML(
		manifesttest.ConfigMap(
			"",
			"chart-output",
			map[string]string{"payload": "{{ .Values.payload | default \"default\" }}"},
		),
	)
	registry := testutil.NewChartRegistry(t, []map[string]string{files}, false)
	host := strings.TrimSuffix(strings.TrimPrefix(registry.URL, "oci://"), "/demo")
	registryConfig := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(
		t,
		registryConfig,
		fmt.Sprintf(`{"auths":{%q:{"auth":"Zml4dHVyZTpwYXNzd29yZA=="}}}`, host),
	)
	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		testutil.WriteManifests(
			t,
			root,
			"flux/owners.yaml",
			substitutionOwner("old-owner", "old"),
			substitutionOwner("new-owner", "new"),
			substitutionOwner("reader", "reader"),
		)
		testutil.WriteManifests(
			t,
			root,
			"flux/source.yaml",
			&sourcev1.OCIRepository{
				Name:      "chart",
				Namespace: "apps",
				Spec: sourcev1.OCIRepositorySpec{
					Interval:  &metav1.Duration{Duration: time.Hour},
					URL:       registry.URL,
					Insecure:  true,
					Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
					LayerSelector: &sourcev1.OCILayerSelector{
						MediaType: helmregistry.ChartLayerMediaType,
						Operation: "copy",
					},
				},
			},
		)
		for i, owner := range []string{"old", "new"} {
			resources := manifesttest.Resources()
			if i == side && ((*testCaseInput) != "added" || side != 0) &&
				((*testCaseInput) != "removed" || side != 1) {
				directive := types.Kustomization{Resources: []string{"values.yaml"}}
				changed := fmt.Sprintf("side-%d", side)
				payload := "same"
				if (*testCaseInput) == "changed" {
					payload = changed
				}
				values := manifesttest.YAML(common.Values{"payload": payload})
				testutil.WriteManifests(
					t,
					root,
					owner+"/values.yaml",
					manifesttest.ConfigMap("apps", "values", map[string]string{"values.yaml": values}),
				)
				if (*testCaseInput) == "build_input" {
					directive.Patches = []types.Patch{{
						Target: &types.Selector{Kind: manifest.KindConfigMap, Name: "values"},
						Patch: manifesttest.JSONPatch(
							"replace", "/data/values.yaml", manifesttest.YAML(common.Values{"payload": changed}),
						),
					}}
				}
				resources = manifesttest.YAML(directive)
			}
			testutil.WriteFile(t, root, owner+"/kustomization.yaml", resources)
		}
		testutil.WriteFile(t, root, "reader/kustomization.yaml", manifesttest.Resources("release.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"reader/release.yaml",
			&helmv2.HelmRelease{
				Name:      "demo",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval:   metav1.Duration{Duration: time.Hour},
					ChartRef:   &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "chart"},
					ValuesFrom: []helmv2.ValuesReference{{Kind: "ConfigMap", Name: "values", Optional: true}},
				},
			},
		)
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	delta := func(runs []Rendered) []byte {
		t.Helper()
		projectedResults1, projectionErrors1 := Select(
			runs,
			nil,
			[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")},
			nil,
		)
		selected, selectedErr, err := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
		assert.NoError(t, err)
		comparison2, preparationErr2 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
			Subjects:    selected[0].Subjects,
			Manifests:   selected[0].Manifests,
			Bindings:    selected[0].Bindings,
			Unavailable: selected[0].Unavailable,
		}, Current: diff.Snapshot{
			Subjects:    selected[1].Subjects,
			Manifests:   selected[1].Manifests,
			Bindings:    selected[1].Bindings,
			Unavailable: selected[1].Unavailable,
		}, SelectedErr: selectedErr}}, diff.Options{Format: diff.FormatJSON})
		var comparisonOutput2 bytes.Buffer
		writeErr2 := comparison2.Write(&comparisonOutput2, nil)
		body, warnings, suppressed, err := comparisonOutput2.Bytes(), comparison2.Groups[0].Warnings, comparison2.Groups[0].Suppressed, errors.Join(
			preparationErr2,
			writeErr2,
		)
		assert.NoError(t, err)
		assert.Equal(t, len(warnings), 0)
		assert.Equal(t, len(suppressed), 0)
		return body
	}
	full := make([]Rendered, 2)
	for side, tree := range trees {
		runs, err := renderTreesForTest(t.Context(), t,
			[]Tree{tree},
			Config{Concurrency: 2, CacheDir: t.TempDir(), RegistryConfig: registryConfig},
		)
		assert.NoError(t, err)
		full[side] = runs[0]
	}
	want := delta(full)
	for range 2 {
		runs, err := renderTreesForTest(t.Context(), t,
			trees,
			Config{Concurrency: 2, CacheDir: t.TempDir(), RegistryConfig: registryConfig},
		)
		assert.NoError(t, err)
		assert.Diff(t, string(delta(runs)), string(want))
	}
}
