package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	"sigs.k8s.io/kustomize/api/types"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // The stage witness replaces the process-wide logger.
func TestRenderTrees_StagePrecision(t *testing.T) {
	for _, field := range []string{"timeout", "interval", "wait", "prune", "path"} {
		t.Run(field, func(t *testing.T) {
			testRenderTreesStagePrecisionCase(t, &field)
		},
		)
	}
}

//nolint:paralleltest // The stage witness replaces the process-wide logger.
func TestRenderTrees_HelmStagePrecision(t *testing.T) {
	for _, shape := range []struct{ name, path string }{
		{"home-ops", "kubernetes/apps/actions-runner-controller"},
		{"Biohazard", "kube/clusters/biohazard/flux/apps"},
		{"angelnu", "clusters/angelnu/apps"},
	} {
		for _, field := range []string{"patch", "annotation", "interval"} {
			t.Run(shape.name+"/"+field, func(t *testing.T) {
				testRenderTreesHelmStagePrecisionCase(
					t,
					testRenderTreesHelmStagePrecisionCaseInputs{shape: &shape, field: &field},
				)
			},
			)
		}
	}
}

//nolint:paralleltest // The stage witness replaces the process-wide logger.
func TestRenderTrees_EffectiveGlobalVariable(t *testing.T) {
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		value := "old"
		if side == 1 {
			value = "new"
		}
		testutil.WriteManifests(
			t,
			root,
			"flux/vars.yaml",
			manifesttest.ConfigMap("apps", "global", map[string]string{"NFS_MUSIC": value, "OTHER": "same"}),
		)
		for _, reader := range []string{"music", "unrelated"} {
			testutil.WriteFile(
				t,
				root,
				"flux/"+
					reader+
					".yaml",
				manifesttest.YAML(substitutionReader(reader, reader, "ConfigMap", "global")),
			)
			testutil.WriteFile(t, root, reader+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			expression := "${OTHER}"
			if reader == "music" {
				expression = "${NFS_MUSIC}"
			}
			testutil.WriteManifests(
				t,
				root,
				reader+"/cm.yaml",
				manifesttest.ConfigMap("apps", reader, map[string]string{"value": expression}),
			)
		}
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	want := stagePrecisionFull(t, trees)
	cacheDir := t.TempDir()
	for run := range 2 {
		work := stagePrecisionRun(
			t,
			trees,
			stageRun{directory: cacheDir, number: run, persistent: persistent},
		)
		builds := work.builds
		t.Logf(
			"STAGE_COUNT shape=angelnu field=NFS_MUSIC run=%d effective=%d unrelated=%d",
			run,
			builds["./music"],
			builds["./unrelated"],
		)
		assert.Equal(t, builds["./unrelated"], 0)
		if run == 0 || !persistent {
			assert.Equal(t, builds["./music"], 2)
			assert.Diff(t, builds, map[string]int{"./music": 2})
		}
		assert.Diff(t, string(work.diff), string(want))
	}
}

type generatedVariableCase struct {
	name, expression, operand string
	packageBody               types.Kustomization
	fluxPatch                 []fluxpatch.Patch
}

func generatedVariableCases() []generatedVariableCase {
	return []generatedVariableCase{
		{
			name:       "JSON patch file",
			expression: "fixed",
			packageBody: types.Kustomization{
				Patches: []types.Patch{
					{Target: &types.Selector{Kind: "ConfigMap", Name: "payload"}, Path: "x.txt"},
				},
			},
			operand: manifesttest.YAML(
				[]fluxpatch.JSON6902{
					{Op: "replace", Path: "/metadata/annotations/value", Value: manifesttest.JSON("${CHANGED}")},
				},
			),
		},
		{
			name: "escaped Flux JSON patch", expression: "fixed",
			fluxPatch: []fluxpatch.Patch{
				{
					Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap, Name: "payload"},
					Patch: strings.ReplaceAll(
						string(
							manifesttest.JSON(
								[]fluxpatch.JSON6902{
									{
										Op:    "replace",
										Path:  "/metadata/annotations/value",
										Value: manifesttest.JSON("${CHANGED}"),
									},
								},
							).Raw,
						),
						"$",
						`\u0024`,
					),
				},
			},
		},
		{
			name:       "escaped inline JSON patch",
			expression: "fixed",
			packageBody: types.Kustomization{
				Patches: []types.Patch{
					{
						Target: &types.Selector{Kind: "ConfigMap", Name: "payload"},
						Patch:  manifesttest.JSONPatch("replace", "/metadata/annotations/value", "${CHANGED}"),
					},
				},
			},
		},
		{
			name:       "escaped JSON patch file",
			expression: "fixed",
			packageBody: types.Kustomization{
				Patches: []types.Patch{
					{Target: &types.Selector{Kind: "ConfigMap", Name: "payload"}, Path: "x.txt"},
				},
			},
			operand: `[{"op":"replace","path":"/metadata/annotations/value","value":"\u0024{CHANGED}"}]`,
		},
		{
			name:       "escaped inline strategic patch",
			expression: "fixed",
			packageBody: types.Kustomization{
				Patches: []types.Patch{
					{
						Patch: manifesttest.Manifests(
							&corev1.ConfigMap{
								Name:        "payload",
								Namespace:   "apps",
								Annotations: map[string]string{"value": "${CHANGED}"},
							},
						),
					},
				},
			},
		},
		{
			name:        "escaped strategic patch file",
			expression:  "fixed",
			packageBody: types.Kustomization{Patches: []types.Patch{{Path: "x.txt"}}},
			operand: manifesttest.YAML(
				&corev1.ConfigMap{
					Name:        "payload",
					Namespace:   "apps",
					Annotations: map[string]string{"value": "${CHANGED}"},
				},
			),
		},
		{
			name:       "ConfigMap files",
			expression: "fixed",
			packageBody: types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", FileSources: []string{"x.txt"}}},
			},
			operand: "${CHANGED}",
		},
		{
			name:       "ConfigMap envs",
			expression: "fixed",
			packageBody: types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "generated", EnvSources: []string{"x.txt"}}},
			},
			operand: "VALUE=${CHANGED}\n",
		},
		{
			name:       "replacements",
			expression: "prefix{CHANGED}",
			packageBody: types.Kustomization{Replacements: []types.ReplacementField{
				{
					Source: &types.SourceSelector{
						Kind:      manifest.KindConfigMap,
						Name:      "payload",
						FieldPath: "data.prefix",
					},
					Targets: []*types.TargetSelector{
						{
							Select:     &types.Selector{Kind: manifest.KindConfigMap, Name: "payload"},
							FieldPaths: []string{"metadata.annotations.value"},
							Options:    &types.FieldOptions{Delimiter: "{", Index: 0},
						},
					},
				},
			}},
		},
		{
			name:       "vars",
			expression: "$(DOLLAR){CHANGED}",
			packageBody: types.Kustomization{
				Vars: []types.Var{ //nolint:staticcheck // Variable expansion remains a supported Kustomize input.
					{
						Name: "DOLLAR",
						ObjRef: types.Target{
							APIVersion: corev1.SchemeGroupVersion.String(),
							Kind:       manifest.KindConfigMap,
							Name:       "payload",
						},
						FieldRef: types.FieldSelector{FieldPath: "data.prefix"},
					},
				},
			},
		},
	}
}

//nolint:paralleltest // The stage witness replaces the process-wide logger.
func TestRenderTrees_EffectiveGeneratedVariable(t *testing.T) {
	for _, tc := range generatedVariableCases() {
		t.Run(tc.name, func(t *testing.T) {
			persistent := sourcecache.RenderPersistenceDisabledReason() == ""
			trees := make([]Tree, 2)
			for side := range trees {
				root := t.TempDir()
				value := []string{"old", "new"}[side]
				testutil.WriteManifests(
					t,
					root,
					"flux/settings.yaml",
					manifesttest.ConfigMap("apps", "settings", map[string]string{"CHANGED": value, "OTHER": "same"}),
				)
				reader := substitutionReader("reader", "app", "ConfigMap", "settings")
				reader.Spec.Patches = tc.fluxPatch
				testutil.WriteFile(t, root, "flux/reader.yaml", manifesttest.YAML(reader))
				pkg := tc.packageBody
				pkg.Resources = []string{"payload.yaml"}
				testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.YAML(pkg))
				testutil.WriteManifests(
					t,
					root,
					"app/payload.yaml",
					&corev1.ConfigMap{
						Name:        "payload",
						Namespace:   "apps",
						Annotations: map[string]string{"value": tc.expression},
						Data:        map[string]string{"prefix": "$"},
					},
				)
				testutil.WriteFile(t, root, "app/x.txt", tc.operand)
				trees[side] = Tree{
					Path:     filepath.Join(root, "flux"),
					RepoRoot: root,
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
				}
			}
			want := stagePrecisionFull(t, trees)
			assert.Equal(t, strings.Contains(string(want), "old"), true)
			assert.Equal(t, strings.Contains(string(want), "new"), true)
			cacheDir := t.TempDir()
			for run := range 2 {
				work := stagePrecisionRun(
					t,
					trees,
					stageRun{directory: cacheDir, number: run, persistent: persistent},
				)
				builds := work.builds
				if run == 0 || !persistent {
					assert.Equal(t, builds["./app"], 2)
					assert.Diff(t, builds, map[string]int{"./app": 2})
				}
				assert.Diff(t, string(work.diff), string(want))
			}
		})
	}
}

//nolint:paralleltest // The stage witness replaces the process-wide logger.
func TestRenderTrees_ChangedDeclarationPreparation(t *testing.T) {
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		path := []string{"before", "after"}[side]
		testutil.WriteFile(t, root, "flux/parent.yaml", manifesttest.YAML(substitutionOwner("parent", path)))
		for _, directory := range []string{"before", "after"} {
			body := manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"child.yaml"},
					Patches: []types.Patch{
						{
							Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "child"},
							Patch:  manifesttest.JSONPatch("add", "/spec/nameSuffix", "-"+directory),
						},
					},
				},
			)
			testutil.WriteFile(t, root, directory+"/kustomization.yaml", body)
			testutil.WriteFile(t, root, directory+"/child.yaml", manifesttest.YAML(substitutionOwner("child", "child")))
		}
		testutil.WriteFile(t, root, "child/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"child/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "same"}),
		)
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	want := stagePrecisionFull(t, trees)
	cacheDir := t.TempDir()
	for run := range 2 {
		work := stagePrecisionRun(
			t,
			trees,
			stageRun{directory: cacheDir, number: run, persistent: persistent},
		)
		builds := work.builds
		if run == 0 || !persistent {
			assert.Equal(t, builds["./child"], 2)
			assert.Diff(t, builds, map[string]int{"./before": 1, "./after": 1, "./child": 2})
		}
		assert.Diff(t, string(work.diff), string(want))
	}
}

type stageWork struct {
	diff   []byte
	helm   int
	builds map[string]int
}

type stageRun struct {
	directory  string
	number     int
	persistent bool
}

func stagePrecisionRun(t *testing.T, trees []Tree, input stageRun) stageWork {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)
	invocation, err := RenderTrees(t.Context(), trees, Config{Concurrency: 2, CacheDir: input.directory})
	defer func() { assert.NoError(t, invocation.Close()) }()
	assert.NoError(t, err)
	runs := invocation.Results
	assert.Equal(t, len(runs), 2)
	for _, result := range runs {
		assert.NoError(t, result.Err)
		assert.Equal(t, len(result.Result.Failed), 0)
	}
	work := stageWork{diff: stagePrecisionDiff(t, runs), builds: map[string]int{}}
	for line := range bytes.Lines(logs.Bytes()) {
		var event struct {
			Msg  string `json:"msg"`
			Path string `json:"path"`
		}
		assert.NoError(t, json.Unmarshal(line, &event))
		switch event.Msg {
		case "kustomize: build":
			work.builds[event.Path]++
		case "helm: render":
			work.helm++
		}
	}
	if input.number == 1 && input.persistent {
		assert.Equal(t, len(work.builds), 0)
		assert.Equal(t, work.helm, 0)
	}
	return work
}

func stagePrecisionFull(t *testing.T, trees []Tree) []byte {
	t.Helper()
	full := make([]Rendered, len(trees))
	for side, tree := range trees {
		runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Concurrency: 2, CacheDir: t.TempDir()})
		assert.NoError(t, err)
		full[side] = runs[0]
	}
	return stagePrecisionDiff(t, full)
}

func stagePrecisionDiff(t *testing.T, runs []Rendered) []byte {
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

func testRenderTreesStagePrecisionCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""

	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		parent := substitutionOwner("parent", "parent")
		if side == 1 {
			switch *testCaseInput {
			case "timeout":
				parent.Spec.Timeout = &metav1.Duration{Duration: 2 * time.Minute}
			case "interval":
				parent.Spec.Interval.Duration = 2 * time.Minute
			case "wait":
				parent.Spec.Wait = true
			case "prune":
				parent.Spec.Prune = true
			case "path":
				parent.Spec.Path = "./moved"
			}
		}
		testutil.WriteFile(t, root, "flux/parent.yaml", manifesttest.YAML(parent))
		for _, directory := range []string{"parent", "moved"} {
			testutil.WriteFile(t, root, directory+"/kustomization.yaml", manifesttest.Resources("child.yaml"))
			testutil.WriteFile(t, root, directory+"/child.yaml", manifesttest.YAML(substitutionOwner("child", "child")))
		}
		testutil.WriteFile(t, root, "child/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"child/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "same"}),
		)
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	want := stagePrecisionFull(t, trees)
	cacheDir := t.TempDir()
	for run := range 2 {
		work := stagePrecisionRun(
			t,
			trees,
			stageRun{directory: cacheDir, number: run, persistent: persistent},
		)
		builds := work.builds
		assert.Equal(t, builds["./child"], 0)
		if run == 0 || !persistent {
			wantBuilds := map[string]int{"./parent": 2}
			if *testCaseInput == "path" {
				wantBuilds = map[string]int{"./parent": 1, "./moved": 1}
			}
			assert.Diff(t, builds, wantBuilds)
		}
		assert.Diff(t, string(work.diff), string(want))
	}
}

type testRenderTreesHelmStagePrecisionCaseInputs struct {
	shape *struct {
		name string

		path string
	}
	field *string
}

func testRenderTreesHelmStagePrecisionCase(t *testing.T, testCaseInput testRenderTreesHelmStagePrecisionCaseInputs) {
	t.Helper()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""

	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		parent := substitutionOwner("parent", testCaseInput.shape.path)
		app := types.Kustomization{Resources: []string{"release.yaml"}}
		if side == 1 {
			annotations := map[string]string{"precision": "changed"}
			switch *testCaseInput.field {
			case "patch":
				parent.Spec.Patches = []fluxpatch.Patch{
					{
						Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind, Name: "app"},
						Patch: manifesttest.YAML(
							[]fluxpatch.JSON6902{
								{Op: "add", Path: "/metadata/annotations", Value: manifesttest.JSON(annotations)},
							},
						),
					},
				}
			case "annotation":
				app.CommonAnnotations = annotations
			case "interval":
				parent.Spec.Interval.Duration = 2 * time.Minute
			}
		}
		testutil.WriteFile(t, root, "flux/parent.yaml", manifesttest.YAML(parent))
		testutil.WriteFile(t, root, testCaseInput.shape.path+"/kustomization.yaml", manifesttest.YAML(app))
		testutil.WriteManifests(
			t,
			root,
			testCaseInput.shape.path+"/release.yaml",
			&helmv2.HelmRelease{
				Name:      "app",
				Namespace: "apps",
				Spec: helmv2.HelmReleaseSpec{
					Interval: metav1.Duration{Duration: time.Minute},
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart: "./chart",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind:      sourcev1.GitRepositoryKind,
								Name:      "flux-system",
								Namespace: "flux-system",
							},
						},
					},
					Values: manifesttest.JSON(map[string]string{"value": "same"}),
				},
			},
		)
		testutil.WriteFile(t, root, "chart/Chart.yaml", manifesttest.ChartMetadata("demo", "0.1.0"))
		testutil.WriteManifests(
			t,
			root,
			"chart/templates/cm.yaml",
			manifesttest.ConfigMap("apps", "payload", map[string]string{"value": "{{ .Values.value }}"}),
		)
		trees[side] = Tree{
			Path:     filepath.Join(root, "flux"),
			RepoRoot: root,
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	want := stagePrecisionFull(t, trees)
	cacheDir := t.TempDir()
	for run := range 2 {
		work := stagePrecisionRun(
			t,
			trees,
			stageRun{directory: cacheDir, number: run, persistent: persistent},
		)
		helm, builds := work.helm, work.builds
		t.Logf(
			"STAGE_COUNT shape=%s field=%s run=%d parent=%d helm=%d",
			testCaseInput.shape.name,
			(*testCaseInput.field),
			run,
			builds["./"+testCaseInput.shape.path],
			helm,
		)
		assert.Equal(t, helm, 0)
		if run == 0 || !persistent {
			assert.Diff(t, builds, map[string]int{"./" + testCaseInput.shape.path: 2})
		}
		assert.Diff(t, string(work.diff), string(want))
	}
}
