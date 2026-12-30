package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_MultipleValuesFromKeys(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		keys    []string
		changed bool
	}{
		{"unchanged then changed", []string{"stable.yaml", "changed.yaml"}, true},
		{"changed then unchanged", []string{"changed.yaml", "stable.yaml"}, true},
		{"all unchanged", []string{"stable.yaml", "changed.yaml"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderTreesMultipleValuesFromKeysCase(t, &tc)
		},
		)
	}
}

func TestRenderTrees_ParentIntervalExternalChart(t *testing.T) {
	t.Parallel()
	roots := [2]string{t.TempDir(), t.TempDir()}
	trees := make([]Tree, 2)
	for side, root := range roots {
		owner := manifesttest.KustomizationFrom(
			"apps",
			"parent",
			"./apps/child",
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		owner.Spec.Interval.Duration = time.Duration(side+1) * time.Minute
		testutil.WriteManifests(t, root, "flux/parent.yaml", owner)
		testutil.WriteFile(t, root, "apps/child/kustomization.yaml", manifesttest.Resources("release.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/child/release.yaml",
			testutil.HelmRelease("child", "apps", "charts/demo", manifest.BootstrapSourceID),
		)
		testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
		testutil.WriteManifests(
			t,
			root,
			"charts/demo/templates/cm.yaml",
			manifesttest.ConfigMap("", "output", map[string]string{"value": "v" + strconv.Itoa(side+1)}),
		)
		trees[side] = Tree{
			RepoRoot: root,
			Path:     filepath.Join(root, "flux"),
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
		}
	}
	changes, err := change.Detect(
		t.Context(),
		testDirectoryInput(t, roots[0]),
		testDirectoryInput(t, roots[1]),
		change.DetectConfig{},
	)
	assert.NoError(t, err)
	assert.Diff(t, changes.Paths(), []string{"charts/demo/templates/cm.yaml", "flux/parent.yaml"})
	child := testutil.HelmReleaseID("apps", "child")
	parent := testutil.KustomizationID("apps", "parent")
	full := make([]Rendered, 2)
	for side, tree := range trees {
		runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{CacheDir: t.TempDir(), Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 1)
		full[side] = runs[0]
	}
	delta := func(runs []Rendered) []byte {
		t.Helper()
		for side, run := range runs {
			assert.NoError(t, run.Err)
			assert.Equal(t, len(run.Result.Warnings), 0)
			assert.Equal(t, len(run.Result.ClusterWarnings), 0)
			assert.Equal(t, len(run.Result.Blocked), 0)
			docs := outputByParent(run.Result.Manifests)[child]
			assert.Equal(t, len(docs), 1)
			if len(docs) == 1 {
				assert.Diff(t, docs[0]["data"], map[string]any{"value": fmt.Sprintf("v%d", side+1)})
			}
		}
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
	want := delta(full)
	var expected struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(want, &expected))
	assert.Equal(t, len(expected.Changes) > 0, true)
	assert.Equal(t, slices.ContainsFunc(expected.Changes, func(c diff.Change) bool {
		return c.Parent.NamedResource == child && c.Kind == "ConfigMap" && c.Name == "output" &&
			c.Status == diff.ChangeStatus("changed")
	}), true)
	t.Logf("independent full delta: %s", want)
	var first [2][]byte
	for run := range 2 {
		for side := range trees {
			trees[side].ExternalChanges = changes
		}
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{CacheDir: t.TempDir(), Concurrency: 2})
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 2)
		assert.Equal(t, string(delta(runs)), string(want))
		for side, rendered := range runs {
			membershipResult1 := rendered.selection.Snapshot()
			needed, selected, dirty := membershipResult1.Reconcile(
				parent,
			), membershipResult1.Output(
				parent,
			), membershipResult1.Changed(
				parent,
			)
			assert.Equal(t, needed, true)
			assert.Equal(t, selected, true)
			t.Logf(
				"run %d side %d parent membership: needed=%t selected=%t dirty=%t",
				run,
				side,
				needed,
				selected,
				dirty,
			)
			membershipResult2 := rendered.selection.Snapshot()
			selected, dirty = membershipResult2.Output(child), membershipResult2.Changed(child)
			assert.Equal(t, selected, true)
			assert.Equal(t, dirty, true)
			assert.Equal(t, rendered.store.GetObject(child) != nil, true)
			body, err := json.Marshal(rendered.Result.Manifests)
			assert.NoError(t, err)
			if run == 0 {
				first[side] = body
			} else {
				assert.Equal(t, string(body), string(first[side]))
			}
		}
	}
}

func TestRenderTrees_ResourceSetGeneratedData(t *testing.T) {
	t.Parallel()

	baseDir, headDir := t.TempDir(), t.TempDir()
	for i, dir := range []string{baseDir, headDir} {
		writeCluster(t, dir, "unused", "same")
		testutil.WriteManifests(
			t,
			dir,
			"apps/app-a/cm.yaml",
			&fluxopv1.ResourceSet{
				Name:      "z",
				Namespace: "flux-system",
				Spec: fluxopv1.ResourceSetSpec{
					Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("one")}},
					Resources: []*apix.JSON{
						manifesttest.JSON(
							manifesttest.ConfigMap(
								"flux-system",
								"cm-<< inputs.name >>",
								map[string]string{"key": "v" + strconv.Itoa(i+1)},
							),
						),
						manifesttest.JSON(
							&corev1.Secret{
								Name:       "secret-<< inputs.name >>",
								Namespace:  "default",
								StringData: map[string]string{"key": "same"},
							},
						),
					},
				},
			},
			&fluxopv1.ResourceSet{
				Name:      "a",
				Namespace: "flux-system",
				Spec: fluxopv1.ResourceSetSpec{
					Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("one")}},
					Resources: []*apix.JSON{
						manifesttest.JSON(
							manifesttest.ConfigMap(
								"flux-system",
								"cm-<< inputs.name >>",
								map[string]string{"key": "losing-explicit"},
							),
						),
						manifesttest.JSON(
							manifesttest.ConfigMap(
								"",
								"cm-<< inputs.name >>",
								map[string]string{"key": "losing-omitted"},
							),
						),
					},
				},
			},
		)
	}
	renderedTrees3, err := renderTreesForTest(t.Context(), t,
		[]Tree{
			{RepoRoot: baseDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}},
			{RepoRoot: headDir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
		},
		Config{Concurrency: 2, Network: new(source.Network)},
	)
	base, head := renderedTrees3[0], renderedTrees3[1]
	assert.NoError(t, err)
	parent := testutil.KustomizationID("flux-system", "app-a")
	for i, side := range []Rendered{base, head} {
		assert.FatalIf(
			t,
			side.Result == nil || side.Err != nil,
			"side %d incomplete: result=%v err=%v",
			i,
			side.Result,
			side.Err,
		)
		assert.FatalIf(
			t,
			len(outputByParent(side.Result.Manifests)[testutil.KustomizationID("flux-system", "app-b")]) != 0 ||
				configMapNames(side.Result)["cfg-b"],
			"side %d rendered unchanged app-b: %v",
			i,
			side.Result.Manifests,
		)

		id := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "cm-one"}
		cm, ok := side.store.Get[*manifest.ConfigMap](id)
		assert.FatalIf(t, !ok, "%v", "missing shared ConfigMap")
		assert.Diff(t, cm.Data, map[string]any{"key": fmt.Sprintf("v%d", i+1)})
		winner := manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Namespace: "flux-system",
			Name:      "z",
		}
		assert.Equal(t, side.store.EmissionOwner(id), winner)
		assert.Equal(t, len(side.Result.Warnings), 1)
		if len(side.Result.Warnings) == 1 {
			assert.Equal(t, side.Result.Warnings[0].Message, "conflicting producers; using "+winner.String())
		}
		identities := make([]string, 0, len(outputByParent(side.Result.Manifests)[parent]))
		for _, doc := range outputByParent(side.Result.Manifests)[parent] {
			metadata := manifest.DocMetadata(doc)
			name, namespace := metadata.Name, metadata.Namespace
			identities = append(identities, manifest.DocKind(doc)+"/"+namespace+"/"+name)
			switch manifest.DocKind(doc) {
			case manifest.KindConfigMap:
				assert.Diff(t, doc["data"], map[string]any{"key": fmt.Sprintf("v%d", i+1)})
			case manifest.KindSecret:
				assert.Diff(t, doc["stringData"], map[string]any{"key": "same"})
			}
		}
		slices.Sort(identities)
		assert.Diff(
			t,
			identities,
			[]string{
				"ConfigMap/flux-system/cm-one",
				"ResourceSet/flux-system/a",
				"ResourceSet/flux-system/z",
				"Secret/default/secret-one",
			},
		)
	}
	projectedResults1, projectionErrors1 := Select([]Rendered{base, head}, err,
		[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")}, nil)
	selected, selectedErr, _ := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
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
	body, _, _, err := comparisonOutput2.Bytes(), comparison2.Groups[0].Warnings, comparison2.Groups[0].Suppressed, errors.Join(
		preparationErr2,
		writeErr2,
	)
	assert.NoError(t, err)
	var output struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(body, &output))
	generatedChanges := 0
	for _, c := range output.Changes {
		assert.FatalIf(t, c.Name == "cfg-b" || c.Name == "secret-one", "unchanged document in diff: %+v", c)
		if c.Kind == manifest.KindConfigMap && c.Namespace == "flux-system" && c.Name == "cm-one" {
			generatedChanges++
			assert.Equal(t, c.Parent.Name, parent.Name)
			assert.Equal(t, c.Parent.Namespace, parent.Namespace)
			assert.Equal(t, c.Status, diff.ChangeStatus("changed"))
			var old, current map[string]any
			assert.NoError(t, json.Unmarshal(c.Old, &old))
			assert.NoError(t, json.Unmarshal(c.New, &current))
			assert.Diff(t, old["data"], map[string]any{"key": "v1"})
			assert.Diff(t, current["data"], map[string]any{"key": "v2"})
		}
	}
	assert.Equal(t, generatedChanges, 1)
}

// writeHomeOpsCluster lays out a cluster-template-style tree under dir
// with NO .git: the Flux entry point is kubernetes/flux/cluster/ks.yaml
// (cluster-apps → ./kubernetes/apps, repo-ROOT-relative), and the app's
// ConfigMap carries val. This is konflate's extracted-tree shape — the
// caller renders it via Tree{RepoRoot: dir, Path: dir/kubernetes/flux/cluster}.
func writeHomeOpsCluster(t *testing.T, dir, val string) {
	t.Helper()
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/flux/cluster/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"cluster-apps",
			"./kubernetes/apps",
			manifesttest.GitSource("flux-system", "flux-system"),
		),
	)
	testutil.WriteFile(t, dir, "kubernetes/apps/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/cm.yaml",
		manifesttest.ConfigMap("default", "demo", map[string]string{"k": val}),
	)
}

// TestRenderTrees_RepoRootRelativeNoGit is the konflate clusterPath
// regression at the SDK level: two extracted trees with NO .git, the Flux
// entry point a subdir (kubernetes/flux/cluster), and repo-root-relative
// spec.path (./kubernetes/apps). With per-side Tree{RepoRoot, Path} the
// change in kubernetes/apps/cm.yaml — outside the scanned entry-point dir —
// is detected and rendered, and diff.Changes reports exactly it. (Before
// the explicit-root model, the .git-less subdir collapsed the anchor and
// the change detection both failed: empty diff / "no changes detected".)
func TestRenderTrees_RepoRootRelativeNoGit(t *testing.T) {
	t.Parallel()

	baseDir := t.TempDir()
	headDir := t.TempDir()
	writeHomeOpsCluster(t, baseDir, "v1")
	writeHomeOpsCluster(t, headDir, "v2") // only the ConfigMap data differs

	entry := func(root string) string { return root + "/kubernetes/flux/cluster" }
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	renderedTrees4, err := renderTreesForTest(ctx, t,
		[]Tree{
			{RepoRoot: baseDir, Path: entry(baseDir), ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeBase}},
			{RepoRoot: headDir, Path: entry(headDir), ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
		},
		Config{Concurrency: 4},
	)
	base, head := renderedTrees4[0], renderedTrees4[1]
	assert.FatalIf(t, err != nil, "RenderTrees: %v", err)
	assert.FatalIf(
		t,
		base.Result == nil || head.Result == nil,
		"both sides must render: base=%v head=%v",
		base.Result,
		head.Result,
	)
	projectedResults2, projectionErrors2 := Select([]Rendered{base, head}, err,
		[]manifest.NamedResource{testutil.KustomizationID("", ""), testutil.HelmReleaseID("", "")}, nil)
	selected, selectedErr, _ := projectedResults2, projectionErrors2.Selected, projectionErrors2.Remaining
	comparison3, preparationErr3 := diff.Compare([]diff.Group{{Orig: diff.Snapshot{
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
	var comparisonOutput3 bytes.Buffer
	writeErr3 := comparison3.Write(&comparisonOutput3, nil)
	body, _, _, err := comparisonOutput3.Bytes(), comparison3.Groups[0].Warnings, comparison3.Groups[0].Suppressed, errors.Join(
		preparationErr3,
		writeErr3,
	)
	assert.FatalIf(t, err != nil, "%v", err)
	var output struct {
		Changes []diff.Change `json:"changes"`
	}
	{
		err := json.Unmarshal(body, &output)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	changes := output.Changes
	assert.FatalIf(
		t,
		len(changes) != 1,
		"want exactly 1 change (demo ConfigMap), got %d: %+v",
		len(changes),
		changes,
	)
	{
		c := changes[0]
		assert.ErrorIf(
			t,
			c.Name != "demo" || c.Kind != "ConfigMap" || c.Status != diff.ChangeStatus("changed"),
			"change = %+v; want ConfigMap demo changed",
			c,
		)
	}
}

func testRenderTreesMultipleValuesFromKeysCase(
	t *testing.T,
	testCaseInput *struct {
		name string

		keys    []string
		changed bool
	},
) {
	t.Helper()

	roots := [2]string{t.TempDir(), t.TempDir()}
	trees := make([]Tree, 2)
	for side, root := range roots {
		value := "old"
		if side == 1 && testCaseInput.changed {
			value = "new"
		}
		testutil.WriteManifests(
			t,
			root,
			"flux/values.yaml",
			manifesttest.ConfigMap(
				"apps",
				"values",
				map[string]string{
					"stable.yaml":  manifesttest.YAML(map[string]string{"stable": "same"}),
					"changed.yaml": manifesttest.YAML(map[string]string{"changed": value}),
					"unused":       strconv.Itoa(side),
				},
			),
		)
		release := &helmv2.HelmRelease{
			Name:      "app",
			Namespace: "apps",
			Spec: helmv2.HelmReleaseSpec{
				Interval: metav1.Duration{Duration: time.Minute},
				Chart: &helmv2.HelmChartTemplate{
					Spec: helmv2.HelmChartTemplateSpec{
						Chart: "charts/demo",
						SourceRef: &helmv2.CrossNamespaceObjectReference{
							Kind:      sourcev1.GitRepositoryKind,
							Name:      "flux-system",
							Namespace: "flux-system",
						},
					},
				},
			},
		}
		for _, key := range testCaseInput.keys {
			release.Spec.ValuesFrom = append(
				release.Spec.ValuesFrom,
				helmv2.ValuesReference{Kind: "ConfigMap", Name: "values", ValuesKey: key},
			)
		}
		testutil.WriteFile(t, root, "flux/release.yaml", manifesttest.YAML(release))
		testutil.WriteFile(t, root, "charts/demo/Chart.yaml", manifesttest.ChartMetadata("demo", "1.0.0"))
		testutil.WriteManifests(
			t,
			root,
			"charts/demo/templates/cm.yaml",
			manifesttest.ConfigMap(
				"",
				"output",
				map[string]string{"changed": "{{ .Values.changed }}", "stable": "{{ .Values.stable }}"},
			),
		)
		trees[side] = Tree{
			RepoRoot:        root,
			Path:            filepath.Join(root, "flux"),
			ID:              manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			ExternalChanges: detectChanges(t, []string{"flux/values.yaml"}, []string{"flux/values.yaml"}),
		}
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{CacheDir: t.TempDir(), Concurrency: 2})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), 2)
	app := testutil.HelmReleaseID("apps", "app")
	for side, run := range runs {
		assert.NoError(t, run.Err)
		assert.Equal(t, len(run.Result.Warnings), 0)
		assert.Equal(t, len(run.Result.ClusterWarnings), 0)
		assert.Equal(t, len(run.Result.Blocked), 0)
		membershipResult3 := run.selection.Snapshot()
		selected, dirty := membershipResult3.Output(app), membershipResult3.Changed(app)
		assert.Equal(t, selected, testCaseInput.changed)
		assert.Equal(t, dirty, testCaseInput.changed)
		docs := outputByParent(run.Result.Manifests)[app]
		if !testCaseInput.changed {
			assert.Equal(t, len(docs), 0)
			continue
		}
		assert.Equal(t, len(docs), 1)
		if len(docs) == 1 {
			value := "old"
			if side == 1 {
				value = "new"
			}
			assert.Diff(t, docs[0]["data"], map[string]any{"changed": value, "stable": "same"})
		}
	}
}
