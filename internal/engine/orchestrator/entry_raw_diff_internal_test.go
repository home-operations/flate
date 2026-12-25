package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	corev1 "k8s.io/api/core/v1"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_RawEntryDescendantDiff(t *testing.T) {
	t.Parallel()
	const url = "https://example.test/raw-entry"
	roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
	for side, root := range roots {
		testutil.WriteFile(t, root, "entry/config/kustomization.yaml", manifesttest.Resources("cluster.yaml"))
		cluster := manifesttest.Kustomization("apps", "cluster", "./entry")
		cluster.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "vars")
		testutil.WriteFile(
			t,
			root,
			"entry/config/cluster.yaml",
			manifesttest.Manifests(
				&sourcev1.GitRepository{
					Name:      "self",
					Namespace: "apps",
					Spec: sourcev1.GitRepositorySpec{
						URL:    "https://example.test/raw-entry",
						Ignore: new("/*\n!/entry\n!/applications\n!/workload\n"),
					},
				},
				cluster,
			),
		)
		applications := manifesttest.KustomizationFrom(
			"apps",
			"applications",
			"./applications",
			manifesttest.GitSource("", "self"),
		)
		applications.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "vars")
		testutil.WriteManifests(t, root, "entry/apps.yaml", applications)
		testutil.WriteManifests(
			t,
			root,
			"entry/vars/secret.yaml",
			manifesttest.WithSOPS(
				&corev1.Secret{
					Name:       "vars",
					Namespace:  "apps",
					StringData: map[string]string{"TOKEN": "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"},
				},
				map[string]any{"mac": "encrypted"},
			),
		)
		testutil.WriteFile(t, root, "applications/kustomization.yaml", manifesttest.Resources("child.fragment"))
		owner := manifesttest.KustomizationFrom("apps", "child", "./workload", manifesttest.GitSource("", "self"))
		owner.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "vars")
		testutil.WriteManifests(t, root, "applications/child.fragment", owner)
		testutil.WriteFile(t, root, "workload/kustomization.yaml", manifesttest.Resources("value.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"workload/value.yaml",
			manifesttest.ConfigMap("apps", "value", map[string]string{"value": []string{"before", "after"}[side]}),
		)
	}
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	inputs[0].LocalPath, inputs[0].LocalRoot = roots[1], roots[1]
	trees := make([]Tree, 2)
	for side := range trees {
		trees[side] = Tree{
			ID: manifest.TreeID{
				Cluster: ".",
				Side:    []manifest.TreeSide{manifest.TreeBase, manifest.TreeHead}[side],
			},
			Path:            filepath.Join(roots[1], "entry"),
			RepoRoot:        roots[1],
			SelfURLs:        []string{url},
			Input:           inputs[side],
			BaseInput:       inputs[1-side],
			ExternalChanges: detectChanges(t, []string{"workload/value.yaml"}, []string{"workload/value.yaml"}),
		}
	}
	child := testutil.KustomizationID("apps", "child")
	for _, tc := range []struct {
		name    string
		reverse bool
		roots   []manifest.NamedResource
	}{
		{name: "base_first"},
		{name: "head_first", reverse: true},
		{name: "restricted", roots: []manifest.NamedResource{child}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := slices.Clone(trees)
			if tc.reverse {
				slices.Reverse(input)
			}
			runs, err := renderTreesForTest(t.Context(), t, input, Config{
				CacheDir: t.TempDir(), Concurrency: 2, Selection: selection.Request{Changed: true, Roots: tc.roots},
			})
			assert.NoError(t, err)
			assert.Equal(t, len(runs), 2)
			for side, run := range runs {
				assert.Equal(t, run.ID, trees[side].ID)
				assert.Equal(t, renderSnapshot(run).RestrictedLookup, len(tc.roots) != 0)
				output := outputByParent(run.Result.Manifests)[child]
				assert.FatalIf(t, len(output) != 1, "changed descendant output: %+v", run.Result.Manifests)
				assert.Diff(t, output[0]["data"], map[string]any{"value": []string{"before", "after"}[side]})
				assert.FatalIf(
					t,
					len(run.Result.Warnings) != 1,
					"warnings = %+v, want one unreadable import",
					run.Result.Warnings,
				)
				assert.Equal(t, run.Result.Warnings[0].Category, manifest.WarnUnresolvedSubstitution)
				assert.Equal(t, run.Result.Warnings[0].Message,
					"substituteFrom Secret/apps/vars has unreadable variables: TOKEN; supply a readable document")
			}
		})
	}
}

func testTransformingEntryComparison(t *testing.T) {
	t.Helper()
	for _, name := range []string{"descendant", "patch"} {
		t.Run(name, func(t *testing.T) {
			trees := transformingEntryTrees(t, name)
			full := make([]Rendered, 0, len(trees))
			for _, tree := range trees {
				run, err := renderTreesForTest(
					t.Context(),
					t,
					[]Tree{tree},
					Config{CacheDir: t.TempDir(), Concurrency: 2},
				)
				assert.NoError(t, err)
				assert.FatalIf(t, len(run) != 1, "full build returned %d trees", len(run))
				full = append(full, run[0])
			}
			trees[0].BaseInput, trees[1].BaseInput = trees[1].Input, trees[0].Input
			var logs bytes.Buffer
			prior := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			t.Cleanup(func() { slog.SetDefault(prior) })
			changed, err := renderTreesForTest(t.Context(), t, trees, Config{
				CacheDir: t.TempDir(), Concurrency: 2, Selection: selection.Request{Changed: true},
			})
			assert.NoError(t, err)
			assert.FatalIf(t, len(changed) != 2, "changed-only build returned %d trees", len(changed))
			want := stagePrecisionDiff(t, full)
			assert.ErrorIf(t, !bytes.Contains(want, []byte("after")), "expected an effective change: %s", want)
			assert.Equal(t, string(stagePrecisionDiff(t, changed)), string(want))
			if name == "descendant" {
				assertEntryInstallationsBySide(t, logs.String())
				for _, run := range changed {
					assert.Equal(t, run.entryBinding.Producer, testutil.KustomizationID("apps", "sync"))
				}
			}
		})
	}
}

func assertEntryInstallationsBySide(t *testing.T, logs string) {
	t.Helper()
	var installations [2]int
	for line := range strings.SplitSeq(logs, "\n") {
		if !strings.Contains(line, "orchestrator: changed-only keep set") {
			continue
		}
		var event struct {
			Side *manifest.TreeSide `json:"side"`
		}
		assert.NoError(t, json.Unmarshal([]byte(line), &event))
		assert.FatalIf(
			t, event.Side == nil || *event.Side > manifest.TreeHead, "missing tree side: %s", line,
		)
		installations[*event.Side]++
	}
	assert.Diff(t, installations, [2]int{1, 1})
}

func transformingEntryTrees(t *testing.T, edit string) []Tree {
	t.Helper()
	const url = "https://example.test/transforming-entry"

	trees := make([]Tree, 2)
	for side := range trees {
		root := testutil.TempDir(t)
		patch, value := "before", "before"
		if side == 1 && edit == "patch" {
			patch = "after"
		}
		if side == 1 && edit == "descendant" {
			value = "after"
		}
		testutil.WriteFile(
			t,
			root,
			"entry/kustomization.yaml",
			manifesttest.Resources("source.yaml", "sync.yaml", "../apps"),
		)
		testutil.WriteFile(
			t,
			root,
			"entry/source.yaml",
			manifesttest.YAML(
				&sourcev1.GitRepository{
					Name:      "self",
					Namespace: "apps",
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example.test/transforming-entry",
						Reference: &sourcev1.GitRepositoryRef{Branch: "main"},
					},
				},
			),
		)
		sync := manifesttest.KustomizationFrom("apps", "sync", "./entry", manifesttest.GitSource("", "self"))
		sync.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: "app"},
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{
						{
							Op:   "add",
							Path: "/spec/postBuild",
							Value: manifesttest.JSON(
								kustomizev1.PostBuild{Substitute: map[string]string{"MARKER": patch}},
							),
						},
					},
				),
			},
		}
		testutil.WriteManifests(t, root, "entry/sync.yaml", sync)
		testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources("app.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/app.yaml",
			manifesttest.KustomizationFrom("apps", "app", "./apps/workload", manifesttest.GitSource("", "self")),
		)
		testutil.WriteFile(t, root, "apps/workload/kustomization.yaml", manifesttest.Resources("value.yaml"))
		testutil.WriteManifests(
			t,
			root,
			"apps/workload/value.yaml",
			manifesttest.ConfigMap("apps", "value", map[string]string{"marker": "${MARKER}", "value": value}),
		)
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			RepoRoot: root,
			Path:     filepath.Join(root, "entry"),
			SelfURLs: []string{url},
			Input:    testDirectoryInput(t, root),
		}
	}
	return trees
}

func TestRenderTrees_TransformedOrderingOutsideEntry(t *testing.T) {
	t.Parallel()
	trees := make([]Tree, 2)
	for side := range trees {
		root := testutil.TempDir(t)
		for path, data := range map[string]string{
			"apps/kustomization.yaml":         manifesttest.YAML(types.Kustomization{Resources: []string{"entry", "support.yaml"}, Patches: []types.Patch{{Target: &types.Selector{Kind: kustomizev1.KustomizationKind, Name: "literal"}, Patch: manifesttest.JSONPatch("replace", "/metadata/name", "support")}}}),
			"apps/entry/kustomization.yaml":   manifesttest.Resources("consumer.yaml"),
			"apps/entry/consumer.yaml":        manifesttest.YAML(&kustomizev1.Kustomization{Name: "consumer", Namespace: "apps", Spec: kustomizev1.KustomizationSpec{Path: "./workload", DependsOn: []kustomizev1.DependencyReference{{Name: "support"}}}}),
			"apps/support.yaml":               manifesttest.YAML(manifesttest.Kustomization("apps", "literal", "./prerequisite")),
			"workload/kustomization.yaml":     manifesttest.Resources("value.yaml"),
			"workload/value.yaml":             manifesttest.YAML(manifesttest.ConfigMap("", "value", map[string]string{"value": []string{"before", "after"}[side]})),
			"prerequisite/kustomization.yaml": manifesttest.Resources("support.yaml"),
			"prerequisite/support.yaml":       manifesttest.YAML(manifesttest.ConfigMap("", "support-output", nil)),
		} {
			testutil.WriteFile(t, root, path, data)
		}
		trees[side] = Tree{
			ID:       manifest.TreeID{Cluster: "apps/entry", Side: manifest.TreeSide(side)},
			RepoRoot: root,
			Path:     filepath.Join(root, "apps", "entry"),
			Input:    testDirectoryInput(t, root),
		}
	}
	want := stagePrecisionFull(t, trees)
	assert.ErrorIf(t, !bytes.Contains(want, []byte("after")), "full builds must show the consumer edit: %s", want)
	trees[0].BaseInput, trees[1].BaseInput = trees[1].Input, trees[0].Input
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{
		CacheDir: t.TempDir(), Concurrency: 2, Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), 2)
	for _, run := range runs {
		assert.NoError(t, run.Err)
		output := outputByParent(run.Result.Manifests)
		assert.Equal(t, len(output[testutil.KustomizationID("apps", "consumer")]), 1)
		assert.Equal(t, len(output[testutil.KustomizationID("apps", "support")]), 0)
	}
	assert.Equal(t, string(stagePrecisionDiff(t, runs)), string(want))
}
