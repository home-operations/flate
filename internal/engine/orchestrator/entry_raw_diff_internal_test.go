package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_RawEntryDescendantDiff(t *testing.T) {
	t.Parallel()
	const url = "https://example.test/raw-entry"
	roots := [2]string{t.TempDir(), t.TempDir()}
	for side, root := range roots {
		testutil.WriteFile(t, root, "entry/config/kustomization.yaml", "resources: [cluster.yaml]\n")
		testutil.WriteFile(t, root, "entry/config/cluster.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: self, namespace: apps}
spec:
  url: `+url+`
  ignore: |
    /*
    !/entry
    !/applications
    !/workload
---
apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata: {name: cluster, namespace: apps}
spec:
  path: ./entry
  postBuild:
    substituteFrom: [{kind: Secret, name: vars}]
`)
		testutil.WriteFile(
			t,
			root,
			"entry/apps.yaml",
			testutil.KustomizationYAML("applications", "apps", `  path: ./applications
  sourceRef: {kind: GitRepository, name: self}
  postBuild:
    substituteFrom: [{kind: Secret, name: vars}]
`),
		)
		testutil.WriteFile(
			t,
			root,
			"entry/vars/secret.yaml",
			"apiVersion: v1\nkind: Secret\nmetadata: {name: vars, namespace: apps}\n"+
				"stringData: {TOKEN: 'ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]'}\nsops: {mac: encrypted}\n",
		)
		testutil.WriteFile(t, root, "applications/kustomization.yaml", "resources: [child.fragment]\n")
		testutil.WriteFile(
			t,
			root,
			"applications/child.fragment",
			testutil.KustomizationYAML("child", "apps", `  path: ./workload
  sourceRef: {kind: GitRepository, name: self}
  postBuild:
    substituteFrom: [{kind: Secret, name: vars}]
`),
		)
		testutil.WriteFile(t, root, "workload/kustomization.yaml", "resources: [value.yaml]\n")
		testutil.WriteFile(
			t,
			root,
			"workload/value.yaml",
			"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: value, namespace: apps}\ndata: {value: "+[]string{"before", "after"}[side]+"}\n",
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
	const source = "  sourceRef: {kind: GitRepository, name: self}\n"
	trees := make([]Tree, 2)
	for side := range trees {
		root := t.TempDir()
		patch, value := "before", "before"
		if side == 1 && edit == "patch" {
			patch = "after"
		}
		if side == 1 && edit == "descendant" {
			value = "after"
		}
		testutil.WriteFile(t, root, "entry/kustomization.yaml", "resources: [source.yaml, sync.yaml, ../apps]\n")
		testutil.WriteFile(t, root, "entry/source.yaml", `apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata: {name: self, namespace: apps}
spec: {url: `+url+`, ref: {branch: main}}
`)
		testutil.WriteFile(t, root, "entry/sync.yaml", testutil.KustomizationYAML("sync", "apps",
			"  path: ./entry\n"+source+`  patches:
    - target: {kind: Kustomization, name: app}
      patch: |-
        - op: add
          path: /spec/postBuild
          value: {substitute: {MARKER: `+patch+`}}
`))
		testutil.WriteFile(t, root, "apps/kustomization.yaml", "resources: [app.yaml]\n")
		testutil.WriteFile(
			t,
			root,
			"apps/app.yaml",
			testutil.KustomizationYAML("app", "apps", "  path: ./apps/workload\n"+source),
		)
		testutil.WriteFile(t, root, "apps/workload/kustomization.yaml", "resources: [value.yaml]\n")
		testutil.WriteFile(t, root, "apps/workload/value.yaml", `apiVersion: v1
kind: ConfigMap
metadata: {name: value, namespace: apps}
data: {marker: "${MARKER}", value: `+value+`}
`)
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
		root := t.TempDir()
		for path, data := range map[string]string{
			"apps/kustomization.yaml": `resources: [entry, support.yaml]
patches:
- target: {kind: Kustomization, name: literal}
  patch: |-
    - op: replace
      path: /metadata/name
      value: support
`,
			"apps/entry/kustomization.yaml": "resources: [consumer.yaml]\n",
			"apps/entry/consumer.yaml": testutil.KustomizationYAML("consumer", "apps",
				"  path: ./workload\n  dependsOn: [{name: support}]\n"),
			"apps/support.yaml":           testutil.KustomizationYAML("literal", "apps", "  path: ./prerequisite\n"),
			"workload/kustomization.yaml": "resources: [value.yaml]\n",
			"workload/value.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: value}\ndata: {value: " +
				[]string{"before", "after"}[side] + "}\n",
			"prerequisite/kustomization.yaml": "resources: [support.yaml]\n",
			"prerequisite/support.yaml":       "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: support-output}\n",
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
