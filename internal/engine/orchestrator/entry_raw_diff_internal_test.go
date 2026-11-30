package orchestrator

import (
	"path/filepath"
	"slices"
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
				assert.Equal(t, len(run.Result.Warnings), 0)
			}
		})
	}
}
