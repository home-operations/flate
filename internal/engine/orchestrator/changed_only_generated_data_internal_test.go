package orchestrator

import (
	"path/filepath"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRenderTrees_SubstitutionMembership(t *testing.T) {
	t.Parallel()
	namespaces := [...]string{"origin", "destination", "unrelated"}
	files := map[string]string{}
	source := manifest.BootstrapSourceID
	for _, ns := range namespaces {
		reader := manifesttest.KustomizationFrom(
			ns,
			"reader",
			"./"+ns,
			manifesttest.GitSource(source.Namespace, source.Name),
		)
		reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, "input")
		reader.Spec.PostBuild.SubstituteFrom[0].Optional = true
		reader.Spec.PostBuild.Substitute = map[string]string{"SENTINEL": "active"}
		files["readers/"+ns+".yaml"] = manifesttest.YAML(reader)
		files[ns+"/kustomization.yaml"] = manifesttest.Resources("output.yaml")
		files[ns+"/output.yaml"] = manifesttest.YAML(
			manifesttest.ConfigMap(
				ns,
				"result",
				map[string]string{
					"value":    "${VALUE:-fallback}",
					"other":    "${OTHER:-unused}",
					"sentinel": "${SENTINEL}",
				},
			),
		)
	}
	files["unrelated.yaml"] = manifesttest.YAML(
		manifesttest.ConfigMap("unrelated", "input", map[string]string{"VALUE": "unchanged"}),
	)
	input := manifesttest.ConfigMap(namespaces[0], "input", map[string]string{"VALUE": "present"})
	files["settings.yaml"] = manifesttest.YAML(input)
	input.Namespace = namespaces[1]
	for _, route := range []string{"directory", "dirty"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			cache := cachetest.New(t, "", sourcecache.New)
			var resolved *baseline.Result
			var err error
			if route == "dirty" {
				root, _ := testutil.TaggedTree(t, scopeOrigin, "before", files)
				testutil.WriteManifests(t, root, "settings.yaml", input)
				resolved, err = baseline.AutoResolve(
					t.Context(),
					baseline.Config{Network: networktest.New(t), Path: root, Base: "HEAD", Cache: cache},
				)
			} else {
				before, after := testutil.WriteTree(t, files), testutil.WriteTree(t, files)
				testutil.WriteManifests(t, after, "settings.yaml", input)
				resolved, err = baseline.ResolvePaths(t.Context(), after, before)
			}
			assert.NoError(t, err)
			trees := scopeInputTrees(resolved, []string{scopeOrigin})
			runs, err := renderTreesForTest(
				t.Context(),
				t,
				trees,
				Config{Cache: cache, Concurrency: 2, Selection: selection.Request{Changed: true}},
			)
			assert.NoError(t, err)
			assert.Equal(t, len(runs), len(trees))
			for side := range runs {
				run := &runs[side]
				assert.NoError(t, run.Err)
				assert.Equal(t, run.ID, trees[side].ID)
				outputs := outputByParent(run.Result.Manifests)
				snapshot := run.selection.Snapshot()
				assert.Equal(t, snapshot.Output(testutil.KustomizationID("unrelated", "reader")), false)
				for i, ns := range namespaces[:len(runs)] {
					owner := testutil.KustomizationID(ns, "reader")
					assert.Equal(t, snapshot.Output(owner), true)
					docs := outputs[owner]
					assert.FatalIf(t, len(docs) != 1, "expected one output from %s, got %d", owner, len(docs))
					assert.Equal(
						t,
						manifest.DocIdentity(docs[0]),
						manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: ns, Name: "result"},
					)
					value := "fallback"
					if i == side {
						value = "present"
					}
					assert.Diff(
						t,
						docs[0]["data"],
						map[string]any{"value": value, "other": "unused", "sentinel": "active"},
					)
				}
			}
		})
	}
}

func TestRenderTrees_ChangedOnlyUnavailableGeneratedData(t *testing.T) {
	t.Parallel()
	changed := &kustomizev1.Kustomization{
		Name:      "changed",
		Namespace: "apps",
		Spec:      kustomizev1.KustomizationSpec{Interval: metav1.Duration{Duration: time.Hour}, Path: "./changed"},
	}
	producer := manifesttest.ExternalSecret("apps", "${CLUSTER}-vars", "${CLUSTER}-vars")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer.Object,
			[]any{map[string]any{"secretKey": "VALUE", "remoteRef": map[string]any{"key": "value"}}},
			"spec",
			"data",
		),
	)
	parent := manifesttest.Kustomization("apps", "parent", "./apps")
	parent.Spec.Interval.Duration = time.Hour
	parent.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind},
			Patch: manifesttest.MergePatch(
				&kustomizev1.Kustomization{
					Name: "unused",
					Spec: kustomizev1.KustomizationSpec{
						PostBuild: &kustomizev1.PostBuild{
							SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "shared-vars"}},
						},
					},
				},
			),
		},
	}
	parent.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"CLUSTER": "shared"}}
	unrelated := manifesttest.Kustomization("apps", "unrelated", "./unrelated")
	unrelated.Spec.Interval.Duration = time.Hour
	files := map[string]string{
		"entry/kustomization.yaml":   manifesttest.Resources("parent.yaml"),
		"entry/parent.yaml":          manifesttest.YAML(parent),
		"apps/kustomization.yaml":    manifesttest.Resources("changed.yaml", "unrelated.yaml", "vars.yaml"),
		"apps/changed.yaml":          manifesttest.YAML(changed),
		"apps/unrelated.yaml":        manifesttest.YAML(unrelated),
		"apps/vars.yaml":             manifesttest.YAML(producer),
		"changed/kustomization.yaml": manifesttest.Resources("output.yaml"),
		"changed/output.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "changed", map[string]string{"value": "${VALUE}"}),
		),
		"unrelated/kustomization.yaml": manifesttest.Resources("output.yaml"),
		"unrelated/output.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("", "unrelated", map[string]string{"value": "${VALUE}"}),
		),
	}
	roots := [2]string{testutil.WriteTree(t, files), ""}
	changed.Spec.Timeout = &metav1.Duration{Duration: 2 * time.Minute}
	files["apps/changed.yaml"] = manifesttest.YAML(changed)
	roots[1] = testutil.WriteTree(t, files)
	inputs := [2]*store.SourceArtifact{testDirectoryInput(t, roots[0]), testDirectoryInput(t, roots[1])}
	trees := make([]Tree, 2)
	for side := range trees {
		trees[side] = Tree{
			ID:   manifest.TreeID{Cluster: ".", Side: manifest.TreeSide(side)},
			Path: filepath.Join(roots[side], "entry"), RepoRoot: roots[side],
			Input: inputs[side], BaseInput: inputs[1-side],
			ExternalChanges: detectChanges(t, []string{"apps/changed.yaml"}, []string{"apps/changed.yaml"}),
		}
	}
	runs, err := renderTreesForTest(t.Context(), t, trees, Config{
		CacheDir: t.TempDir(), Concurrency: 2, RecordWork: true,
		Selection: selection.Request{Changed: true},
	})
	assert.NoError(t, err)
	assert.Equal(t, len(runs), 2)
	for _, run := range runs {
		assert.Equal(t, workCounts(run.Result.Work, testutil.KustomizationID("apps", "unrelated"),
			manifest.WorkKustomize).Attempts, uint64(0))
		assert.Equal(t, workCounts(run.Result.Work, testutil.KustomizationID("apps", "changed"),
			manifest.WorkKustomize).Attempts, uint64(1))
	}
}
