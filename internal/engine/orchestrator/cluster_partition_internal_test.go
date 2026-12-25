package orchestrator

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func writePartitionClusters(t *testing.T, root string, clusters []string, changed bool) {
	t.Helper()
	testutil.WriteFile(
		t,
		root,
		".taskfiles/bootstrap/Taskfile.yaml",
		manifesttest.YAML(
			map[string]any{"version": "3", "tasks": map[string]any{"bootstrap": map[string][]bool{"cmds": {true}}}},
		),
	)
	for _, cluster := range clusters {
		entry := "kubernetes/clusters/" + cluster
		testutil.WriteFile(
			t,
			root,
			entry+"/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("flux-system", "cluster", "https://fixture.invalid/partition"),
			),
		)
		testutil.WriteFile(
			t,
			root,
			entry+"/instance.yaml",
			manifesttest.YAML(
				&fluxopv1.FluxInstance{
					Name:      "flux",
					Namespace: "flux-system",
					Spec: fluxopv1.FluxInstanceSpec{
						Sync: &fluxopv1.Sync{
							Kind: sourcev1.GitRepositoryKind,
							Name: "cluster",
							URL:  "https://fixture.invalid/partition",
							Ref:  "refs/heads/main",
							Path: "./" + entry,
						},
					},
				},
			),
		)
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			"cluster-apps",
			"./kubernetes/apps/"+cluster,
			manifesttest.GitSource("", "cluster"),
		)
		owner.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "settings")
		testutil.WriteManifests(t, root, entry+"/apps.yaml", owner)
		testutil.WriteManifests(
			t,
			root,
			entry+"/settings.yaml",
			manifesttest.ConfigMap("flux-system", "settings", map[string]string{"CLUSTER": cluster}),
		)
		testutil.WriteFile(t, root, "kubernetes/apps/"+cluster+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		value := "before"
		if changed && cluster == "main" {
			value = "after"
		}
		testutil.WriteManifests(
			t,
			root,
			"kubernetes/apps/"+cluster+"/cm.yaml",
			manifesttest.ConfigMap("", "workload", map[string]string{"cluster": "${CLUSTER}", "value": value}),
		)
	}
}

func TestRenderTrees_ClusterPartitionRoot(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	clusters := []string{"main", "test", "utility"}
	writePartitionClusters(t, root, clusters, false)
	tree := Tree{
		ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}, RepoRoot: root,
		SelfURLs: []string{"https://fixture.invalid/partition"},
	}
	var first []Rendered
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
		assert.NoError(t, err)
		assert.FatalIf(t, len(runs) != len(clusters), "rendered %d clusters, want %d", len(runs), len(clusters))
		for i, cluster := range clusters {
			run := runs[i]
			assert.Equal(t, run.ID.Cluster, manifest.ClusterID("kubernetes/clusters/"+cluster))
			assert.NoError(t, run.Err)
			assert.FatalIf(t, len(run.Result.Work) == 0, "cluster %s lost its work records", cluster)
			for _, record := range run.Result.Work {
				assert.Equal(t, record.Key.Tree, run.ID)
			}
			if i != 0 {
				assert.Equal(t, run.store == runs[i-1].store, false)
				assert.Equal(t, run.loader == runs[i-1].loader, false)
			}
			owner := testutil.KustomizationID("flux-system", "cluster-apps")
			declaration, ok := run.store.Get[*manifest.Kustomization](owner)
			assert.FatalIf(t, !ok, "cluster %s lost its declaration", cluster)
			assert.Equal(t, declaration.Path, "./kubernetes/apps/"+cluster)
			settings, ok := run.store.Get[*manifest.ConfigMap](manifest.NamedResource{
				Kind: manifest.KindConfigMap, Namespace: "flux-system", Name: "settings",
			})
			assert.FatalIf(t, !ok, "cluster %s lost its substitutions", cluster)
			assert.Equal(t, settings.Data["CLUSTER"], any(cluster))
			source := run.store.GetArtifact(declaration.SourceID(), store.ArtifactContent)
			assert.FatalIf(t, source == nil, "cluster %s lost its source", cluster)
			artifact, ok := source.(*store.SourceArtifact)
			assert.FatalIf(t, !ok, "cluster %s source content is unavailable", cluster)
			assert.Equal(t, artifact.LocalRoot, root)
			assert.Equal(t, (artifact.Provider == store.ProviderAlias), true)
			docs := outputByParent(run.Result.Manifests)[owner]
			assert.FatalIf(t, len(docs) != 1, "rendered %d workload documents, want 1", len(docs))
			assert.Diff(t, docs[0]["data"], map[string]any{"cluster": cluster, "value": "before"})
			assert.FatalIf(t, run.entryBinding.Entry == nil || run.entryBinding.Entry.Receipt == nil,
				"cluster %s lost its application receipt", cluster)
			if repeat != 0 {
				assert.Diff(t, canonicalBatches(run.Result), canonicalBatches(first[i].Result))
			}
		}
		first = runs
	}
	writePartitionClusters(t, root, clusters, true)
	tree.ExternalChanges = detectChanges(
		t,
		[]string{"kubernetes/apps/main/cm.yaml"},
		[]string{"kubernetes/apps/main/cm.yaml"},
	)
	runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{RecordWork: true, Concurrency: 2})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != len(clusters), "rendered %d clusters, want %d", len(runs), len(clusters))
	owner := testutil.KustomizationID("flux-system", "cluster-apps")
	for i, run := range runs {
		docs := outputByParent(run.Result.Manifests)[owner]
		if i == 0 {
			assert.FatalIf(t, len(docs) != 1, "rendered %d workload documents, want 1", len(docs))
			assert.Diff(t, docs[0]["data"], map[string]any{"cluster": "main", "value": "after"})
		} else {
			assert.Equal(t, len(docs), 0)
		}
	}
}

func TestRenderTrees_ClusterPartitionUnion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		before, after []string
		identity      manifest.ClusterID
		bootstrapOnly bool
	}{
		{"three_to_one", []string{"main", "test", "utility"}, []string{"main"}, ".", false},
		{"one_to_three", []string{"main"}, []string{"main", "test", "utility"}, ".", false},
		{"explicit_three_to_one", []string{"main", "test", "utility"}, []string{"main"}, "chosen", false},
		{"explicit_one_to_three", []string{"main"}, []string{"main", "test", "utility"}, "chosen", false},
		{"addition", []string{"main", "test"}, []string{"main", "test", "utility"}, ".", false},
		{"deletion", []string{"main", "test", "utility"}, []string{"main", "test"}, ".", false},
		{"rename", []string{"main", "test"}, []string{"main", "renamed"}, ".", false},
		{"singleton_rename", []string{"test"}, []string{"renamed"}, ".", false},
		{"bootstrap_added", []string{"main", "test"}, []string{"main", "test", "utility"}, ".", true},
		{"bootstrap_removed", []string{"main", "test", "utility"}, []string{"main", "test"}, ".", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			roots := [2]string{testutil.TempDir(t), testutil.TempDir(t)}
			trees := make([]Tree, 0, 2)
			for side, clusters := range [][]string{tc.before, tc.after} {
				if tc.bootstrapOnly {
					writePartitionBootstrap(t, roots[side], clusters)
				} else {
					writePartitionClusters(t, roots[side], clusters, false)
				}
				trees = append(trees, Tree{
					ID:       manifest.TreeID{Cluster: tc.identity, Side: manifest.TreeSide(side)},
					RepoRoot: roots[side], SelfURLs: []string{"https://fixture.invalid/partition"},
				})
			}
			union := append(slices.Clone(tc.before), tc.after...)
			slices.Sort(union)
			union = slices.Compact(union)
			runs, err := renderTreesForTest(t.Context(), t, trees, Config{Concurrency: 2})
			assert.NoError(t, err)
			assert.FatalIf(t, len(runs) != len(union)*2, "rendered %d sides, want %d", len(runs), len(union)*2)
			assert.Equal(t, slices.IsSortedFunc(runs, func(a, b Rendered) int { return a.ID.Compare(b.ID) }), true)
			assertPartitionUnion(t, runs, [2][]string{tc.before, tc.after}, tc.identity)

			if tc.bootstrapOnly {
				assertBootstrapPartitionDiff(t, roots, trees, runs)
			}
		})
	}
}

func writePartitionBootstrap(t *testing.T, root string, clusters []string) {
	t.Helper()
	for _, cluster := range []string{"main", "test", "utility"} {
		entry := "kubernetes/clusters/" + cluster
		testutil.WriteFile(t, root, entry+"/kustomization.yaml", manifesttest.Resources("objects.yaml"))
		document := manifesttest.YAML(manifesttest.ConfigMap("apps", "workload", map[string]string{"cluster": cluster}))
		if slices.Contains(clusters, cluster) {
			document += "---\n" + manifesttest.YAML(manifesttest.Kustomization("flux-system", "bootstrap", "./"+entry))
		}
		testutil.WriteFile(t, root, entry+"/objects.yaml", document)
	}
}

func assertPartitionUnion(t *testing.T, runs []Rendered, clusters [2][]string, identity manifest.ClusterID) {
	t.Helper()
	union := append(slices.Clone(clusters[0]), clusters[1]...)
	slices.Sort(union)
	union = slices.Compact(union)
	for _, cluster := range union {
		for side, present := range [][]string{clusters[0], clusters[1]} {
			id := manifest.TreeID{
				Cluster: manifest.ClusterID("kubernetes/clusters/" + cluster),
				Side:    manifest.TreeSide(side),
			}
			if identity != "." && cluster == "main" {
				id.Cluster = identity
			}
			index := slices.IndexFunc(runs, func(run Rendered) bool { return run.ID == id })
			assert.FatalIf(t, index < 0, "comparison side %v is missing", id)
			run := runs[index]
			assert.Equal(t, run.ID, id)
			absent := !slices.Contains(present, cluster)
			assert.Equal(t, run.Absent, absent)
			assert.Equal(t, run.Orchestrator == nil, absent)
			assert.NoError(t, run.Err)
		}
	}
}

func assertBootstrapPartitionDiff(t *testing.T, roots [2]string, trees []Tree, runs []Rendered) {
	t.Helper()
	again, err := renderTreesForTest(t.Context(), t, trees, Config{Concurrency: 2})
	assert.NoError(t, err)
	assert.Equal(t, len(again), len(runs))
	for i := 0; i < len(runs); i += 2 {
		pair := runs[i : i+2]
		full := slices.Clone(pair)
		for side, run := range pair {
			if run.Absent {
				continue
			}
			isolated, err := renderTreesForTest(t.Context(), t, []Tree{{
				ID: run.ID, RepoRoot: roots[side], Path: filepath.Join(roots[side], string(run.ID.Cluster)),
			}}, Config{Concurrency: 2})
			assert.NoError(t, err)
			assert.Equal(t, len(isolated), 1)
			full[side] = isolated[0]
		}
		body := clusterDiffForTest(t, pair)
		assert.Equal(t, string(body), string(clusterDiffForTest(t, full)))
		assert.Equal(t, string(body), string(clusterDiffForTest(t, again[i:i+2])))
	}
}

func TestRenderTrees_ExpandedDuplicateBeforeLaunch(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	writePartitionClusters(t, root, []string{"main", "test", "utility"}, false)
	trees := []Tree{
		{ID: manifest.TreeID{Cluster: "first", Side: manifest.TreeHead}, RepoRoot: root},
		{ID: manifest.TreeID{Cluster: "second", Side: manifest.TreeHead}, RepoRoot: root},
	}
	var previous string
	for range 2 {
		var updates atomic.Int32
		runs, err := renderTreesForTest(t.Context(), t, trees, Config{
			Concurrency:    2,
			StatusListener: func(_ manifest.TreeID, _ manifest.DiagnosticIdentity, _ store.StatusInfo) { updates.Add(1) },
		})
		assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
			"expanded duplicate lost input classification: %v", err)
		assert.Equal(t, updates.Load(), int32(0))
		for _, run := range runs {
			assert.Equal(t, run.Orchestrator == nil, true)
			assert.Equal(t, len(run.Result.Manifests), 0)
		}
		assert.Equal(t, strings.Contains(err.Error(), "duplicate tree kubernetes/clusters/main/1"), true)
		if previous != "" {
			assert.Equal(t, err.Error(), previous)
		}
		previous = err.Error()
		slices.Reverse(trees)
	}
}

func TestRenderTrees_ClusterPartitionExplicitIdentity(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	writePartitionClusters(t, root, []string{"main", "test", "utility"}, false)
	id := manifest.TreeID{Cluster: "chosen", Side: manifest.TreeHead}
	runs, err := renderTreesForTest(t.Context(), t, []Tree{
		{
			ID:       id,
			RepoRoot: root,
			Path: filepath.Join(
				root,
				"kubernetes",
				"clusters",
				"main",
			),
			SelfURLs: []string{"https://fixture.invalid/partition"},
		},
	}, Config{Concurrency: 2})
	assert.NoError(t, err)
	assert.FatalIf(t, len(runs) != 1, "rendered %d clusters, want 1", len(runs))
	assert.Equal(t, runs[0].ID, id)
}
