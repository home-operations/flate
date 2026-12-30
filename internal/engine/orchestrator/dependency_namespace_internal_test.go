package orchestrator

import (
	"fmt"
	"path/filepath"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testDependencyNamespaceHistory(t *testing.T, regime string) {
	t.Helper()
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%t", reverse), func(t *testing.T) {
			t.Parallel()
			roots := [2]string{t.TempDir(), t.TempDir()}
			namespaces := [2]string{"old", "new"}
			if reverse {
				namespaces = [2]string{"new", "old"}
			}
			parent := func(namespace string) string {
				owner := manifesttest.Kustomization("apps", "parent", "./children")
				owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"TEAM": namespace}}
				return manifesttest.YAML(owner)
			}
			for side, root := range roots {
				testutil.WriteFile(t, root, "flux/parent.yaml", parent(namespaces[side]))
				writeDependencyNamespaceTree(t, root)
			}
			cacheDir := t.TempDir()
			if regime == "stale" {
				testutil.WriteFile(t, roots[0], "flux/parent.yaml", parent(namespaces[1]))
			}
			if regime == "present" || regime == "stale" {
				_, err := renderTreesForTest(
					t.Context(),
					t,
					[]Tree{
						{
							ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
							Path:     filepath.Join(roots[0], "flux"),
							RepoRoot: roots[0],
						},
					},
					Config{CacheDir: cacheDir, Concurrency: 2},
				)
				assert.NoError(t, err)
				testutil.WriteFile(t, roots[0], "flux/parent.yaml", parent(namespaces[0]))
			}
			if regime == "shallow" {
				repo := testutil.GitInit(t, roots[0])
				commit := testutil.GitCommitAll(
					t,
					repo,
					"base",
					&git.CommitOptions{Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"}},
				)
				testutil.WriteFile(t, roots[0], ".git/shallow", commit.String()+"\n")
			}
			paired, err := renderTreesForTest(t.Context(), t, []Tree{
				{
					Path:     filepath.Join(roots[0], "flux"),
					RepoRoot: roots[0],
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
				},
				{
					Path:     filepath.Join(roots[1], "flux"),
					RepoRoot: roots[1],
					ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				},
			}, Config{CacheDir: cacheDir, Concurrency: 2})
			assert.NoError(t, err)
			childID := testutil.KustomizationID("apps", "child")
			for side, run := range paired {
				child := run.store.GetObject(childID).(*manifest.Kustomization)
				assert.Equal(t, child.DependsOn[0].Namespace, namespaces[side])
				status, known := run.store.GetStatus(childID)
				assert.Equal(t, known, true)
				assert.Equal(t, status.Status, store.StatusReady)
				assert.Equal(
					t,
					run.selection.Snapshot().Reconcile(testutil.KustomizationID("apps", "unrelated")),
					false,
				)
				full, err := renderTreesForTest(
					t.Context(),
					t,
					[]Tree{
						{
							ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
							Path:     filepath.Join(roots[side], "flux"),
							RepoRoot: roots[side],
						},
					},
					Config{CacheDir: t.TempDir(), Concurrency: 2},
				)
				assert.NoError(t, err)
				assert.Diff(
					t,
					outputByParent(run.Result.Manifests)[childID],
					outputByParent(full[0].Result.Manifests)[childID],
				)
				assert.Diff(t, run.Result.Failed, full[0].Result.Failed)
			}
		})
	}
}

func writeDependencyNamespaceTree(t *testing.T, root string) {
	t.Helper()
	testutil.WriteFile(t, root, "children/kustomization.yaml", manifesttest.Resources("child.yaml"))
	child := manifesttest.Kustomization("apps", "child", "./work")
	child.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "ready", Namespace: "${TEAM}"}}
	child.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"TEAM": "${TEAM}"}}
	testutil.WriteManifests(t, root, "children/child.yaml", child)
	for _, namespace := range []string{"old", "new"} {
		testutil.WriteManifests(
			t,
			root,
			"flux/ready-"+namespace+".yaml",
			manifesttest.Kustomization(namespace, "ready", "./ready-"+namespace),
		)
		testutil.WriteFile(t, root, "ready-"+namespace+"/kustomization.yaml", manifesttest.Resources())
	}
	testutil.WriteManifests(
		t,
		root,
		"flux/unrelated.yaml",
		manifesttest.Kustomization("apps", "unrelated", "./unrelated"),
	)
	testutil.WriteFile(t, root, "unrelated/kustomization.yaml", manifesttest.Resources())
	testutil.WriteFile(t, root, "work/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		t,
		root,
		"work/cm.yaml",
		manifesttest.ConfigMap("apps", "child", map[string]string{"value": "${TEAM}"}),
	)
}
