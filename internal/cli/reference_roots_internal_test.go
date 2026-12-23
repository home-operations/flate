package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // runCLI replaces process-wide logging.
func TestRun_ReferenceRoots(t *testing.T) {
	workspace := t.TempDir()
	cwd, err := os.Getwd()
	assert.NoError(t, err)
	relative, err := filepath.Rel(cwd, workspace)
	assert.NoError(t, err)
	testutil.WriteFile(t, workspace, "project/flux.yaml", testutil.KustomizationYAML("owner", "flux-system",
		"  path: ./manifests\n  sourceRef: {kind: GitRepository, name: flux-system}\n"))
	testutil.WriteFile(t, workspace, "project/manifests/kustomization.yaml", "resources: [../../shared]\n")
	testutil.WriteFile(t, workspace, "shared/kustomization.yaml", "resources: [../common/cm.yaml]\n")
	testutil.WriteFile(t, workspace, "common/cm.yaml",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: hello, namespace: apps}\n")
	testutil.WriteFile(t, workspace, "shared/unused/flux.yaml",
		testutil.KustomizationYAML("unused", "apps", "  path: ./absent\n"))
	result := runCLI(t, "build", "--path", filepath.Join(workspace, "project"), "--source-root", "flux-system=.",
		"--source-root", filepath.Join(relative, "shared"), "--source-root", filepath.Join(relative, "common"),
		"--cache-dir", "", "--concurrency", "2", "--no-progress")
	assert.Equal(t, result.code, 0)
	assert.Equal(t, result.stderr, "")
	assert.Diff(t, result.stdout, `---
apiVersion: v1
kind: ConfigMap
metadata:
  labels:
    kustomize.toolkit.fluxcd.io/name: owner
    kustomize.toolkit.fluxcd.io/namespace: flux-system
  name: hello
  namespace: apps
`)
}

//nolint:paralleltest // runCLI replaces process-wide logging.
func TestRun_ReferenceRootsGitBaseline(t *testing.T) {
	workspace := t.TempDir()
	project := filepath.Join(workspace, "project")
	shared := filepath.Join(workspace, "shared")
	testutil.WriteFile(t, project, "flux.yaml", testutil.KustomizationYAML("owner", "flux-system",
		"  path: ./manifests\n  sourceRef: {kind: GitRepository, name: flux-system}\n"))
	testutil.WriteFile(t, shared, "kustomization.yaml", "resources: [cm.yaml]\n")
	testutil.WriteFile(
		t,
		shared,
		"cm.yaml",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shared, namespace: apps}\n",
	)
	write := func(value string) {
		testutil.WriteFile(t, project, "manifests/kustomization.yaml",
			"resources: [../../shared]\ncommonAnnotations: {version: "+value+"}\n")
	}
	write("before")
	repo := testutil.GitInit(t, project)
	base := testutil.GitCommitAll(
		t,
		repo,
		"base",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}},
	)
	assert.NoError(
		t,
		repo.Storer.SetReference(plumbing.NewHashReference(plumbing.NewRemoteReferenceName("origin", "main"), base)),
	)
	write("after")
	for _, tc := range []struct {
		name, root string
		args       []string
	}{
		{name: "explicit", root: shared, args: []string{"--base", "origin/main"}},
		{name: "automatic with parent grant", root: workspace},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{
				"diff",
				"all",
				"--path",
				project,
				"--source-root",
				tc.root,
				"--cache-dir",
				"",
				"--concurrency",
				"2",
				"--no-progress",
			}
			result := runCLI(t, append(args, tc.args...)...)
			assert.Equal(t, result.stderr, "")
			assert.Equal(t, result.code, 0)
			assert.FatalIf(
				t,
				!strings.Contains(result.stdout, "    - before\n    + after\n"),
				"diff: %s",
				result.stdout,
			)
		})
	}
}
