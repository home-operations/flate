package cli

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestBuild_FormatZeroRepositoryRoot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, extension string
	}{
		{"worktreeConfig", "worktreeConfig = true"},
		{"partialClone", "partialClone = origin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := resolvedTempDir(t)
			repo := testutil.GitInit(t, root)
			testutil.WriteFile(
				t,
				root,
				"flux/app.yaml",
				manifesttest.Manifests(
					manifesttest.KustomizationFrom(
						"flux-system",
						"app",
						"./app",
						manifesttest.GitSource("flux-system", "flux-system"),
					),
				),
			)
			testutil.WriteFile(t, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteFile(
				t,
				root,
				"app/cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("apps", "extension", map[string]string{"value": "before"})),
			)
			base := testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
				Author: &object.Signature{Name: "fixture", Email: "fixture@example.test", When: time.Unix(0, 0)},
			})
			testutil.WriteFile(
				t,
				root,
				".git/config",
				"[core]\nrepositoryformatversion = 0\nbare = false\n[extensions]\n"+tc.extension+"\n[commit]\ngpgsign = false\n",
			)
			testutil.WriteFile(
				t,
				root,
				"app/cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("apps", "extension", map[string]string{"value": "after"})),
			)
			emitted := manifesttest.ConfigMap("apps", "extension", map[string]string{"value": "after"})
			emitted.Labels = map[string]string{
				kustomizev1.GroupVersion.Group + "/name":      "app",
				kustomizev1.GroupVersion.Group + "/namespace": "flux-system",
			}
			want := "---\n" + manifesttest.YAML(emitted)
			for _, mode := range []string{"ordinary", "changed-only"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					args := []string{
						"ks", "--path", filepath.Join(root, "flux"),
						"--cache-dir", t.TempDir(), "--concurrency", "2",
					}
					if mode == "changed-only" {
						args = append(args, "--base", base.String())
					}
					for range 2 {
						stdout, err := buildFromRepository(t, args...)
						if tc.name == "partialClone" {
							assert.FatalIf(t, !errors.Is(err, git.ErrUnknownExtension), "extension cause: %v", err)
							assert.Equal(t, stdout, "")
							cause := fmt.Sprintf("open repository %q: %s: partialclone", root, git.ErrUnknownExtension)
							assert.FatalIf(
								t,
								!strings.Contains(err.Error(), cause),
								"selected-open cause missing: %s",
								err.Error(),
							)
							continue
						}
						assert.NoError(t, err)
						assert.Diff(t, stdout, want)
					}
				})
			}
		})
	}
}

func TestBuild_SelectedAncestorOpenFailure(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"ordinary", "baseline", "before directory", "current directory"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			broken := resolvedTempDir(t)
			testutil.WriteFile(t, broken, ".git", "gitdir: "+filepath.Join(broken, "missing-metadata")+"\n")
			scan := filepath.Join(broken, "flux")
			assert.NoError(t, os.Mkdir(scan, 0o750))
			args := []string{"all", "--path", scan, "--cache-dir", t.TempDir(), "--concurrency", "2"}
			switch mode {
			case "baseline":
				args = append(args, "--base", "HEAD")
			case "before directory":
				args[2] = t.TempDir()
				args = append(args, "--path-orig", scan)
			case "current directory":
				args = append(args, "--path-orig", t.TempDir())
			}
			stdout, err := buildFromRepository(t, args...)
			assert.FatalIf(t, !errors.Is(err, git.ErrRepositoryNotExists), "missing repository: %v", err)
			assert.Equal(t, stdout, "")
			cause := fmt.Sprintf("open repository %q: %s", broken, git.ErrRepositoryNotExists)
			assert.FatalIf(t, !strings.Contains(err.Error(), cause), "selected-open cause missing: %s", err.Error())
		})
	}
}

// Synthetic repository metadata must surface its Go error before CLI formatting.
func buildFromRepository(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var stdout bytes.Buffer
	cmd := newBuildCmd(RunConfig{})
	cmd.SilenceErrors, cmd.SilenceUsage = true, true
	cmd.SetOut(&stdout)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(t.Context())
	return stdout.String(), err
}
