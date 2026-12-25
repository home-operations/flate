package git

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestResolveLocal_FixturePreservesCheckout(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"tag", "commit", "semver", "head", "no-ref"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			const tag, tip = "v1.0.0", "v2.0.0"
			cm := func(value string) string {
				return manifesttest.YAML(manifesttest.ConfigMap("apps", "hello", map[string]string{"value": value}))
			}
			git := manifesttest.GitRepository("flux-system", "cluster", "git://source.invalid/cluster")
			git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: tag}
			ks := manifesttest.KustomizationFrom(
				git.Namespace,
				"apps",
				"./apps",
				manifesttest.GitSource(git.Namespace, git.Name),
			)
			root, repo := testutil.TaggedTree(t, git.Spec.URL, tag, map[string]string{
				"flux/entry.yaml":         manifesttest.Manifests(git, ks),
				"apps/cm.yaml":            cm(tag),
				"apps/kustomization.yaml": manifesttest.Resources("cm.yaml"),
			})
			base := mustHead(t, root)
			mustCommitFile(t, root, "apps/cm.yaml", cm(tip))
			mustTagHEAD(t, root, tip)
			ref := git.Spec.Reference
			want := tag
			switch kind {
			case "commit":
				ref = &sourcev1.GitRepositoryRef{Commit: base}
			case "semver":
				ref = &sourcev1.GitRepositoryRef{SemVer: "<2.0.0"}
			case "head":
				ref, want = &sourcev1.GitRepositoryRef{Tag: tip}, tip
			case "no-ref":
				ref, want = nil, "dirty"
			}
			git.Spec.Reference = ref
			testutil.WriteFile(t, root, "flux/entry.yaml", manifesttest.Manifests(git, ks))
			testutil.WriteFile(t, root, "apps/cm.yaml", cm("dirty"))
			wt, err := repo.Worktree()
			assert.NoError(t, err)
			beforeHead, err := repo.Head()
			assert.NoError(t, err)
			beforeStatus, err := wt.Status()
			assert.NoError(t, err)
			before := make(map[string][]byte)
			for _, path := range []string{".git/HEAD", ".git/index", "flux/entry.yaml", "apps/cm.yaml", "apps/kustomization.yaml"} {
				before[path], err = os.ReadFile(filepath.Join(root, path))
				assert.NoError(t, err)
			}
			source := &manifest.GitRepository{Name: git.Name, Namespace: git.Namespace, Reference: ref}
			artifacts, err := ResolveLocal(
				t.Context(),
				localLocation(t, root),
				[]*manifest.GitRepository{source},
				LocalOptions{},
			)
			assert.NoError(t, err)
			var content []byte
			if kind == "no-ref" {
				assert.Equal(t, len(artifacts), 0)
				content, err = os.ReadFile(filepath.Join(root, "apps", "cm.yaml"))
			} else {
				artifact := artifacts[source.Named()]
				assert.FatalIf(t, artifact == nil, "local source was not resolved")
				content, err = fs.ReadFile(artifact.FS, "apps/cm.yaml")
			}
			assert.NoError(t, err)
			assert.Equal(t, string(content), cm(want))
			afterHead, err := repo.Head()
			assert.NoError(t, err)
			assert.Equal(t, afterHead.Hash(), beforeHead.Hash())
			assert.Equal(t, afterHead.Name(), beforeHead.Name())
			afterStatus, err := wt.Status()
			assert.NoError(t, err)
			assert.FatalIf(
				t,
				cmp.Diff(beforeStatus, afterStatus) != "",
				"checkout status changed (-want +got):\n%s",
				cmp.Diff(beforeStatus, afterStatus),
			)
			for path, want := range before {
				got, err := os.ReadFile(filepath.Join(root, path))
				assert.NoError(t, err)
				assert.FatalIf(t, !bytes.Equal(got, want), "checkout file %s changed", path)
			}
		})
	}
}
