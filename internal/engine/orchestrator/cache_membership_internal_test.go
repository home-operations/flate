package orchestrator

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/engine/baseline"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPrepareTreeInputs_UsesActualCacheDirectory(t *testing.T) {
	t.Parallel()
	for _, backing := range []string{"disk", "symlink", "memory", "plain-filesystem"} {
		t.Run(backing, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			for _, name := range []string{".active/payload", ".configured/kept", ".hidden/kept"} {
				testutil.WriteFile(t, root, name, name)
			}
			directory := filepath.Join(root, ".active")
			switch backing {
			case "symlink":
				link := filepath.Join(t.TempDir(), "owner")
				assert.NoError(t, os.Symlink(directory, link))
				directory = link
			case "memory":
				directory = ""
			}
			owner := cachetest.New(t, directory, sourcecache.New)
			input, _, err := baseline.Directories{}.Admit(t.Context(), root, root, manifest.WorkScope{})
			assert.NoError(t, err)
			if backing == "plain-filesystem" {
				input.FS = os.DirFS(root)
			}
			trees := []Tree{
				{Input: input, BaseInput: input},
				{Input: input, BaseInput: input},
			}
			err = prepareTreeInputs(t.Context(), trees, &Config{
				Cache: owner, CacheDir: filepath.Join(root, ".configured"),
			})
			assert.NoError(t, err)
			assert.Equal(t, trees[0].Input, trees[1].Input)
			assert.Equal(t, trees[0].Input, trees[0].BaseInput)
			selected, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash, gittree.ViewOptions{
				Mode: gittree.Source, Current: trees[0].Input.FS,
			})
			assert.NoError(t, err)
			_, err = fs.ReadFile(selected, ".active/payload")
			assert.Equal(t, os.IsNotExist(err), backing != "memory")
			for _, name := range []string{".configured/kept", ".hidden/kept"} {
				data, readErr := fs.ReadFile(selected, name)
				assert.NoError(t, readErr)
				assert.Equal(t, string(data), name)
			}
			data, err := fs.ReadFile(input.FS, ".active/payload")
			assert.NoError(t, err)
			assert.Equal(t, string(data), ".active/payload")
		})
	}
}

func TestPrepareTreeInputs_SharesCheckoutAcrossScans(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.GitInit(t, root)
	testutil.WriteFile(t, root, "one/input.yaml", "first")
	testutil.WriteFile(t, root, "two/input.yaml", "second")
	alias := filepath.Join(t.TempDir(), "alias")
	assert.NoError(t, os.Symlink(root, alias))
	trees := []Tree{
		{ID: manifest.TreeID{Cluster: "first", Side: manifest.TreeHead}, Path: filepath.Join(root, "one")},
		{
			ID:       manifest.TreeID{Cluster: "second", Side: manifest.TreeHead},
			Path:     filepath.Join(alias, "two"),
			RepoRoot: alias,
		},
	}
	err := prepareTreeInputs(t.Context(), trees, &Config{
		Cache: cachetest.New(t, "", sourcecache.New), RecordWork: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, trees[0].Input, trees[1].Input)
	assert.Equal(t, trees[0].Path, filepath.Join(trees[0].RepoRoot, "one"))
	assert.Equal(t, trees[1].Path, filepath.Join(trees[1].RepoRoot, "two"))
	for i, want := range []uint64{1, 0} {
		work := trees[i].work.Scope().Snapshot(0)
		counts := workCounts(work, manifest.NamedResource{}, manifest.WorkAcquisition)
		assert.Equal(t, counts.LocalAcquisitions, want)
	}
	admitted := baseline.Directories{trees[0].RepoRoot: trees[0].Input}
	missing := Tree{Path: filepath.Join(root, "missing"), RepoRoot: root}
	assert.Equal(t, errors.Is(missing.prepareInput(t.Context(), admitted), fs.ErrNotExist), true)
	outside := Tree{Path: t.TempDir(), RepoRoot: root}
	assert.Equal(t, errors.Is(outside.prepareInput(t.Context(), admitted), manifest.ErrInput), true)
}
