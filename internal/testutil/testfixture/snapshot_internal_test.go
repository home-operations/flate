package testfixture

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestFixture_DiffSnapshotsRemoteBaseAndDirtyHead(t *testing.T) {
	temp := t.TempDir()
	link := filepath.Join(temp, "link")
	assert.NoError(t, os.Symlink(temp, link))
	t.Run("symlinked-temp", func(t *testing.T) {
		t.Setenv("GOTMPDIR", link)
		dir := t.TempDir()
		assert.FatalIf(t, kustpath.RelateHost(link, dir) != kustpath.HostAncestor,
			"fixture source bypassed %q: %q", link, dir)
		plan := fixtureSource()
		s := &plan.Schema
		s.Repositories[1].Remotes = s.Repositories[0].Remotes
		s.Repositories[0], s.Repositories[1] = s.Repositories[1], s.Repositories[0]
		ref := "refs/heads/remote-only"
		s.Commits[2].Refs = []string{ref}

		fixture := PrepareGenerated(t, plan).Materialize(t)
		linkRoot := filepath.Join(filepath.Dir(dir), filepath.Base(fixture.root))
		resolvedRoot, err := filepath.EvalSymlinks(linkRoot)
		assert.NoError(t, err)
		assert.Equal(t, fixture.root, resolvedRoot)

		fixture.StartReplay(t)
		_, err = fixture.repositories["repo"].ResolveRevision(plumbing.Revision(ref))
		if !errors.Is(err, plumbing.ErrReferenceNotFound) {
			t.Fatalf("local lookup error = %v, want reference not found", err)
		}
		fixture.Edit(t, fixture.Plan.Steps[0])
		input := DiffInput{
			Entry: filepath.Join(linkRoot, "repo"), Revision: ref, BaseDir: filepath.Join(t.TempDir(), "base"),
		}
		snapshot, err := fixture.DiffSnapshots(t, &input)
		assert.NoError(t, err)
		paths, first := snapshot.Paths, snapshot.Inputs
		for side, want := range [2]string{"independent", "after"} {
			body, readErr := os.ReadFile(filepath.Join(paths[side], "value"))
			assert.NoError(t, readErr)
			assert.Equal(t, string(body), want)
		}
		assert.FatalIf(t, first[0] == "" || first[1] == "", "snapshot inputs cannot be fingerprinted")
		worktree := referenceFiles(fixture.root)
		testutil.WriteFile(t, paths[0], "value", "different base")
		changed := fixture.referenceInputs(paths, input.BaseDir, worktree)
		assert.ErrorIf(t, changed[0] == first[0], "modified base reused a reference")
		assert.Equal(t, changed[1], first[1])
		restored, err := fixture.DiffSnapshots(t, &input)
		assert.NoError(t, err)
		assert.Equal(t, restored.Inputs, first)
		body, err := os.ReadFile(filepath.Join(paths[0], "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(body), "independent")

		outside := t.TempDir()
		assert.Equal(t, fixture.referenceInputs([2]string{outside, paths[1]}, input.BaseDir, worktree), [2]string{})
		assert.Equal(t, fixture.referenceInputs([2]string{paths[0], outside}, input.BaseDir, worktree), [2]string{})
		input.Cache = outside
		external, err := fixture.DiffSnapshots(t, &input)
		assert.NoError(t, err)
		assert.Equal(t, external.Inputs, [2]string{})

		input.Cache = ""
		var granted string
		//nolint:paralleltest // The parent overrides GOTMPDIR and verifies cleanup after this subtest.
		t.Run("granted sibling", func(t *testing.T) {
			sibling, snapshotErr := fixture.DiffSnapshots(
				t,
				&DiffInput{Entry: paths[1], Revision: ref, SiblingGrants: true},
			)
			assert.NoError(t, snapshotErr)
			granted = sibling.Paths[0]
			assert.Equal(t, filepath.Dir(granted), fixture.root)
			assert.FatalIf(t, granted == paths[1], "reference overwritten by full probe")
		})
		_, err = os.Stat(granted)
		assert.FatalIf(t, !errors.Is(err, os.ErrNotExist), "grant snapshot retained after probe: %v", err)

		assert.NoError(t, os.Symlink("repo/value", filepath.Join(fixture.root, "link")))
		symlink, err := fixture.DiffSnapshots(t, &input)
		assert.NoError(t, err)
		assert.Equal(t, symlink.Inputs, [2]string{})
	})
}

func TestFixture_DiffSnapshotsRedirectedHead(t *testing.T) {
	t.Parallel()

	fixture := PrepareGenerated(t, fixtureSource()).Materialize(t)
	link := filepath.Join(t.TempDir(), "entry")
	nested := filepath.Join(fixture.Repo, "nested")
	assert.NoError(t, os.Mkdir(nested, 0o700))
	assert.NoError(t, os.Symlink(fixture.Repo, link))
	input := DiffInput{
		Entry: link, Implicit: "base", BaseDir: filepath.Join(t.TempDir(), "base"),
	}
	first, err := fixture.DiffSnapshots(t, &input)
	assert.NoError(t, err)
	assert.Equal(t, first.Paths[1], fixture.Repo)
	assert.NoError(t, os.Remove(link))
	assert.NoError(t, os.Symlink(nested, link))
	second, err := fixture.DiffSnapshots(t, &input)
	assert.NoError(t, err)
	assert.Equal(t, second.Paths[1], nested)
}
