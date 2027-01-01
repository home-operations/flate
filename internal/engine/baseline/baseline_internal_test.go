package baseline

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

// An explicit base bypasses the auto-detection ladder.
func TestAutoResolve_ExplicitBase(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	commitA := initRepoWithFile(t, dir, "a.yaml", "original")
	writeAndCommit(t, dir, "a.yaml", "updated")

	res, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    commitA.String(),
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if !strings.HasPrefix(res.Source.Metadata["baseline-selection"], "explicit base revision=") {
		t.Errorf("Source = %q, want prefix 'explicit base revision='", res.Source.Metadata["baseline-selection"])
	}
	assert.Equal(t, res.Source.LocalRoot, dir)
	assert.Equal(t, res.Source.URL, "")
	got, err := fs.ReadFile(res.BaseInput.FS, "a.yaml")
	assert.FatalIf(t, err != nil, "read materialized: %v", err)
	assert.ErrorIf(
		t,
		string(got) != "original",
		"materialized a.yaml = %q, want %q (should be commitA's tree, not HEAD's)",
		got,
		"original",
	)
}

// TestAutoResolve_SelfURLsCarryRemotes pins that Result.SelfURLs carries the
// working tree's remote URLs — the property the self-referential
// GitRepository alias relies on on the baseline side. The materialized tree
// has no .git of its own, so the caller hands these to the baseline render
// as Config.SelfURLs; without them the baseline's private self-source goes
// unresolved and the whole tree renders empty (every resource a wholesale
// addition).
func TestAutoResolve_SelfURLsCarryRemotes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	commit := initRepoWithFile(t, dir, "a.yaml", "x")
	repo, err := git.PlainOpen(dir)
	assert.FatalIf(t, err != nil, "%v", err)
	const url = "ssh://git@github.com/example/cluster.git"
	{
		_, localErr := repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{url}})
		assert.FatalIf(t, localErr != nil, "%v", localErr)
	}

	res, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    commit.String(),
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if !slices.Contains(res.SelfURLs, url) {
		t.Errorf("Result.SelfURLs = %v; want it to contain %q", res.SelfURLs, url)
	}
	// The materialized tree must NOT carry a synthetic .git anymore.
	{
		_, err := fs.Stat(res.BaseInput.FS, ".git")
		assert.ErrorIf(
			t,
			!errors.Is(err, fs.ErrNotExist),
			"materialized baseline must have no .git marker; stat err = %v",
			err,
		)
	}
}

func TestResolvePaths_AncestorLookupError(t *testing.T) {
	t.Parallel()
	for _, side := range []string{"original", "current"} {
		t.Run(side, func(t *testing.T) {
			t.Parallel()
			parent := testutil.TempDir(t)
			assert.Equal(t, os.Symlink(".git", filepath.Join(parent, ".git")), nil)
			child := filepath.Join(parent, "exported")
			assert.Equal(t, os.Mkdir(child, 0o750), nil)
			current, original := testutil.TempDir(t), child
			if side == "current" {
				current, original = original, current
			}

			result, err := ResolvePaths(t.Context(), current, original)
			assert.Equal(t, err, nil)
			assert.Equal(t, result.Source.LocalPath, current)
			assert.Equal(t, result.BaseInput.LocalPath, original)
			assert.Equal(t, len(result.SelfURLs), 0)
		})
	}
}

// TestAutoResolve_UpstreamMergeBase exercises the @{u} rung: HEAD is on
// a branch whose config points at a remote-tracking ref, and the
// merge-base resolves correctly.
func TestAutoResolve_UpstreamMergeBase(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mainCommit := initRepoWithFile(t, dir, "a.yaml", "main")
	// Set up a remote-tracking ref that points at mainCommit (simulates
	// origin/main without an actual remote). Use the actual init branch
	// name (go-git's default may be master, not main).
	repo := openHelper(t, dir)
	head, err := repo.Head()
	assert.FatalIf(t, err != nil, "%v", err)
	branchName := head.Name().Short()
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", branchName), mainCommit)
	configureBranch(t, repo, &config.Branch{
		Name: branchName, Remote: "origin", Merge: head.Name(),
	})

	// Move forward on the local branch.
	writeAndCommit(t, dir, "a.yaml", "diverged")

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if res.Source.Metadata["baseline-selection"] != "merge-base with @{u}" {
		t.Errorf("Source = %q, want 'merge-base with @{u}'", res.Source.Metadata["baseline-selection"])
	}
	got, err := fs.ReadFile(res.BaseInput.FS, "a.yaml")
	assert.FatalIf(t, err != nil, "read materialized: %v", err)
	assert.ErrorIf(
		t,
		string(got) != "main",
		"materialized = %q, want %q (should be merge-base contents)",
		got,
		"main",
	)
}

// TestAutoResolve_OriginHEAD: no @{u}, but origin/HEAD symref present.
// Verifies the second rung fires.
func TestAutoResolve_OriginHEAD(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mainCommit := initRepoWithFile(t, dir, "a.yaml", "base")
	repo := openHelper(t, dir)
	// Simulate the remote-tracking branch and origin/HEAD symref
	// pointing at it. No branch config — so @{u} is unset.
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "main"), mainCommit)
	setSymRef(t, repo, plumbing.NewRemoteHEADReferenceName("origin"),
		plumbing.NewRemoteReferenceName("origin", "main"))

	writeAndCommit(t, dir, "a.yaml", "new")

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if res.Source.Metadata["baseline-selection"] != "merge-base with origin/HEAD" {
		t.Errorf("Source = %q, want 'merge-base with origin/HEAD'", res.Source.Metadata["baseline-selection"])
	}
}

// TestAutoResolve_ExplicitBaseFallsBackToOrigin locks the CI ergonomic
// the workflow-side broke on: `--base main` on a checkout that has
// only `origin/main` (no local main ref) must resolve via the
// remote-tracking branch. actions/checkout with default
// fetch-depth=1 lands the PR branch and origin/* but no sibling
// local refs; we shouldn't force users to type `--base origin/main`.
func TestAutoResolve_ExplicitBaseFallsBackToOrigin(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mainCommit := initRepoWithFile(t, dir, "a.yaml", "base")
	repo := openHelper(t, dir)
	// Simulate the CI checkout: only the remote-tracking ref exists.
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "main"), mainCommit)
	writeAndCommit(t, dir, "a.yaml", "pr-tip")

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "main", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve(--base=main) should fall back to origin/main: %v", err)

	if got := res.BaseInput.Revision; got != mainCommit.String() {
		t.Errorf("Revision = %q, want %q", got, mainCommit.String())
	}
	if !strings.Contains(res.Source.Metadata["baseline-selection"], "via origin/main") {
		t.Errorf("Source = %q, want to mention 'via origin/main'", res.Source.Metadata["baseline-selection"])
	}
}

func TestAutoResolve_ExplicitBaseRemoteTrackingBranch(t *testing.T) {
	t.Parallel()
	for _, base := range []string{"release/v1", "origin/release/v1"} {
		t.Run(base, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			commit := initRepoWithFile(t, dir, "a.yaml", "base")
			repo := openHelper(t, dir)
			setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "release/v1"), commit)

			res, err := AutoResolve(
				t.Context(),
				Config{
					Network: networktest.New(t),
					Path:    dir,
					Base:    base,
					Cache:   cachetest.New(t, "", sourcecache.New),
				},
			)
			assert.NoError(t, err)
			assert.Equal(t, res.BaseInput.Revision, commit.String())
			assert.Equal(t, res.BaseInput.Revision, commit.String())
			got, err := fs.ReadFile(res.BaseInput.FS, "a.yaml")
			assert.NoError(t, err)
			assert.Equal(t, string(got), "base")
		})
	}
}

func TestAutoResolve_ExplicitBaseLocalBranchPrecedesOrigin(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	older := initRepoWithFile(t, dir, "a.yaml", "older")
	newer := writeAndCommit(t, dir, "a.yaml", "newer")
	repo := openHelper(t, dir)
	setRef(t, repo, plumbing.NewBranchReferenceName("release/v1"), older)
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "release/v1"), newer)

	res, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    "release/v1",
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, res.BaseInput.Revision, older.String())
	got, err := fs.ReadFile(res.BaseInput.FS, "a.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(got), "older")
}

// TestAutoResolve_ExplicitBaseNeitherLocalNorRemote: when --base
// resolves neither locally nor as origin/<base>, the error names
// both lookup attempts so the user knows what to fix.
func TestAutoResolve_ExplicitBaseNeitherLocalNorRemote(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	initRepoWithFile(t, dir, "a.yaml", "base")
	writeAndCommit(t, dir, "a.yaml", "pr-tip")

	_, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    "nonexistent",
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.FatalIf(t, err == nil, "%v", "expected error for unresolvable --base")
	assert.ErrorIf(
		t,
		!strings.Contains(err.Error(), "origin/nonexistent"),
		"error should mention the remote fallback was tried: %v",
		err,
	)
}

// TestAutoResolve_OriginMainFallback exercises the third rung: no
// @{u}, no origin/HEAD, but origin/main exists.
func TestAutoResolve_OriginMainFallback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mainCommit := initRepoWithFile(t, dir, "a.yaml", "base")
	repo := openHelper(t, dir)
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "main"), mainCommit)
	// Deliberately no origin/HEAD symref and no branch config.

	writeAndCommit(t, dir, "a.yaml", "new")

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if res.Source.Metadata["baseline-selection"] != "merge-base with origin/main" {
		t.Errorf("Source = %q, want 'merge-base with origin/main'", res.Source.Metadata["baseline-selection"])
	}
}

func TestAutoResolve_Ladder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, main, master, remoteHEAD, upstream, want string
	}{
		{name: "master only", master: "base", want: "master"},
		{name: "main and master, different tips", main: "tip", master: "base", want: "main"},
		{name: "origin/HEAD disjoint, origin/main valid", remoteHEAD: "disjoint", main: "tip", want: "main"},
		{name: "@{u} disjoint, origin/HEAD valid", upstream: "disjoint", remoteHEAD: "tip", want: "HEAD"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAutoResolveLadderCase(t, &tc)
		},
		)
	}
}

// TestAutoResolve_DetachedHEAD: HEAD is at a SHA, not a branch. The
// @{u} rung is unreachable (no branch → no config); the algorithm
// must fall through to origin/HEAD. This is the GH Actions PR case.
func TestAutoResolve_DetachedHEAD(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mainCommit := initRepoWithFile(t, dir, "a.yaml", "base")
	writeAndCommit(t, dir, "a.yaml", "pr-tip")
	repo := openHelper(t, dir)
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "main"), mainCommit)
	setSymRef(t, repo, plumbing.NewRemoteHEADReferenceName("origin"),
		plumbing.NewRemoteReferenceName("origin", "main"))
	// Detach HEAD: write a non-symbolic HEAD pointing at the current commit.
	head, err := repo.Head()
	assert.FatalIf(t, err != nil, "Head: %v", err)
	{
		localErr := repo.Storer.SetReference(plumbing.NewHashReference(plumbing.HEAD, head.Hash()))
		assert.FatalIf(t, localErr != nil, "detach HEAD: %v", localErr)
	}

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if res.Source.Metadata["baseline-selection"] != "merge-base with origin/HEAD" {
		t.Errorf(
			"Source = %q, want 'merge-base with origin/HEAD' (detached HEAD should skip @{u})",
			res.Source.Metadata["baseline-selection"],
		)
	}
}

func TestAutoResolve_NoGit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFileAt(t, filepath.Join(dir, "f.yaml"), "x")
	_, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.ErrorIf(
		t,
		!errors.Is(err, manifest.ErrInput) || !strings.Contains(err.Error(), "not inside a git working tree"),
		"error %q: should explain why and suggest a base input or base revision",
		err,
	)
	assert.Equal(t, os.Symlink(".git", filepath.Join(dir, ".git")), nil)
	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrInput) && errors.Is(err, manifest.ErrFlux), true)
	assert.Equal(t, res == nil, true)
}

func TestAutoResolve_Shallow(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	commit := initRepoWithFile(t, dir, "a.yaml", "x")
	{
		err := os.WriteFile(filepath.Join(dir, ".git", "shallow"), []byte(commit.String()+"\n"), 0o600)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	_, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.FatalIf(t, err == nil, "%v", "expected shallow error")
	assert.Equal(t, strings.Contains(err.Error(), "input error:"), false)
	assert.ErrorIf(t, !strings.Contains(err.Error(), "shallow"), "error %q should mention shallow", err)
	assert.ErrorIf(
		t,
		!strings.Contains(err.Error(), "fetch complete repository history"),
		"error %q should suggest fetch complete repository history fix",
		err,
	)
}

func TestAutoResolve_NoUpstream(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	initRepoWithFile(t, dir, "a.yaml", "x")
	_, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.FatalIf(t, err == nil, "%v", "expected no-upstream error")
	assert.Equal(t, strings.Contains(err.Error(), "input error:"), false)
	assert.ErrorIf(
		t,
		strings.Contains(err.Error(), "shallow"),
		"error %q should not mention shallow on non-shallow repo",
		err,
	)
	assert.ErrorIf(t, !strings.Contains(err.Error(), "base revision"), "error %q should suggest a base revision", err)
}

// TestAutoResolve_PathOutsideRepo: --path resolves outside the .git
// ancestor → refuse early with a clear suggestion.
func TestAutoResolve_PathOutsideRepo(t *testing.T) {
	t.Parallel()
	outerDir := t.TempDir()
	repoDir := filepath.Join(outerDir, "repo")
	{
		err := os.Mkdir(repoDir, 0o750)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	initRepoWithFile(t, repoDir, "a.yaml", "x")
	// A sibling directory has no containing checkout.
	sibling := filepath.Join(outerDir, "sibling")
	{
		err := os.Mkdir(sibling, 0o750)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	_, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: sibling, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err == nil, "%v", "expected error for path outside repo")
}

func TestAutoResolve_PathOrigMappedToSubdir(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	commit := initRepoWithFile(t, dir, "kubernetes/flux/cluster/cluster.yaml", "x")
	cluster := filepath.Join(dir, "kubernetes", "flux", "cluster")
	link := filepath.Join(t.TempDir(), "cluster")
	assert.NoError(t, os.Symlink(cluster, link))
	result, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    link,
			Base:    commit.String(),
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	if result.Source.LocalPath != dir || result.BaseInput.LocalRoot != dir {
		t.Fatalf("coordinates: %#v %#v", result.Source, result.BaseInput)
	}
	assert.Equal(t, result.ScanPath, cluster)
	assert.Equal(t, result.BaseScanPath, filepath.Join(result.BaseInput.LocalPath, "kubernetes", "flux", "cluster"))
	assert.Equal(t, result.BaseInput.FS.(*gittree.FS).Location(), result.Source.FS.(*gittree.FS).Location())
	{
		data, err := fs.ReadFile(
			result.BaseInput.FS,
			"kubernetes/flux/cluster/cluster.yaml",
		)
		assert.FatalIf(t, err != nil ||
			string(data) != "x", "baseline file: %q %v", data, err)
	}
}

// TestAutoResolve_NoGitMarker confirms the materialized baseline is pure
// files — no synthetic .git. The repo root + remotes are surfaced via
// Result (TempDir / SelfURLs) and threaded explicitly, so the marker the
// old repo-root "widen" heuristic needed is gone.
func TestAutoResolve_NoGitMarker(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	initRepoWithFile(t, dir, "a.yaml", "x")
	commit := writeAndCommit(t, dir, "a.yaml", "y")
	res, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    commit.String(),
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	// The materialized file is present...
	{
		_, err := fs.Stat(res.BaseInput.FS, "a.yaml")
		assert.ErrorIf(t, err != nil, "expected materialized file in TempDir: %v", err)
	}
	// ...but no synthetic .git marker.
	{
		_, err := fs.Stat(res.BaseInput.FS, ".git")
		assert.ErrorIf(
			t,
			!errors.Is(err, fs.ErrNotExist),
			"materialized baseline must have no .git marker; stat err = %v",
			err,
		)
	}
}

func TestAutoResolve_PreservesExecutableBit(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	r := testutil.GitInit(t, dir)
	script := filepath.Join(dir, "run.sh")
	{
		err := os.WriteFile(script, []byte("#!/bin/sh\necho hi\n"), 0o755)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	commit := testutil.GitCommitAll(t, r, "init", &git.CommitOptions{
		Author: &object.Signature{Name: "t", Email: "t@example", When: time.Unix(0, 0)},
	})
	res, err := AutoResolve(
		t.Context(),
		Config{
			Network: networktest.New(t),
			Path:    dir,
			Base:    commit.String(),
			Cache:   cachetest.New(t, "", sourcecache.New),
		},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	info, err := fs.Stat(res.BaseInput.FS, "run.sh")
	assert.FatalIf(t, err != nil, "stat materialized run.sh: %v", err)
	if info.Mode().Perm()&0o100 == 0 {
		t.Errorf("exec bit lost in materialization: mode = %v", info.Mode().Perm())
	}
}

// Linked metadata must open through the common directory.
func TestAutoResolve_LinkedWorktree(t *testing.T) {
	t.Parallel()
	mainDir := t.TempDir()
	baseCommit := initRepoWithFile(t, mainDir, "a.yaml", "base")
	repo := openHelper(t, mainDir)
	const remoteURL = "https://example.invalid/upstream.git"
	_, err := repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{remoteURL}})
	assert.Equal(t, err, nil)
	setRef(t, repo, plumbing.NewRemoteReferenceName("origin", "main"), baseCommit)
	headCommit := writeAndCommit(t, mainDir, "a.yaml", "new")
	setRef(t, repo, plumbing.NewBranchReferenceName("feature"), headCommit)

	wtDir := linkedWorktree(t, mainDir, "wt", plumbing.NewBranchReferenceName("feature"))

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: wtDir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve in linked worktree: %v", err)

	assert.Diff(t, res.SelfURLs, []string{remoteURL})
	if res.Source.Metadata["baseline-selection"] != "merge-base with origin/main" {
		t.Errorf("Source = %q, want 'merge-base with origin/main'", res.Source.Metadata["baseline-selection"])
	}
	got, err := fs.ReadFile(res.BaseInput.FS, "a.yaml")
	assert.FatalIf(t, err != nil, "read materialized: %v", err)
	assert.ErrorIf(t, string(got) != "base", "materialized a.yaml = %q, want %q (the baseline tree)", got, "base")
}

// TestAutoResolve_ShallowLinkedWorktree: the shallow marker lives in the
// common dir, so a worktree that exhausts the ladder must still get the
// fetch-depth guidance rather than the "no upstream" advice.
func TestAutoResolve_ShallowLinkedWorktree(t *testing.T) {
	t.Parallel()
	mainDir := t.TempDir()
	commit := initRepoWithFile(t, mainDir, "a.yaml", "x")
	repo := openHelper(t, mainDir)
	setRef(t, repo, plumbing.NewBranchReferenceName("feature"), commit)
	{
		err := os.WriteFile(filepath.Join(mainDir, ".git", "shallow"), []byte(commit.String()+"\n"), 0o600)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	wtDir := linkedWorktree(t, mainDir, "wt", plumbing.NewBranchReferenceName("feature"))

	_, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: wtDir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
	assert.FatalIf(t, err == nil, "%v", "expected shallow error")
	assert.ErrorIf(
		t,
		!strings.Contains(err.Error(), "fetch complete repository history"),
		"error %q should suggest fetch complete repository history",
		err,
	)
}

func initRepoWithFile(t *testing.T, dir, path, content string) plumbing.Hash {
	t.Helper()
	r := testutil.GitInit(t, dir)
	testutil.WriteFileAt(t, filepath.Join(dir, path), content)
	return testutil.GitCommitAll(t, r, "init", &git.CommitOptions{
		Author: &object.Signature{Name: "t", Email: "t@example", When: time.Unix(0, 0)},
	})
}

func writeAndCommit(t *testing.T, dir, path, content string) plumbing.Hash {
	t.Helper()
	testutil.WriteFileAt(t, filepath.Join(dir, path), content)
	r := openHelper(t, dir)
	return testutil.GitCommitAll(t, r, "update", &git.CommitOptions{
		Author: &object.Signature{Name: "t", Email: "t@example", When: time.Unix(0, 0)},
	})
}

func openHelper(t *testing.T, dir string) *git.Repository {
	t.Helper()
	r, err := git.PlainOpen(dir)
	assert.FatalIf(t, err != nil, "%v", err)
	return r
}

func setRef(t *testing.T, repo *git.Repository, name plumbing.ReferenceName, hash plumbing.Hash) {
	t.Helper()
	{
		err := repo.Storer.SetReference(plumbing.NewHashReference(name, hash))
		assert.FatalIf(t, err != nil, "%v", err)
	}
}

func setSymRef(t *testing.T, repo *git.Repository, name, target plumbing.ReferenceName) {
	t.Helper()
	{
		err := repo.Storer.SetReference(plumbing.NewSymbolicReference(name, target))
		assert.FatalIf(t, err != nil, "%v", err)
	}
}

func configureBranch(t *testing.T, repo *git.Repository, branch *config.Branch) {
	t.Helper()
	cfg, err := repo.Config()
	assert.FatalIf(t, err != nil, "%v", err)
	if cfg.Branches == nil {
		cfg.Branches = map[string]*config.Branch{}
	}
	cfg.Branches[branch.Name] = branch
	{
		err := repo.SetConfig(cfg)
		assert.FatalIf(t, err != nil, "%v", err)
	}
}

// linkedWorktree builds the layout `git worktree add -b` produces and
// returns the worktree root.
func linkedWorktree(t *testing.T, mainDir, name string, branch plumbing.ReferenceName) string {
	t.Helper()
	wtDir := filepath.Join(t.TempDir(), name)
	{
		err := os.MkdirAll(wtDir, 0o750)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	gitDir := filepath.Join(mainDir, ".git", "worktrees", name)
	{
		err := os.MkdirAll(gitDir, 0o750)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	files := map[string]string{
		filepath.Join(wtDir, ".git"):       "gitdir: " + gitDir + "\n",
		filepath.Join(gitDir, "gitdir"):    filepath.Join(wtDir, ".git") + "\n",
		filepath.Join(gitDir, "commondir"): "../..\n",
		filepath.Join(gitDir, "HEAD"):      "ref: " + branch.String() + "\n",
	}
	for path, content := range files {
		{
			err := os.WriteFile(path, []byte(content), 0o600)
			assert.FatalIf(t, err != nil, "%v", err)
		}
	}
	return wtDir
}

func testAutoResolveLadderCase(t *testing.T, testCaseInput *struct {
	name string

	main       string
	master     string
	remoteHEAD string
	upstream   string
	want       string
},
) {
	t.Helper()

	dir := t.TempDir()
	base := initRepoWithFile(t, dir, "a.yaml", "base")
	tip := writeAndCommit(t, dir, "a.yaml", "tip")
	repo := openHelper(t, dir)
	disjoint, err := repo.CommitObject(base)
	assert.FatalIf(t, err != nil, "%v", err)
	disjoint.Message = "disjoint root"
	encoded := repo.Storer.NewEncodedObject()
	{
		localErr := disjoint.Encode(encoded)
		assert.FatalIf(t, localErr != nil, "%v", localErr)
	}
	disjointHash, err := repo.Storer.SetEncodedObject(encoded)
	assert.FatalIf(t, err != nil, "%v", err)
	hashes := map[string]plumbing.Hash{"base": base, "tip": tip, "disjoint": disjointHash}
	for _, ref := range []struct{ name, commit string }{
		{"main", testCaseInput.main}, {"master", testCaseInput.master}, {"HEAD", testCaseInput.remoteHEAD}, {"upstream", testCaseInput.upstream},
	} {
		if ref.commit != "" {
			setRef(t, repo, plumbing.NewRemoteReferenceName("origin", ref.name), hashes[ref.commit])
		}
	}
	if testCaseInput.upstream != "" {
		head, localErr := repo.Head()
		assert.FatalIf(t, localErr != nil, "%v", localErr)
		configureBranch(t, repo, &config.Branch{
			Name: head.Name().Short(), Remote: "origin", Merge: plumbing.NewBranchReferenceName("upstream"),
		})
	}

	res, err := AutoResolve(
		t.Context(),
		Config{Network: networktest.New(t), Path: dir, Base: "", Cache: cachetest.New(t, "", sourcecache.New)},
	)
	assert.FatalIf(t, err != nil, "AutoResolve: %v", err)

	if want := "merge-base with origin/" + testCaseInput.want; res.Source.Metadata["baseline-selection"] != want {
		t.Errorf("Source = %q, want %q", res.Source.Metadata["baseline-selection"], want)
	}
}
