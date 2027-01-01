package gittree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/go-git/go-billy/v6/memfs"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	objectcache "github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/storer"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"github.com/go-git/go-git/v6/storage/memory"
	"github.com/go-git/go-git/v6/utils/merkletrie"
	merklefs "github.com/go-git/go-git/v6/utils/merkletrie/filesystem"
	merkleindex "github.com/go-git/go-git/v6/utils/merkletrie/index"
	"github.com/go-git/go-git/v6/utils/merkletrie/noder"

	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestDirectory_IndexedSiblingLookups(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.GitInit(t, root)
	const siblings = 128
	for i := range siblings {
		testutil.WriteFile(t, root, fmt.Sprintf("sibling-%03d/.gitignore", i), "ignored\n")
	}
	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	var names int
	backing := &membershipCountingFS{
		Filesystem: newMembershipRoot(t, root), reads: make(map[string]int), names: &names,
		directoryChecks: make(map[string]int),
	}
	directory, err := openDirectory(t.Context(), location, backing, nil)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, directory.Close()) }()
	indexed := names
	for range 2 {
		for _, prefix := range []string{"", "./", string(filepath.Separator)} {
			for i := range siblings {
				name := prefix + fmt.Sprintf("sibling-%03d/.gitignore", i)
				file, openErr := directory.observed.Open(name)
				assert.NoError(t, openErr)
				assert.NoError(t, file.Close())
				_, statErr := directory.observed.Lstat(name)
				assert.NoError(t, statErr)
			}
		}
	}
	assert.Equal(t, indexed > siblings, true)
	assert.Equal(t, names, indexed)
	assert.Equal(t, len(backing.reads), siblings+1)
	for _, reads := range backing.reads {
		assert.Equal(t, reads, 1)
	}
	assert.Equal(t, backing.lstats, 0)
	assert.Equal(t, backing.payloadOpens, 0)
	worktree, err := directory.Worktree(directory.Artifact().FS.(*FS))
	assert.NoError(t, err)
	checks := backing.directoryChecks["sibling-000"]
	fileChecks := backing.directoryChecks[filepath.Join("sibling-000", ".gitignore")]
	_, err = worktree.Filesystem().ReadDir("sibling-000")
	assert.NoError(t, err)
	assert.Equal(t, backing.directoryChecks["sibling-000"], checks)
	assert.Equal(t, backing.directoryChecks[filepath.Join("sibling-000", ".gitignore")], fileChecks)
}

func TestDirectory_SharedCaptureAndBaseline(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	for _, name := range []string{"nested/tracked", "tracked.ignored", "removed", "pruned/tracked"} {
		testutil.WriteFile(t, root, name, "before")
	}
	testutil.GitCommitAll(t, repo, "fixture", &git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}})
	index, err := repo.Storer.Index()
	assert.NoError(t, err)
	testutil.WriteFile(t, root, "nested/tracked", "after with a different size")
	testutil.WriteFile(t, root, "tracked.ignored", "changed tracked match")
	assert.NoError(t, os.Remove(filepath.Join(root, "removed")))
	testutil.WriteFile(t, root, ".gitignore", "*.ignored\npruned/\n")
	testutil.WriteFile(t, root, ".git/info/exclude", "info-only\n")
	for _, name := range []string{"noise.ignored", "pruned/deep/noise", "info-only", "nested/added"} {
		testutil.WriteFile(t, root, name, "untracked")
	}
	assert.NoError(t, os.Mkdir(filepath.Join(root, "empty"), 0o755))
	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	backing := &membershipCountingFS{
		Filesystem: newMembershipRoot(t, root), reads: make(map[string]int), directoryChecks: make(map[string]int),
	}
	directory, err := openDirectory(t.Context(), location, backing, nil)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, directory.Close()) }()
	assert.Equal(t, backing.payloadOpens, 0)
	assert.Equal(t, backing.lstats, 0)
	worktree, err := directory.Worktree(directory.Artifact().FS.(*FS))
	assert.NoError(t, err)
	changes, err := merkletrie.DiffTreeContext(t.Context(), merkleindex.NewRootNode(index),
		merklefs.NewRootNodeWithOptions(worktree.Filesystem(), nil, merklefs.Options{Index: index}),
		func(a, b noder.Hasher) bool {
			var unknown [24]byte
			left, right := a.Hash(), b.Hash()
			return !bytes.Equal(left, unknown[:]) && !bytes.Equal(right, unknown[:]) && bytes.Equal(left, right)
		})
	assert.NoError(t, err)
	got := make(map[string]merkletrie.Action)
	for _, change := range changes {
		action, actionErr := change.Action()
		assert.NoError(t, actionErr)
		name := change.To.String()
		if name == "" {
			name = change.From.String()
		}
		got[name] = action
	}
	assert.Diff(t, got, map[string]merkletrie.Action{
		".gitignore": merkletrie.Insert, "nested/added": merkletrie.Insert,
		"nested/tracked": merkletrie.Modify, "tracked.ignored": merkletrie.Modify, "removed": merkletrie.Delete,
	})
	assert.Diff(t, backing.reads, map[string]int{
		".": 1, "empty": 1, "nested": 1, "pruned": 1, filepath.Join("pruned", "deep"): 1,
	})
	assert.Equal(t, backing.payloadOpens > 0, true)
	assert.Equal(t, backing.lstats, 1)
	checks := backing.directoryChecks["nested"]
	uncached, err := directory.Worktree(directory.Artifact().FS.(*FS))
	assert.NoError(t, err)
	_, err = uncached.Filesystem().Lstat("nested/tracked")
	assert.NoError(t, err)
	// Uncached access MUST admit its leading directory before the file.
	assert.Equal(t, backing.directoryChecks["nested"], checks+1)
	rawNested, err := directory.observed.ReadDir("nested")
	assert.NoError(t, err)
	selectedNested, err := worktree.Filesystem().ReadDir("nested")
	assert.NoError(t, err)
	assert.Equal(t, &selectedNested[0], &rawNested[0])
	raw, err := directory.observed.ReadDir(".")
	assert.NoError(t, err)
	foundGit := false
	for _, entry := range raw {
		foundGit = foundGit || entry.Name() == ".git"
	}
	assert.Equal(t, foundGit, true)
}

func TestDirectory_NestedContentRoot(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	repo := testutil.GitInit(t, root)
	testutil.WriteFile(t, root, "content/deep/tracked.ignored", "tracked")
	testutil.GitCommitAll(t, repo, "fixture", &git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}})
	testutil.WriteFile(t, root, ".gitignore", "*.ignored\n")
	for _, name := range []string{"outside.ignored", "outside", "content/deep/noise.ignored", "content/cache/data", "content/deep/kept"} {
		testutil.WriteFile(t, root, name, name)
	}
	content := filepath.Join(root, "content")
	location, err := gitrepo.Locate(t.Context(), content, content)
	assert.NoError(t, err)
	directory, err := OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, directory.Close()) }()
	artifact := ExcludeDirectory(directory.Artifact(), filepath.Join(content, "cache"))
	input := artifact.FS.(*FS)
	assert.Diff(t, input.membership.ignored, map[string]struct{}{"deep/noise.ignored": {}})
	worktree, err := directory.Worktree(input)
	assert.NoError(t, err)
	for _, name := range []string{"content/deep/noise.ignored", "content/cache", "content/cache/data"} {
		_, statErr := worktree.Filesystem().Lstat(name)
		assert.Equal(t, errors.Is(statErr, fs.ErrNotExist), true)
	}
	for _, name := range []string{"outside", "outside.ignored", "content/deep/tracked.ignored", "content/deep/kept"} {
		_, statErr := worktree.Filesystem().Lstat(name)
		assert.NoError(t, statErr)
	}
	scoped, err := worktree.Filesystem().Chroot("content")
	assert.NoError(t, err)
	for _, name := range []string{"deep/noise.ignored", "cache/data"} {
		_, statErr := scoped.Lstat(name)
		assert.Equal(t, errors.Is(statErr, fs.ErrNotExist), true)
	}
	file, err := scoped.Open("deep/tracked.ignored")
	assert.NoError(t, err)
	assert.NoError(t, file.Close())
	entries, err := scoped.ReadDir("/")
	assert.NoError(t, err)
	assert.Equal(t, len(entries), 1)
	assert.Equal(t, entries[0].Name(), "deep")
}

func TestDirectory_IndependentWorktrees(t *testing.T) {
	t.Parallel()
	root := testutil.TempDir(t)
	testutil.GitInit(t, root)
	testutil.WriteFile(t, root, ".gitignore", "*.ignored\n")
	for _, name := range []string{"noise.ignored", "nested/kept", "nested/noise.ignored", "pruned/kept"} {
		testutil.WriteFile(t, root, name, name)
	}
	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	for _, tt := range []struct {
		name  string
		order []int
	}{
		{name: "unfiltered first", order: []int{0, 1}},
		{name: "admitted first", order: []int{1, 0}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			directory, err := OpenDirectory(t.Context(), location)
			assert.NoError(t, err)
			defer func() { assert.NoError(t, directory.Close()) }()
			views := []struct {
				current *FS
				root    []string
				nested  []string
				err     error
			}{
				{
					current: newLocal(root, false, &localPolicy{}),
					root:    []string{".gitignore", "nested", "noise.ignored", "pruned"},
					nested:  []string{"kept", "noise.ignored"},
				},
				{
					current: ExcludeDirectory(directory.Artifact(), filepath.Join(root, "pruned")).FS.(*FS),
					root:    []string{".gitignore", "nested"}, nested: []string{"kept"}, err: fs.ErrNotExist,
				},
			}
			for _, index := range tt.order {
				view := views[index]
				worktree, worktreeErr := directory.Worktree(view.current)
				assert.NoError(t, worktreeErr)
				for _, listing := range []struct {
					name string
					want []string
				}{{".", view.root}, {"nested", view.nested}} {
					entries, readErr := worktree.Filesystem().ReadDir(listing.name)
					assert.NoError(t, readErr)
					names := make([]string, len(entries))
					for i, entry := range entries {
						names[i] = entry.Name()
					}
					assert.Diff(t, names, listing.want)
				}
				for _, name := range []string{"noise.ignored", "nested/noise.ignored", "pruned"} {
					_, statErr := worktree.Filesystem().Lstat(name)
					assert.Equal(t, errors.Is(statErr, view.err), true)
				}
				_, err = worktree.Filesystem().ReadDir("pruned")
				assert.Equal(t, errors.Is(err, view.err), true)
			}
		})
	}
}

func TestDirectory_ClosedObservation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.GitInit(t, dir)
	testutil.WriteFile(t, dir, "nested/deep/file", "before")
	assert.NoError(t, os.Symlink("file", filepath.Join(dir, "nested", "deep", "link")))
	assert.NoError(t, os.Symlink("nested", filepath.Join(dir, "alias")))
	location, err := gitrepo.Locate(t.Context(), dir, dir)
	assert.NoError(t, err)
	directory, err := OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	artifact := directory.Artifact()
	observed, err := directory.Worktree(artifact.FS.(*FS))
	assert.NoError(t, err)
	for _, name := range []string{"", "/"} {
		_, readErr := observed.Filesystem().ReadDir(name)
		assert.NoError(t, readErr)
	}
	scoped, err := observed.Filesystem().Chroot("nested")
	assert.NoError(t, err)
	_, err = scoped.Lstat("../alias/deep/file")
	assert.Equal(t, errors.Is(err, fs.ErrInvalid), true)
	info, err := scoped.Lstat("deep/link")
	assert.NoError(t, err)
	assert.Equal(t, info.Mode()&fs.ModeSymlink != 0, true)
	_, err = observed.Filesystem().ReadDir("alias")
	assert.NoError(t, err)
	_, err = observed.Filesystem().Lstat("alias/deep/file")
	assert.FatalIf(t, err == nil, "%s", "go-git accepted a leading symlink")
	_, err = scoped.ReadDir("deep")
	assert.NoError(t, err)
	_, err = scoped.Lstat("deep/file")
	assert.NoError(t, err)
	file, err := scoped.OpenFile("deep/file", os.O_RDONLY, 0)
	assert.NoError(t, err)
	assert.NoError(t, file.Close())
	assert.NoError(t, directory.Close())
	_, err = directory.Worktree(artifact.FS.(*FS))
	assert.Equal(t, errors.Is(err, fs.ErrClosed), true)
	for _, name := range []string{"deep", "unread"} {
		_, err = scoped.ReadDir(name)
		assert.FatalIf(t, !errors.Is(err, os.ErrClosed), "closed observation remains readable: %v", err)
		_, err = scoped.Lstat(name)
		assert.Equal(t, errors.Is(err, os.ErrClosed), true)
		_, err = scoped.Open(name)
		assert.Equal(t, errors.Is(err, os.ErrClosed), true)
		_, err = scoped.OpenFile(name, os.O_RDONLY, 0)
		assert.Equal(t, errors.Is(err, os.ErrClosed), true)
		_, err = scoped.Readlink(name)
		assert.Equal(t, errors.Is(err, os.ErrClosed), true)
		_, err = scoped.Stat(name)
		assert.Equal(t, errors.Is(err, os.ErrClosed), true)
	}
	_, err = observed.Filesystem().Chroot("nested")
	assert.Equal(t, errors.Is(err, os.ErrClosed), true)
	assert.Equal(t, directory.observed.directories == nil, true)
	assert.Equal(t, directory.observed.ctx == nil, true)
	data, err := fs.ReadFile(artifact.FS, "nested/deep/file")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "before")
}

func TestDirectory_AdmissionErrors(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"lookup", "content root", "repository root"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.GitInit(t, root)
			location, err := gitrepo.Locate(t.Context(), root, root)
			assert.NoError(t, err)
			want := &fs.PathError{Op: "lookup", Path: root, Err: fs.ErrPermission}
			operation := "admit directory "
			switch failure {
			case "lookup":
				location.LookupErr = want
			case "content root":
				location.ContentRoot = filepath.Join(root, "missing")
				want = &fs.PathError{Op: "stat", Path: location.ContentRoot, Err: fs.ErrNotExist}
			case "repository root":
				location.RepositoryRoot = filepath.Join(root, "missing")
				operation = "open repository root "
				want = &fs.PathError{Op: "open", Path: location.RepositoryRoot, Err: fs.ErrNotExist}
			}
			_, err = OpenDirectory(t.Context(), location)
			assert.Equal(t, errors.Is(err, want.Err), true)
			assert.Equal(t, strings.HasPrefix(err.Error(), operation), true)
			got, ok := errors.AsType[*fs.PathError](err)
			assert.FatalIf(t, !ok, "directory admission error = %v", err)
			assert.Equal(t, got.Op, want.Op)
			assert.Equal(t, got.Path, want.Path)
			assert.Equal(t, errors.Is(got.Err, want.Err), true)
		})
	}
}

func TestDirectory_WorktreeError(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.GitInit(t, root)
	location, err := gitrepo.Locate(t.Context(), root, root)
	assert.NoError(t, err)
	directory, err := OpenDirectory(t.Context(), location)
	assert.NoError(t, err)
	defer func() { assert.NoError(t, directory.Close()) }()
	location.Repository.Storer = memory.NewStorage()
	_, err = directory.Worktree(directory.Artifact().FS.(*FS))
	assert.Equal(t, errors.Is(err, git.ErrRepositoryNotExists), true)
	assert.Equal(t, strings.HasPrefix(err.Error(), "open admitted repository:"), true)
}

func TestNew_SparseSourceDirectory(t *testing.T) {
	t.Parallel()
	t.Run("prepares selected blobs and policy", func(t *testing.T) {
		t.Parallel()
		testNewSparseSourceDirectory(t)
	})
	t.Run("probe errors", func(t *testing.T) {
		t.Parallel()
		testSparseSourceDirectoryProbeErrors(t)
	})
	for _, tc := range []struct {
		name, requested, component string
		err                        error
	}{
		{"missing directory", "nested/missing/child", "nested/missing", fs.ErrNotExist},
		{"intermediate file", "nested/app/keep.yaml/child", "nested/app/keep.yaml", syscall.ENOTDIR},
		{"intermediate symlink", "nested/link/child", "nested/link", syscall.ENOTDIR},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, storage, hash := sparseDirectoryObjects(t)
			calls := 0
			_, _, err := New(t.Context(), storage.Filesystem(), hash, ViewOptions{
				Mode: Source, Directory: tc.requested, Sparse: []string{"./app"}, CheckObjects: true,
				PrepareBlobs: func(context.Context, []plumbing.Hash) error {
					calls++
					return nil
				},
			})
			_, directoryError := errors.AsType[*SourceDirectoryError](err)
			assert.Equal(t, directoryError, true)
			pathError, ok := errors.AsType[*fs.PathError](err)
			assert.FatalIf(t, !ok, "directory error for %q: %v", tc.requested, err)
			assert.Equal(t, pathError.Path, tc.component)
			assert.Equal(t, errors.Is(err, tc.err), true)
			assert.Equal(t, calls, 0)
		})
	}
}

func testNewSparseSourceDirectory(t *testing.T) {
	t.Helper()
	repo, storage, hash := sparseDirectoryObjects(t)
	commit, err := repo.CommitObject(hash)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	want := make([]plumbing.Hash, 0, 3)
	for _, name := range []string{"nested/app/keep.yaml", "nested/.sourceignore", "nested/other/.sourceignore"} {
		node, findErr := tree.FindEntry(name)
		assert.NoError(t, findErr)
		want = append(want, node.Hash)
	}
	plumbing.HashesSort(want)
	opts := ViewOptions{
		Mode: Source, Directory: "nested", Sparse: []string{"./app"}, CheckObjects: true,
	}
	_, _, err = New(t.Context(), storage.Filesystem(), hash, opts)
	assert.Equal(t, errors.Is(err, ErrPrepareBlobs), true)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)

	calls := 0
	opts.PrepareBlobs = func(_ context.Context, hashes []plumbing.Hash) error {
		calls++
		assert.Diff(t, hashes, want)
		return nil
	}
	_, _, err = New(t.Context(), storage.Filesystem(), hash, opts)
	assert.Equal(t, calls, 1)
	assert.Equal(t, errors.Is(err, ErrPrepareBlobs), true)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)

	calls = 0
	opts.PrepareBlobs = func(_ context.Context, hashes []plumbing.Hash) error {
		calls++
		assert.Diff(t, hashes, want)
		for _, wanted := range hashes {
			blob, readErr := repo.Storer.EncodedObject(plumbing.BlobObject, wanted)
			assert.NoError(t, readErr)
			_, writeErr := storage.SetEncodedObject(blob)
			assert.NoError(t, writeErr)
		}
		return nil
	}
	view, key, err := New(t.Context(), storage.Filesystem(), hash, opts)
	assert.NoError(t, err)
	assert.Equal(t, calls, 1)
	assert.Diff(t, view.PolicyEvidence(), any([]struct {
		Path string
		Data []byte
	}{{".sourceignore", []byte("omit.yaml\n")}, {"other/.sourceignore", []byte("# nested policy\n")}}))
	data, err := fs.ReadFile(view, "app/keep.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "selected payload")
	_, err = fs.Stat(view, "other/skip.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)

	opts.PrepareBlobs = func(context.Context, []plumbing.Hash) error {
		t.Fatal("selected blobs are present")
		return nil
	}
	_, _, err = New(t.Context(), storage.Filesystem(), hash, opts)
	assert.NoError(t, err)

	opts.PrepareBlobs = nil
	unprepared, unpreparedKey, err := New(t.Context(), storage.Filesystem(), hash, opts)
	assert.NoError(t, err)
	assert.Equal(t, unpreparedKey, key)
	assert.Diff(t, unprepared.PolicyEvidence(), view.PolicyEvidence())
	data, err = fs.ReadFile(unprepared, "app/keep.yaml")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "selected payload")

	opts.Directory = "nested/other"
	_, otherKey, err := New(t.Context(), storage.Filesystem(), hash, opts)
	assert.NoError(t, err)
	assert.FatalIf(t, unpreparedKey == "" || otherKey == "" || unpreparedKey == otherKey,
		"source directory keys = %q, %q", unpreparedKey, otherKey)
}

type directoryProbeStorer struct {
	storer.EncodedObjectStorer

	has func(plumbing.Hash) error
}

func (s *directoryProbeStorer) HasEncodedObject(hash plumbing.Hash) error { return s.has(hash) }

func testSparseSourceDirectoryProbeErrors(t *testing.T) {
	t.Helper()
	fetchErr := errors.New("blob fetch failed")
	lookupErr := errors.New("blob lookup failed")
	for _, tc := range []struct {
		name       string
		lookupErr  error
		cancel     bool
		wantErr    error
		wantProbes int
		wantFetch  int
	}{
		{name: "fetch error", wantErr: fetchErr, wantProbes: 3, wantFetch: 1},
		{name: "cancellation during probe", cancel: true, wantErr: context.Canceled, wantProbes: 1},
		{name: "hard lookup error", lookupErr: lookupErr, wantErr: lookupErr, wantProbes: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			_, storage, commit := sparseDirectoryObjects(t)
			probes, fetches := 0, 0
			opts := ViewOptions{
				Mode: Source, Directory: "nested", Sparse: []string{"./app"}, CheckObjects: true,
				PrepareBlobs: func(context.Context, []plumbing.Hash) error {
					fetches++
					return fetchErr
				},
			}
			input, err := newTree(ctx, storage.Filesystem(), commit, &opts)
			assert.NoError(t, err)
			view := currentTree(input)
			view.storer.Store(nil)
			view.newStorer = func() storer.EncodedObjectStorer {
				return &directoryProbeStorer{EncodedObjectStorer: storage, has: func(hash plumbing.Hash) error {
					probes++
					if probes == 1 && tc.cancel {
						cancel()
					}
					if probes == 2 && tc.lookupErr != nil {
						return tc.lookupErr
					}
					return storage.HasEncodedObject(hash)
				}}
			}
			_, _, err = input.finishGitView(ctx, commit, &opts, "")
			assert.Equal(t, probes, tc.wantProbes)
			assert.Equal(t, fetches, tc.wantFetch)
			assert.FatalIf(t, !errors.Is(err, tc.wantErr), "directory probe returned %v, want %v", err, tc.wantErr)
		})
	}
}

func TestDirectory_MaterializedCheckoutSkipsBlobProbe(t *testing.T) {
	t.Parallel()
	repo, storage, hash := sparseDirectoryObjects(t)
	worktree, err := repo.Worktree()
	assert.NoError(t, err)
	files := worktree.Filesystem()
	testutil.WriteFile(t, files.Root(), "nested/app/keep.yaml", "worktree payload")

	for _, tc := range []struct {
		name, directory, file string
	}{
		{name: "full checkout", file: "nested/app/keep.yaml"},
		{name: "selected directory", directory: "nested", file: "app/keep.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			view, _, err := New(t.Context(), storage.Filesystem(), hash, ViewOptions{
				Mode: Checkout, Content: "materialized", Directory: tc.directory,
				Worktree: files, CheckObjects: true,
				PrepareBlobs: func(context.Context, []plumbing.Hash) error {
					t.Fatal("materialized checkout requested Git blobs")
					return nil
				},
			})
			assert.NoError(t, err)
			got, err := fs.ReadFile(view, tc.file)
			assert.NoError(t, err)
			assert.Equal(t, string(got), "worktree payload")
		})
	}
}

func sparseDirectoryObjects(t *testing.T) (*git.Repository, *filesystem.Storage, plumbing.Hash) {
	t.Helper()
	root := t.TempDir()
	repo := testutil.GitInit(t, root)
	t.Cleanup(func() { assert.NoError(t, repo.Close()) })
	testutil.WriteFile(t, root, "nested/app/keep.yaml", "selected payload")
	testutil.WriteFile(t, root, "nested/.sourceignore", "omit.yaml\n")
	testutil.WriteFile(t, root, "nested/other/.sourceignore", "# nested policy\n")
	testutil.WriteFile(t, root, "nested/other/skip.yaml", "excluded payload")
	testutil.WriteFile(t, root, "app/keep.yaml", "repository root payload")
	testutil.WriteFile(t, root, ".sourceignore", "app/\n")
	assert.NoError(t, os.Symlink("app", filepath.Join(root, "nested", "link")))
	hash := testutil.GitCommitAll(t, repo, "sparse source directory", &git.CommitOptions{
		Author: &object.Signature{Name: "t", Email: "t@example.invalid"},
	})
	storage := filesystem.NewStorage(memfs.New(), objectcache.NewObjectLRU(0))
	t.Cleanup(func() { assert.NoError(t, storage.Close()) })
	commit, err := repo.Storer.EncodedObject(plumbing.CommitObject, hash)
	assert.NoError(t, err)
	_, err = storage.SetEncodedObject(commit)
	assert.NoError(t, err)
	trees, err := repo.Storer.IterEncodedObjects(plumbing.TreeObject)
	assert.NoError(t, err)
	defer trees.Close()
	assert.NoError(t, trees.ForEach(func(tree plumbing.EncodedObject) error {
		_, err := storage.SetEncodedObject(tree)
		return err
	}))
	return repo, storage, hash
}
