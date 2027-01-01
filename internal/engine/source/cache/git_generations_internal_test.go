package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/storage"
	"github.com/google/uuid"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
)

func TestGit_ReadsDiskGenerationDirectories(t *testing.T) {
	t.Parallel()
	c := cachetest.New(t, t.TempDir(), New)
	acquisition := (gitProducer{key: GitKey{Content: "disk generation", Ref: "HEAD"}}).identity()
	found, err := c.hasGitCopies(acquisition)
	assert.NoError(t, err)
	assert.Equal(t, found, false)
	copyID := gitStagingDir(acquisition) + "/" + uuid.NewString()
	assert.NoError(t, c.root.MkdirAll(generationPath(copyID), cacheDirectoryMode))
	found, err = c.hasGitCopies(acquisition)
	assert.NoError(t, err)
	assert.Equal(t, found, true)
}

func TestGit_RestartAndInvalidation(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"hit", "ref-mismatch", "wrong-size", "missing-objects", "touch-failure", "outcome"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testGitRestartAndInvalidationCase(t, &scenario)
		},
		)
	}

	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("recursive-held-%t", disk), func(t *testing.T) {
			t.Parallel()
			testGitRestartAndInvalidationCase2(t, &disk)
		},
		)
	}
	t.Run("reuse across expiry restart and branch moves", func(t *testing.T) {
		t.Parallel()
		testGitGenerationReuse(t)
	})
}

func TestGit_RepairKeepsBothReaders(t *testing.T) {
	t.Parallel()
	for _, failInstall := range []bool{false, true} {
		t.Run(fmt.Sprintf("install-failure-%t", failInstall), func(t *testing.T) {
			t.Parallel()
			testGitRepairKeepsBothReaders(t, failInstall)
		})
	}
}

func testGitRepairKeepsBothReaders(t *testing.T, failInstall bool) {
	t.Helper()
	src, root := t.TempDir(), testutil.TempDir(t)
	repo := testutil.GitInit(t, src)
	for _, name := range []string{"left", "right", "repair"} {
		testutil.WriteFile(t, src, name, name+"\n")
	}
	hash := testutil.GitCommitAll(t, repo, "seed", &git.CommitOptions{
		Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"},
	})
	c := cachetest.New(t, root, New)
	key := GitKey{Content: "held readers", Ref: "HEAD"}
	view := func(g *GitGeneration, check bool) (*gittree.FS, error) {
		files, _, err := gittree.New(t.Context(), g.Backing, g.Commit, gittree.ViewOptions{CheckObjects: check})
		return files, err
	}
	fetches := 0
	ops := GitOperations{
		List: func(context.Context) plumbing.Hash { return hash },
		Fetch: func(ctx context.Context, storer storage.Storer, files billy.Filesystem) (plumbing.Hash, error) {
			fetches++
			_, err := git.CloneContext(ctx, storer, files, &git.CloneOptions{URL: "file://" + src, NoCheckout: true})
			return hash, err
		},
		Validate: func(_ context.Context, g *GitGeneration, check bool) error {
			_, err := view(g, check)
			return err
		},
	}
	first, acquisition, err := c.Git(t.Context(), key, &Policy{}, ops)
	assert.NoError(t, err)
	oldTag, err := c.store.Resolve(t.Context(), acquisition)
	assert.NoError(t, err)
	objects := gitObjectDataPath(generationPath(first.id))
	assert.NoError(t, c.root.RemoveAll(objects))
	assert.NoError(t, os.CopyFS(filepath.Join(root, objects), os.DirFS(filepath.Join(src, ".git", "objects"))))
	left, err := view(first, false)
	assert.NoError(t, err)
	right, err := view(first, false)
	assert.NoError(t, err)
	commit, err := repo.CommitObject(hash)
	assert.NoError(t, err)
	blob, err := commit.File("repair")
	assert.NoError(t, err)
	hex := blob.Hash.String()
	assert.NoError(t, first.Backing.Remove(filepath.Join("objects", hex[:2], hex[2:])))
	_, err = fs.ReadFile(left, "repair")
	assert.ErrorIf(t, err == nil, "repair object remained readable")

	checkReaders := func() {
		t.Helper()
		type read struct {
			name string
			data []byte
			err  error
		}
		results := make(chan read, 2)
		for name, files := range map[string]*gittree.FS{"left": left, "right": right} {
			go func() {
				data, readErr := fs.ReadFile(files, name)
				results <- read{name: name, data: data, err: readErr}
			}()
		}
		for range 2 {
			result := <-results
			assert.NoError(t, result.err)
			assert.Equal(t, string(result.data), result.name+"\n")
		}
		info, statErr := os.Stat(first.Backing.Root())
		assert.NoError(t, statErr)
		assert.Equal(t, info.IsDir(), true)
	}

	producer := gitProducer{key: key}
	commitDir := filepath.Join(root, generationPath(acquisition+"/"+hash.String()))
	var beforeInstall, beforeTag bool
	var obstruction string
	validate := ops.Validate
	ops.Validate = func(ctx context.Context, g *GitGeneration, check bool) error {
		validateErr := validate(ctx, g, check)
		if validateErr == nil && strings.Contains(g.id, "/"+gitStaging+"/") {
			beforeInstall = true
			checkReaders()
			if failInstall {
				obstruction = filepath.Join(commitDir, filepath.Base(g.id))
				testutil.WriteFile(t, obstruction, "obstruction", "blocks rename")
			}
		}
		return validateErr
	}
	repaired, _, err := c.acquire(t.Context(), &acquireKey{producer: producer}, &Policy{}, acquisitionCallbacks{
		revalidate: func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
			return producer.revalidate(ctx, c, staged, &ops)
		},
		produce: func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
			return producer.produce(ctx, c, staged, &ops)
		},
		validate: func(ctx context.Context, e *entry) (bool, error) {
			beforeTag = true
			checkReaders()
			assert.ErrorIf(t, e.git.Backing.Root() == first.Backing.Root(), "replacement uses the published path")
			tag, resolveErr := c.store.Resolve(ctx, acquisition)
			assert.NoError(t, resolveErr)
			assert.Equal(t, tag.Digest, oldTag.Digest)
			return true, nil
		},
	})
	if failInstall {
		assert.FatalIf(
			t, err == nil || !strings.Contains(err.Error(), "install git generation"), "failed install: %v", err,
		)
		assert.Equal(t, beforeInstall && !beforeTag, true)
		checkReaders()
		marker, resolveErr := c.store.Resolve(t.Context(), acquisition)
		assert.NoError(t, resolveErr)
		assert.Diff(t, marker, oldTag)
		assert.NoError(t, os.RemoveAll(obstruction))
		assert.NoError(t, c.Close())
		c = cachetest.New(t, root, New)
		ops.Validate = validate
		generation, _, recoverErr := c.Git(t.Context(), key, &Policy{}, ops)
		assert.NoError(t, recoverErr)
		repaired = &entry{git: generation}
	} else {
		assert.NoError(t, err)
		assert.Equal(t, beforeInstall && beforeTag, true)
		checkReaders()
	}
	assert.Equal(t, fetches, 2)
	files, err := view(repaired.git, true)
	assert.NoError(t, err)
	data, err := fs.ReadFile(files, "repair")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "repair\n")

	copies, err := os.ReadDir(commitDir)
	assert.NoError(t, err)
	assert.Equal(t, len(copies), 2)
	renewed, _, err := c.Git(t.Context(), key, &Policy{}, ops)
	assert.NoError(t, err)
	assert.Equal(t, renewed.id, repaired.git.id)
	assert.Equal(t, fetches, 2)
	after, err := os.ReadDir(commitDir)
	assert.NoError(t, err)
	assert.Equal(t, len(after), len(copies))

	assert.NoError(t, c.Close())
	result, err := Sweep(t.Context(), root, SweepOpts{})
	assert.NoError(t, err)
	assert.Equal(t, len(result.Errors), 0)
	assert.Diff(t, result.Removed, []string{filepath.Dir(first.Backing.Root())})
	_, err = os.Stat(repaired.git.Backing.Root())
	assert.NoError(t, err)
}

func testGitRestartAndInvalidationCase(t *testing.T, scenario *string,
) {
	t.Helper()

	src, root := t.TempDir(), t.TempDir()
	repo := testutil.GitInit(t, src)
	testutil.WriteFileAt(t, filepath.Join(src, "file"), "committed")
	testutil.GitCommitAll(
		t,
		repo,
		"seed",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@example.invalid"}},
	)
	calls := 0
	produce := func(_ context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error) {
		calls++
		r, err := git.CloneContext(
			t.Context(),
			storer,
			worktree,
			&git.CloneOptions{URL: "file://" + src, NoCheckout: true},
		)
		if err != nil {
			return plumbing.ZeroHash, err
		}
		head, err := r.Head()
		if err != nil {
			return plumbing.ZeroHash, err
		}
		return head.Hash(), nil
	}
	c := cachetest.New(t, root, New)
	key := GitKey{Content: "source-git-restart", Ref: "HEAD"}
	first, id, err := c.Git(t.Context(), key, &Policy{MaxAge: Forever}, GitOperations{Fetch: produce})
	assert.NoError(t, err)

	archiveKey := ArchiveKey{Content: key.Content}
	var payloadTar bytes.Buffer
	testutil.WriteTar(t, &payloadTar, map[string]string{"file": "archive"}, 0o644)
	_, _, archiveID, err := c.Acquire(
		t.Context(),
		archiveKey,
		&Policy{MaxAge: Forever},
		producer(payloadTar.Bytes(), &ocispec.Descriptor{}),
	)
	assert.NoError(t, err)

	blobKey := BlobKey{Content: key.Content}
	_, _, blobID, err := c.Blob(
		t.Context(),
		blobKey,
		&Policy{MaxAge: Forever},
		producer([]byte("blob"), &ocispec.Descriptor{}),
	)
	assert.NoError(t, err)

	assert.FatalIf(
		t,
		id == "" || archiveID == id || blobID == id || archiveID == blobID,
		"product identities: git=%q archive=%q blob=%q",
		id,
		archiveID,
		blobID,
	)
	v, _ := c.entries.Load(id)
	e := v.(*entry)
	blob := filepath.Join(c.root.Name(), blobPath(e.stored.Digest))
	stale := time.Now().Add(-time.Hour)
	{
		chtimesErr3 := os.Chtimes(blob, stale, stale)
		assert.NoError(t, chtimesErr3)
	}

	if (*scenario) == "outcome" {
		o := newOutcome(outcomeFailure(connReset()), time.Now().UTC(), 1, &e.stored)
		for n := uint32(1); n <= 4; n++ {
			o.record.Count = n
			desc, publishOutcomeErr := c.publishOutcome(t.Context(), id, o, connReset())
			assert.NoError(t, publishOutcomeErr)

			o, publishOutcomeErr = c.readOutcome(t.Context(), &desc)
			assert.FatalIf(t, publishOutcomeErr != nil || o == nil || o.lastGood.Digest != e.stored.Digest ||
				o.lastGood.Annotations[prefix+"git-generation"] != first.id, "direct last-good anchor: %+v, %v", o, publishOutcomeErr)
		}
	}
	if (*scenario) == "missing-objects" {
		{
			removeAllErr := os.RemoveAll(
				filepath.Join(c.root.Name(), gitObjectDataPath(generationPath(first.id))),
			)
			assert.NoError(t, removeAllErr)
		}
	}
	if *scenario == "wrong-size" {
		desc := e.stored
		desc.Size++
		assert.NoError(t, c.store.Tag(t.Context(), desc, id))
	}
	{
		closeErr5 := c.Close()
		assert.NoError(t, closeErr5)
	}

	if (*scenario) == "ref-mismatch" {
		key.Ref = "tag:other"
	}
	shouldReturn := testGitRestartAndInvalidationCaseCompletion(
		t,
		&testGitRestartAndInvalidationCaseCompletionInputs{
			src:        &src,
			c:          &c,
			root:       &root,
			archiveKey: &archiveKey,
			archiveID:  &archiveID,
			blobKey:    &blobKey,
			blobID:     &blobID,
			scenario:   &scenario,
			id:         &id,
			e:          &e,
			calls:      &calls,
			first:      &first,
			key:        &key,
			produce:    &produce,
			v:          &v,
			blob:       &blob,
			stale:      &stale,
		},
	)
	if shouldReturn {
		return
	}
}

func testGitRestartAndInvalidationCaseCompletion(
	t *testing.T,
	captures *testGitRestartAndInvalidationCaseCompletionInputs,
) bool {
	t.Helper()
	{
		removeAllErr2 := os.RemoveAll((*captures.src))
		assert.NoError(t, removeAllErr2)
	}
	(*captures.c) = cachetest.New(t, (*captures.root), New)
	unexpected := func(context.Context, ProducerInput) (ProducerResult, error) {
		t.Error("restored product called producer")
		return ProducerResult{}, errors.New("unexpected producer")
	}
	input, _, restoredID, err := (*captures.c).Acquire(
		t.Context(),
		(*captures.archiveKey),
		&Policy{MaxAge: Forever},
		unexpected,
	)
	assert.FatalIf(t, err != nil || restoredID != (*captures.archiveID), "restored archive: id=%q, %v", restoredID, err)
	{
		data, readFileErr5 := fs.ReadFile(input, "file")
		assert.FatalIf(
			t,
			readFileErr5 != nil || string(data) != "archive",
			"restored archive payload: %q, %v",
			data,
			readFileErr5,
		)
	}
	r, _, restoredID, err := (*captures.c).Blob(t.Context(), (*captures.blobKey), &Policy{MaxAge: Forever}, nil)
	assert.FatalIf(t, err != nil || restoredID != (*captures.blobID), "restored blob: id=%q, %v", restoredID, err)
	_, _ = fs.ReadFile(r, "content")

	if (*(*captures.scenario)) == "outcome" {
		desc, resolveErr := (*captures.c).store.Resolve(t.Context(), (*captures.id))
		assert.NoError(t, resolveErr)

		o, resolveErr := (*captures.c).readOutcome(t.Context(), &desc)
		assert.FatalIf(
			t,
			resolveErr != nil || o == nil || o.record.Count != 4 || o.lastGood.Digest != (*captures.e).stored.Digest ||
				(*captures.calls) != 1,
			"restored outcome: %+v, %v",
			o,
			resolveErr,
		)
		input, _, resolveErr := gittree.New(
			t.Context(),
			(*captures.first).Backing,
			(*captures.first).Commit,
			gittree.ViewOptions{},
		)
		assert.NoError(t, resolveErr)

		{
			data, readFileErr := fs.ReadFile(input, "file")
			assert.FatalIf(
				t,
				readFileErr != nil || string(data) != "committed",
				"held Git content: %q, %v",
				data,
				readFileErr,
			)
		}
		return true
	}
	second, _, err := (*captures.c).Git(
		t.Context(),
		(*captures.key),
		&Policy{MaxAge: Forever},
		GitOperations{Fetch: (*captures.produce)},
	)
	switch *(*captures.scenario) {
	case "ref-mismatch", "wrong-size", "missing-objects":
		assert.FatalIf(t, err == nil || (*captures.calls) != 2, "invalid restore: calls=%d, %v", (*captures.calls), err)
		return true
	}
	assert.FatalIf(t, err != nil || (*captures.calls) != 1, "restart hit: calls=%d, %v", (*captures.calls), err)
	input, _, err = gittree.New(t.Context(), second.Backing, second.Commit, gittree.ViewOptions{})
	assert.NoError(t, err)

	{
		data, readFileErr6 := fs.ReadFile(input, "file")
		assert.FatalIf(
			t,
			readFileErr6 != nil || string(data) != "committed",
			"restored content: %q, %v",
			data,
			readFileErr6,
		)
	}
	(*captures.v), _ = (*captures.c).entries.Load((*captures.id))
	assert.FatalIf(
		t,
		!(*captures.e).resolved.Equal((*captures.v).(*entry).resolved),
		"%s",
		"restart hit extended freshness",
	)

	info, err := os.Stat((*captures.blob))
	assert.FatalIf(t, err != nil || !info.ModTime().After((*captures.stale)), "anchor touch: %v, %v", info, err)
	if (*(*captures.scenario)) == "touch-failure" {
		{
			err := os.Remove((*captures.blob))
			assert.NoError(t, err)
		}
		(*captures.v).(*entry).touched.Store(captures.stale.UnixNano())
		{
			_, _, err := (*captures.c).Git(
				t.Context(), (*captures.key), &Policy{MaxAge: Forever}, GitOperations{Fetch: (*captures.produce)},
			)
			assert.FatalIf(t, !errors.Is(
				err,
				fs.ErrNotExist,
			), "touch failure: %v", err)
		}
		{
			err := os.WriteFile((*captures.blob), []byte((*captures.first).id), 0o600)
			assert.NoError(t, err)
		}

		{
			_, _, err := (*captures.c).Git(
				t.Context(),
				(*captures.key),
				&Policy{MaxAge: Forever},
				GitOperations{Fetch: (*captures.produce)},
			)
			assert.FatalIf(
				t,
				err == nil || (*captures.calls) != 2,
				"poisoned hit reused: calls=%d, %v",
				(*captures.calls),
				err,
			)
		}
	}
	return false
}

func testGitRestartAndInvalidationCase2(t *testing.T, disk *bool,
) {
	t.Helper()

	src := t.TempDir()
	repo := testutil.GitInit(t, src)
	testutil.WriteFile(t, src, "nested/file", "first")
	testutil.GitCommitAll(
		t,
		repo,
		"first",
		&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}},
	)
	root := ""
	if *disk {
		root = t.TempDir()
	}
	c := cachetest.New(t, root, New)
	key := GitKey{Content: "recursive-held", RecurseSubmodules: true}
	produce := func(ctx context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error) {
		cloneContextRepo, err := git.CloneContext(ctx, storer, worktree, &git.CloneOptions{URL: "file://" + src})
		if err != nil {
			return plumbing.ZeroHash, err
		}
		head, err := cloneContextRepo.Head()
		if err != nil {
			return plumbing.ZeroHash, err
		}
		return head.Hash(), nil
	}
	admit := func(generation *GitGeneration) (*gittree.FS, string) {
		t.Helper()
		input, pin, err := gittree.New(
			t.Context(),
			generation.Backing,
			generation.Commit,
			gittree.ViewOptions{Worktree: generation.Worktree, Content: key.Content},
		)
		assert.NoError(t, err)

		return input, pin
	}
	first, _, err := c.Git(t.Context(), key, &Policy{MaxAge: 0}, GitOperations{Fetch: produce})
	assert.NoError(t, err)

	held, pin := admit(first)
	latestPin := pin
	for _, changed := range []bool{false, true} {
		if changed {
			testutil.WriteFile(t, src, "nested/file", "second")
			testutil.GitCommitAll(
				t,
				repo,
				"second",
				&git.CommitOptions{Author: &object.Signature{Name: "t", Email: "t@e"}},
			)
		}
		next, _, err := c.Git(t.Context(), key, &Policy{MaxAge: 0}, GitOperations{Fetch: produce})
		assert.NoError(t, err)

		_, nextPin := admit(next)
		latestPin = nextPin
		assert.FatalIf(t, (nextPin != pin) != changed, "%s", "Git identity differs from acquired key/commit")

		{
			data, readFileErr7 := fs.ReadFile(held, "nested/file")
			assert.FatalIf(
				t,
				readFileErr7 != nil || string(data) != "first",
				"held recursive generation changed: %q, %v",
				data,
				readFileErr7,
			)
		}
		_, retained, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: held},
		)
		assert.FatalIf(
			t,
			err != nil || retained != pin,
			"held recursive identity changed: %q, %v",
			retained,
			err,
		)
	}
	if *disk {
		{
			err := c.Close()
			assert.NoError(t, err)
		}

		c = cachetest.New(t, root, New)
		restored, _, err := c.Git(t.Context(), key, &Policy{MaxAge: Forever}, GitOperations{})
		assert.NoError(t, err)

		input, pin := admit(restored)
		assert.FatalIf(t, pin == "" || pin != latestPin, "%s", "recursive restored identity lost")

		{
			data, err := fs.ReadFile(input, "nested/file")
			assert.FatalIf(
				t,
				err != nil || string(data) != "second",
				"recursive restoration: %q, %v",
				data,
				err,
			)
		}
	}
}

type testGitRestartAndInvalidationCaseCompletionInputs struct {
	src        *string
	c          **Cache
	root       *string
	archiveKey *ArchiveKey
	archiveID  *string
	blobKey    *BlobKey
	blobID     *string
	scenario   **string
	id         *string
	e          **entry
	calls      *int
	first      **GitGeneration
	key        *GitKey
	produce    *func(_ context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error)
	v          *any
	blob       *string
	stale      *time.Time
}

func testGitGenerationReuse(t *testing.T) {
	t.Helper()
	src, root := t.TempDir(), testutil.TempDir(t)
	repo := testutil.GitInit(t, src)
	author := &object.Signature{Name: "t", Email: "t@example.invalid"}
	testutil.WriteFile(t, src, "file", "first")
	first := testutil.GitCommitAll(t, repo, "first", &git.CommitOptions{Author: author})
	branch, headErr := repo.Head()
	assert.NoError(t, headErr)
	c := cachetest.New(t, root, New)
	key := GitKey{Content: "branch generations", Ref: branch.Name().String()}
	calls, lists := 0, 0
	advertised := first
	ops := GitOperations{
		List: func(context.Context) plumbing.Hash {
			lists++
			return advertised
		},
		Fetch: func(ctx context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error) {
			calls++
			cloned, err := git.CloneContext(ctx, storer, worktree, &git.CloneOptions{URL: "file://" + src})
			if err != nil {
				return plumbing.ZeroHash, err
			}
			head, err := cloned.Head()
			if err != nil {
				return plumbing.ZeroHash, err
			}
			return head.Hash(), nil
		},
	}
	acquire := func(want plumbing.Hash) (*GitGeneration, ocispec.Descriptor) {
		t.Helper()
		g, id, err := c.Git(t.Context(), key, &Policy{}, ops)
		assert.NoError(t, err)
		assert.Equal(t, g.Commit, want)
		desc, err := c.store.Resolve(t.Context(), id)
		assert.NoError(t, err)
		return g, desc
	}
	assertStored := func(want int) {
		t.Helper()
		count := 0
		family := filepath.Join(root, generationPath((gitProducer{key: key}).identity()))
		assert.NoError(t, filepath.WalkDir(family, func(_ string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() && d.Name() == gitStaging {
				return filepath.SkipDir
			}
			if err == nil && d.IsDir() && validGitCopyName(d.Name()) {
				count++
				return filepath.SkipDir
			}
			return err
		}))
		assert.Equal(t, count, want)
	}
	hold := func(g *GitGeneration) *gittree.FS {
		t.Helper()
		input, _, err := gittree.New(t.Context(), g.Backing, g.Commit, gittree.ViewOptions{})
		assert.NoError(t, err)
		return input
	}

	_, marker := acquire(first)
	for range 2 {
		_, refreshed := acquire(first)
		assert.Equal(t, refreshed.Digest, marker.Digest)
		assert.FatalIf(t, refreshed.Annotations[prefix+"resolved-at"] == marker.Annotations[prefix+"resolved-at"],
			"%s", "unchanged generation did not refresh its resolution")
		marker = refreshed
		assertStored(1)
	}
	assert.Equal(t, calls, 1)
	assert.Equal(t, lists, 2)

	assert.NoError(t, c.Close())
	c = cachetest.New(t, root, New)
	firstGeneration, restored := acquire(first)
	heldA := hold(firstGeneration)
	assert.Equal(t, restored.Digest, marker.Digest)
	assert.Equal(t, calls, 1)
	assert.Equal(t, lists, 3)
	advertised = plumbing.ZeroHash
	_, fallback := acquire(first)
	assert.Equal(t, fallback.Digest, marker.Digest)
	assertStored(1)
	assert.Equal(t, calls, 2)

	active := (gitProducer{key: key}).identity()
	private := generationPath(active + "/" + gitStaging + "/" + uuid.NewString())
	assert.NoError(t, os.CopyFS(filepath.Join(root, private), os.DirFS(filepath.Dir(firstGeneration.Backing.Root()))))

	testutil.WriteFile(t, src, "file", "second")
	second := testutil.GitCommitAll(t, repo, "second", &git.CommitOptions{Author: author})
	advertised = second
	nextGeneration, moved := acquire(second)
	heldB := hold(nextGeneration)
	data, err := fs.ReadFile(heldB, "file")
	assert.NoError(t, err)
	assert.Equal(t, string(data), "second")
	assert.FatalIf(t, moved.Digest == marker.Digest, "%s", "changed commit reused the old marker")
	assertStored(2)
	assert.NoError(t, repo.Storer.SetReference(plumbing.NewHashReference(branch.Name(), first)))
	advertised = plumbing.ZeroHash
	index := filepath.Join(root, indexPath())
	ops.Validate = func(_ context.Context, g *GitGeneration, _ bool) error {
		assert.Equal(t, g.id, firstGeneration.id)
		assert.NoError(t, os.Rename(index, index+"-saved"))
		return os.Mkdir(index, 0o750)
	}
	_, _, err = c.Git(t.Context(), key, &Policy{}, ops)
	assert.FatalIf(t, err == nil || !strings.Contains(err.Error(), "tag cache generation"), "failed tag: %v", err)
	assertStored(2)
	assert.NoError(t, os.Remove(index))
	assert.NoError(t, os.Rename(index+"-saved", index))
	tag, err := c.store.Resolve(t.Context(), active)
	assert.NoError(t, err)
	assert.Equal(t, tag.Digest, moved.Digest)
	assert.Equal(t, tag.Annotations[prefix+"resolved-at"], moved.Annotations[prefix+"resolved-at"])

	ops.Validate = nil
	again, returned := acquire(first)
	assert.Equal(t, returned.Digest, marker.Digest)
	assert.Equal(t, again.id, firstGeneration.id)
	assertStored(2)
	assert.Equal(t, calls, 5)

	rejected := errors.New("private replacement rejected")
	ops.Validate = func(_ context.Context, g *GitGeneration, _ bool) error {
		if g == again {
			return plumbing.ErrObjectNotFound
		}
		return rejected
	}
	_, _, err = c.Git(t.Context(), key, &Policy{}, ops)
	assert.ErrorIf(t, !errors.Is(err, rejected), "replacement validation: %v", err)
	preserved, err := c.store.Resolve(t.Context(), active)
	assert.NoError(t, err)
	assert.Equal(t, preserved.Digest, returned.Digest)
	assert.Equal(t, preserved.Annotations[prefix+"resolved-at"], returned.Annotations[prefix+"resolved-at"])
	assertStored(2)

	for _, tc := range []struct {
		input *gittree.FS
		want  string
	}{{heldA, "first"}, {heldB, "second"}, {hold(again), "first"}} {
		data, readErr := fs.ReadFile(tc.input, "file")
		assert.NoError(t, readErr)
		assert.Equal(t, string(data), tc.want)
	}
	assert.NoError(t, c.Close())
	swept, err := Sweep(t.Context(), root, SweepOpts{})
	assert.NoError(t, err)
	assert.Equal(t, len(swept.Errors), 0)
	assert.Diff(t, swept.Removed, []string{filepath.Dir(nextGeneration.Backing.Root()), filepath.Join(root, private)})
	_, err = os.Stat(filepath.Dir(filepath.Dir(nextGeneration.Backing.Root())))
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	_, err = os.Stat(filepath.Dir(filepath.Join(root, private)))
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
}
