package gittree

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/storer"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func testGitViewSparseBodyReadsCase(t *testing.T, size *struct {
	name  string
	files int
	bytes int64
},
) {
	t.Helper()

	if size.name == "exact" && os.Getenv("FLATE_E8_SLOW") != "1" {
		t.Skip(
			"MEM-SPARSE not-run: env FLATE_E8_SLOW=1 go test ./internal/engine/source/gittree -run '^TestGitView_SparseBodyReads/exact$' -count=1 -v",
		)
	}
	fixture := testutil.NewSparseGit(t, size.files, size.bytes)
	assert.NoError(t, fixture.Repo.Storer.SetShallow([]plumbing.Hash{fixture.Base}))
	reads := &testutil.GitReads{LargeHash: fixture.Large}
	g := &gitView{
		commit: fixture.Base,
		mode:   Source,
		nodes:  map[string]*gitNode{".": {name: ".", mode: fs.ModeDir | 0o755}},
	}
	g.newStorer = func() storer.EncodedObjectStorer {
		return &testutil.CountingStorer{Storer: fixture.Repo.Storer, Reads: reads}
	}
	input := &FS{view: g, snapshot: &localPolicy{}}
	commit, err := fixture.Repo.CommitObject(fixture.Base)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	entry, err := tree.FindEntry("app/input.yaml")
	assert.NoError(t, err)
	reader, _, err := g.openBlob(entry.Hash)
	assert.NoError(t, err)
	data, err := io.ReadAll(reader)
	assert.NoError(t, errors.Join(err, reader.Close()))
	assert.FatalIf(
		t,
		!strings.Contains(string(data), "before") || reads.Bodies.Load() != 1 || reads.Large.Load() != 0,
		"%s",
		"pool blob Reader calibration failed",
	)

	reads.Reset()
	trees := TreeEntries{tree.Hash: tree.Entries}
	warnings, err := g.walk(t.Context(), trees)
	assert.NoError(t, err)
	assert.Equal(t, len(warnings), 0)
	// Only the commit and its direct subtrees need decoding.
	assert.Equal(t, reads.Metadata.Load(), int64(1+len(tree.Entries)))
	assert.Equal(t, reads.Bodies.Load(), int64(0))

	t.Logf(
		"walk metadata=%d bodies=%d large=%d",
		reads.Metadata.Load(),
		reads.Bodies.Load(),
		reads.Large.Load(),
	)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = input.SourcePolicy(canceled)
	assert.Equal(t, err, context.Canceled)
	options := ViewOptions{Mode: Source, Current: input, Trees: trees, Ignore: "sibling/input.yaml\n"}
	_, _, _, err = options.refreshCurrent(canceled, plumbing.ZeroHash)
	assert.Equal(t, err, context.Canceled)

	reads.Reset()
	names := sortedPaths(g.nodes)
	g.list(names)
	source := ViewOptions{Mode: Source, Ignore: "future.yaml\n"}
	assert.NoError(t, g.shape(t.Context(), &source, input, names))
	assert.Equal(t, input.policy.Match("future.yaml", false), true)
	count := 0
	assert.NoError(t, fs.WalkDir(input, ".", func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			count++
		}
		return err
	}))
	assert.Equal(t, count, size.files)
	info, err := fs.Stat(input, "unrelated/large.txt")
	assert.NoError(t, err)
	assert.Equal(t, info.Size(), size.bytes)
	assert.Equal(t, reads.Bodies.Load(), int64(0))
	t.Logf(
		"shape/list/stat metadata=%d bodies=%d large=%d",
		reads.Metadata.Load(),
		reads.Bodies.Load(),
		reads.Large.Load(),
	)
	reads.Reset()
	data, err = fs.ReadFile(input, "app/input.yaml")
	assert.NoError(t, err)
	assert.FatalIf(t, !strings.Contains(string(data), "before"), "base payload=%s", data)
	assert.Equal(t, reads.Bodies.Load(), int64(1))
	assert.Equal(t, reads.Large.Load(), int64(0))
	t.Logf(
		"consumed read metadata=%d bodies=%d large=%d",
		reads.Metadata.Load(),
		reads.Bodies.Load(),
		reads.Large.Load(),
	)

	_, err = input.SourcePolicy(canceled)
	assert.Equal(t, err, context.Canceled)
	_, matcher, reuse, err := options.refreshCurrent(canceled, plumbing.ZeroHash)
	assert.NoError(t, err)
	assert.Equal(t, reuse, false)
	assert.Equal(t, matcher.Match("sibling/input.yaml", false), true)
	assert.Equal(t, matcher.Match("future.yaml", false), false)
	assert.Equal(t, input.policy.Match("sibling/input.yaml", false), false)

	prepared := &FS{view: g, policy: matcher}
	reads.Reset()
	assert.NoError(t, g.shape(canceled, &options, prepared, sortedPaths(g.nodes)))
	assert.Equal(t, prepared.policy, matcher)
	assert.Equal(t, g.refresh.Trees == nil, true)
	_, err = fs.Stat(prepared, "sibling/input.yaml")
	assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	assert.Equal(t, reads.Bodies.Load(), int64(0))
}
