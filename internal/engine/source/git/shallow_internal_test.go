package git

import (
	"errors"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/networktest"

	"github.com/home-operations/flate/internal/testutil/assert"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"

	objectcache "github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/storage/filesystem"

	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
)

func (f *Fetcher) openGeneration(
	t *testing.T,
	spec *manifest.GitRepository,
	artifact *store.SourceArtifact,
	inputs testInputs,
) *git.Repository {
	t.Helper()
	ref := "HEAD"
	if label := (*manifest.GitRepositoryRef)(spec.Reference).Label(); label != "" {
		ref = label
	}
	request, err := (&operation{Fetcher: f, secrets: inputs.lookup(spec)}).resolveTransport(spec, &sourcecache.Policy{})
	assert.NoError(t, err)

	key := sourcecache.GitKey{Content: struct {
		Source, Transport any
		Depth             int
	}{spec.Content((*manifest.GitRepositoryRef)(spec.Reference).Normalized()), request.material, f.Depth}, Ref: ref, RecurseSubmodules: spec.RecurseSubmodules}
	generation, id, err := f.Cache.Git(t.Context(), key, &sourcecache.Policy{MaxAge: sourcecache.Forever}, nil)
	assert.NoError(t, err)

	if id != artifact.Key {
		t.Fatalf("generation identity = %q, want %q", id, artifact.Key)
	}
	storer := filesystem.NewStorageWithOptions(
		generation.Backing,
		objectcache.NewObjectLRU(0),
		filesystem.Options{LargeObjectThreshold: 1},
	)
	t.Cleanup(func() {
		if closeErr := storer.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	repo, err := git.Open(storer, nil)
	assert.NoError(t, err)

	return repo
}

func TestFetcher_NarrowInitialFetchSkipsOtherRefs(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	mustInitRepo(t, src)
	parentHash := plumbing.NewHash(mustHead(t, src))
	mustCommitFile(t, src, "f.txt", "one")
	selectedHash := plumbing.NewHash(mustTagHEAD(t, src, "v1.0.0"))
	mustCommitFile(t, src, "f.txt", "two")
	mustTagHEAD(t, src, "v2.0.0")
	mustSetRefToHEAD(t, src, "refs/heads/feature")

	sourceRepo, err := git.PlainOpen(src)
	assert.NoError(t, err)

	selected, err := sourceRepo.CommitObject(selectedHash)
	assert.NoError(t, err)

	if len(selected.ParentHashes) != 1 || selected.ParentHashes[0] != parentHash {
		t.Fatalf("source commit parents = %v, want [%s]", selected.ParentHashes, parentHash)
	}
	{
		_, commitObjectErr := sourceRepo.CommitObject(parentHash)
		assert.FatalIf(t, commitObjectErr != nil, "source parent commit: %v", commitObjectErr)
	}

	root := t.TempDir()
	cache := cachetest.New(t, root, sourcecache.New)
	f := &Fetcher{Network: networktest.New(t), Cache: cache, Depth: 1}
	repo := &manifest.GitRepository{
		Name: "t", Namespace: "flux-system",
		URL:       "file://" + src,
		Reference: &sourcev1.GitRepositoryRef{Tag: "v1.0.0"},
	}
	art, err := fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		repo,
		(testInputs{}).readSet(repo),
		&sourcecache.Policy{MaxAge: repo.SourceInterval()},
		nil,
	)
	assert.FatalIf(t, err != nil, "Fetch tag: %v", err)

	generationRepo := f.openGeneration(t, repo, art, testInputs{})
	selected, err = generationRepo.CommitObject(selectedHash)
	assert.FatalIf(t, err != nil, "fetched commit: %v", err)
	if len(selected.ParentHashes) != 1 || selected.ParentHashes[0] != parentHash {
		t.Fatalf("fetched commit parents = %v, want [%s]", selected.ParentHashes, parentHash)
	}
	if _, commitObjectErr2 := generationRepo.CommitObject(
		parentHash,
	); !errors.Is(
		commitObjectErr2,
		plumbing.ErrObjectNotFound,
	) {
		t.Fatalf("shallow parent commit: got %v, want %v", commitObjectErr2, plumbing.ErrObjectNotFound)
	}
	refs, err := generationRepo.References()
	assert.FatalIf(t, err != nil, "References: %v", err)
	var heads, tags []string
	_ = refs.ForEach(func(r *plumbing.Reference) error {
		switch {
		case r.Name().IsBranch() || strings.HasPrefix(r.Name().String(), "refs/remotes/"):
			heads = append(heads, r.Name().String())
		case r.Name().IsTag():
			tags = append(tags, r.Name().String())
		}
		return nil
	})
	assert.ErrorIf(t, len(heads) != 0, "narrow tag fetch pulled branches: %v", heads)
	assert.ErrorIf(
		t,
		len(tags) != 1 || tags[0] != "refs/tags/v1.0.0",
		"expected only refs/tags/v1.0.0, got tags: %v",
		tags,
	)
}

func TestResolveTransport_Depth(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		depth int
		ref   *sourcev1.GitRepositoryRef
		want  int
	}{
		{"head nil ref", 1, nil, 1},
		{"tag", 1, &sourcev1.GitRepositoryRef{Tag: "v1"}, 1},
		{"branch", 1, &sourcev1.GitRepositoryRef{Branch: "main"}, 1},
		{"name", 1, &sourcev1.GitRepositoryRef{Name: "refs/pull/1/head"}, 1},
		{"semver", 1, &sourcev1.GitRepositoryRef{SemVer: ">=1"}, 1},
		{"commit forces full", 1, &sourcev1.GitRepositoryRef{Commit: "abc"}, 0},
		{"commit+branch forces full", 1, &sourcev1.GitRepositoryRef{Commit: "abc", Branch: "main"}, 0},
		{"depth 0 stays full", 0, &sourcev1.GitRepositoryRef{Tag: "v1"}, 0},
		{"depth 0 commit stays full", 0, &sourcev1.GitRepositoryRef{Commit: "abc"}, 0},
		{"deeper depth passes through", 5, &sourcev1.GitRepositoryRef{Tag: "v1"}, 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := &Fetcher{Depth: tc.depth}
			request, err := (&operation{Fetcher: f}).resolveTransport(
				&manifest.GitRepository{URL: "file:///repo", Reference: tc.ref},
				&sourcecache.Policy{},
			)
			assert.NoError(t, err)

			if got := request.options.Depth; got != tc.want {
				t.Errorf("depth = %d, want %d", got, tc.want)
			}
		})
	}
}
