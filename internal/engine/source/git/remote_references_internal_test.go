package git

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/networktest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/format/pktline"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/memory"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testFetcherReferencesCase(t *testing.T, src *string, tc *struct {
	name              string
	ref               *sourcev1.GitRepositoryRef
	depth             int
	sparse            []string
	want              string
	files             []string
	absent            []string
	warmCommit        string
	recurse           bool
	wantErr           bool
	invalidInput      bool
	errText           string
	localAcquisitions uint64
},
) {
	t.Helper()
	f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New), Depth: tc.depth}
	repo := &manifest.GitRepository{
		Name:              "test",
		Namespace:         "flux-system",
		URL:               "file://" + (*src),
		Reference:         tc.ref,
		SparseCheckout:    tc.sparse,
		RecurseSubmodules: tc.recurse,
	}
	if tc.warmCommit != "" {
		unconstrained := *repo
		unconstrained.Reference = &sourcev1.GitRepositoryRef{Commit: tc.warmCommit}
		_, err := fetchtest.Fetch(
			t.Context(),
			f.Fetch,
			&unconstrained,
			(testInputs{}).readSet(&unconstrained),
			&sourcecache.Policy{
				MaxAge: unconstrained.SourceInterval(),
			},
			nil,
		)
		assert.NoError(t, err)
	}
	work := manifest.WorkRecorder{Key: manifest.WorkKey{
		Tree:   manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead},
		Owner:  testutil.KustomizationID("apps", "consumer"),
		Source: manifest.BootstrapSourceID,
	}}
	art, err := fetchtest.Fetch(t.Context(), f.Fetch, repo, (testInputs{}).readSet(repo), &sourcecache.Policy{
		MaxAge: time.Hour,
		Work:   &manifest.AcquisitionWork{Scope: (&work).Scope()},
	}, nil)
	if tc.invalidInput {
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
		var attempts, acquisitions uint64
		records := work.Scope().Snapshot(0).Normalize()
		for i := range records {
			record := &records[i]
			if record.Key.Phase == manifest.WorkAcquisition {
				attempts += record.Counts.Attempts
				acquisitions += record.Counts.LocalAcquisitions
			}
		}
		assert.Equal(t, attempts, uint64(0))
		assert.Equal(t, acquisitions, uint64(0))
	}
	if tc.wantErr {
		if err == nil || tc.errText != "" && !strings.Contains(err.Error(), tc.errText) {
			t.Fatalf("Fetch error = %v, want failure containing %q", err, tc.errText)
		}
		return
	}
	assert.NoError(t, err)
	assert.Equal(t, art.Revision, tc.want)
	for _, file := range tc.files {
		if _, err := fs.Stat(art.FS, file); err != nil {
			t.Errorf("included file %s missing: %v", file, err)
		}
	}
	for _, file := range tc.absent {
		if _, err := fs.Stat(art.FS, file); !os.IsNotExist(err) {
			t.Errorf("excluded file %s present: %v", file, err)
		}
	}
	func() {
		assertFetcherReferenceWork(
			&assertFetcherReferenceWorkInputs{art: &art, f: &f, repo: &repo, t: &t, tc: &tc, work: &work},
		)
	}()
}

type assertFetcherReferenceWorkInputs struct {
	art  **store.SourceArtifact
	f    **Fetcher
	repo **manifest.GitRepository
	t    **testing.T
	tc   **struct {
		name              string
		ref               *sourcev1.GitRepositoryRef
		depth             int
		sparse            []string
		want              string
		files             []string
		absent            []string
		warmCommit        string
		recurse           bool
		wantErr           bool
		invalidInput      bool
		errText           string
		localAcquisitions uint64
	}
	work *manifest.WorkRecorder
}

func assertFetcherReferenceWork(captures *assertFetcherReferenceWorkInputs) {
	for _, phase := range []string{"cold", "source-warm"} {
		if phase == "source-warm" {
			(*captures.work) = manifest.WorkRecorder{Key: captures.work.Key}
			warm, err := fetchtest.Fetch(
				(*captures.t).Context(),
				(*captures.f).Fetch,
				(*captures.repo),
				(testInputs{}).readSet((*captures.repo)),
				&sourcecache.Policy{
					MaxAge: time.Hour, Work: &manifest.AcquisitionWork{Scope: captures.work.Scope()},
				},
				nil,
			)
			assert.NoError((*captures.t), err)
			assert.Equal((*captures.t), warm.Key, (*captures.art).Key)
			assert.Equal((*captures.t), warm.Content, (*captures.art).Content)
			assert.Equal((*captures.t), warm.Revision, (*captures.tc).want)
		}
		counts := map[string]manifest.WorkCounts{}
		{
			records := captures.work.Scope().Snapshot(0).Normalize()
			for recordIndex := range records {
				record := &records[recordIndex]
				assert.Equal((*captures.t), record.Key.Tree, captures.work.Key.Tree)
				assert.Equal((*captures.t), record.Key.Owner, captures.work.Key.Owner)
				assert.Equal((*captures.t), record.Key.Source, (*captures.repo).Named())
				if record.Key.Phase == manifest.WorkAcquisition || record.Key.Phase == manifest.WorkCache {
					assert.Equal((*captures.t), record.Key.Input, (*captures.art).Key)
				}
				sum := counts[string(record.Key.Phase)]
				sum.Add(&record.Counts)
				counts[string(record.Key.Phase)] = sum
			}
		}
		wantAcquisition := manifest.WorkCounts{
			Attempts:          1,
			Completed:         1,
			LocalAcquisitions: (*captures.tc).localAcquisitions,
		}
		wantCache := manifest.WorkCounts{Attempts: 1, Completed: 1}
		if phase == "source-warm" {
			wantAcquisition = manifest.WorkCounts{}
			wantCache.CacheService = 1
		}
		assert.Equal((*captures.t), counts[string(manifest.WorkAcquisition)], wantAcquisition)
		assert.Equal((*captures.t), counts[string(manifest.WorkCache)], wantCache)
	}
}

func TestFetcher_ReferenceRevalidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		ref       sourcev1.GitRepositoryRef
		recurse   bool
		wantFirst bool
	}{
		{name: "lightweight", ref: sourcev1.GitRepositoryRef{Tag: "2.0.0"}, wantFirst: true},
		{name: "annotated", ref: sourcev1.GitRepositoryRef{Tag: "v2.0.0"}},
		{name: "semver tie", ref: sourcev1.GitRepositoryRef{SemVer: ">=2.0.0"}, wantFirst: true},
		{name: "exact", ref: sourcev1.GitRepositoryRef{Name: "refs/pull/1/head"}},
		{name: "recursive named HEAD", ref: sourcev1.GitRepositoryRef{Name: "HEAD"}, recurse: true},
		{name: "recursive tag needs HEAD", ref: sourcev1.GitRepositoryRef{Tag: "v2.0.0"}, recurse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := t.TempDir()
			mustInitRepo(t, src)
			first := mustTagHEAD(t, src, "2.0.0")
			tip := mustCommitFile(t, src, "hello.txt", "updated")
			upstream, err := git.PlainOpen(src)
			assert.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, upstream.Close()) })
			_, err = upstream.CreateTag("v2.0.0", plumbing.NewHash(tip), &git.CreateTagOptions{
				Tagger: &object.Signature{Name: "t", Email: "t@example.invalid"}, Message: "annotated",
			})
			assert.NoError(t, err)
			mustSetRefToHash(t, src, "refs/pull/1/head", tip)
			var advertisements, packs atomic.Int32
			handler := gitHTTPHandler(t, src)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					advertisements.Add(1)
				} else {
					packs.Add(1)
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
			repo := &manifest.GitRepository{URL: srv.URL, Reference: &tc.ref, RecurseSubmodules: tc.recurse}
			fetch := func() (*store.SourceArtifact, error) {
				return fetchtest.Fetch(
					t.Context(),
					f.Fetch,
					repo,
					(testInputs{}).readSet(repo),
					&sourcecache.Policy{},
					nil,
				)
			}
			cold, err := fetch()
			assert.NoError(t, err)
			want := tip
			if tc.wantFirst {
				want = first
			}
			assert.Equal(t, cold.Revision, want)
			advertisements.Store(0)
			packs.Store(0)
			warm, err := fetch()
			assert.NoError(t, err)
			assert.Equal(t, warm.Revision, want)
			assert.Equal(t, warm.Content, cold.Content)
			assert.Equal(t, advertisements.Load(), int32(1))
			assert.Equal(t, packs.Load(), int32(0))
			if tc.name == "recursive tag needs HEAD" {
				assert.NoError(
					t,
					upstream.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, "refs/heads/missing")),
				)
				_, err := fetch()
				assert.FatalIf(
					t,
					err == nil || !strings.Contains(err.Error(), "clone git repository"),
					"missing HEAD: %v",
					err,
				)
				assert.Equal(t, advertisements.Load(), int32(3))
				assertWorktree(t, cold.FS, "hello.txt", "updated")
			}
		})
	}
}

func TestFetcher_RefAdvertisementFallback(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"conflicting duplicates", "symbolic non-HEAD", "annotated without peeled commit"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			src := t.TempDir()
			mustInitRepo(t, src)
			old := plumbing.NewHash(mustHead(t, src))
			tip := plumbing.NewHash(mustCommitFile(t, src, "hello.txt", "updated"))
			upstream, err := git.PlainOpen(src)
			assert.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, upstream.Close()) })

			name := plumbing.ReferenceName("refs/pull/1/head")
			ref := sourcev1.GitRepositoryRef{Name: name.String()}
			tipRef := plumbing.NewHashReference(name, tip)
			assert.NoError(t, upstream.Storer.SetReference(tipRef))
			var advertised []*plumbing.Reference
			switch scenario {
			case "conflicting duplicates":
				advertised = []*plumbing.Reference{plumbing.NewHashReference(name, old), tipRef}
			case "symbolic non-HEAD":
				target := plumbing.NewBranchReferenceName("target")
				advertised = []*plumbing.Reference{
					plumbing.NewSymbolicReference(name, target),
					plumbing.NewHashReference(target, tip),
				}
			case "annotated without peeled commit":
				ref = sourcev1.GitRepositoryRef{Tag: "v2.0.0"}
				tag, tagErr := upstream.CreateTag(ref.Tag, tip, &git.CreateTagOptions{
					Tagger: &object.Signature{Name: "t", Email: "t@example.invalid"}, Message: "annotated",
				})
				assert.NoError(t, tagErr)
				advertised = []*plumbing.Reference{tag}
			}

			srv, traffic := gitFallbackServer(t, upstream.Storer, advertised, gitHTTPHandler(t, src))
			f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
			repo := &manifest.GitRepository{URL: srv.URL, Reference: &ref}
			for range 2 {
				artifact, err := fetchtest.Fetch(t.Context(), f.Fetch, repo, (testInputs{}).readSet(repo),
					&sourcecache.Policy{}, nil)
				assert.NoError(t, err)
				assert.Equal(t, artifact.Revision, tip.String())
				assertWorktree(t, artifact.FS, "hello.txt", "updated")
			}
			assert.Equal(t, traffic.sessions.Load(), int32(3))
			assert.Equal(t, traffic.listings.Load(), int32(1))
			assert.Equal(t, traffic.packs.Load(), int32(2))
		})
	}
}

type gitFallbackTraffic struct {
	sessions, listings, packs atomic.Int32
}

func gitFallbackServer(
	t *testing.T, upstream storage.Storer, refs []*plumbing.Reference, fetch http.Handler,
) (*httptest.Server, *gitFallbackTraffic) {
	t.Helper()
	traffic := new(gitFallbackTraffic)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet:
			if traffic.sessions.Add(1) == 2 {
				w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
				if err := transport.AdvertiseCapabilities(
					r.Context(),
					upstream,
					w,
					transport.UploadPackService,
				); err != nil {
					t.Error(err)
				}
				return
			}
		case traffic.sessions.Load() == 2:
			traffic.listings.Add(1)
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			if err := (&packp.LsRefsOutput{References: refs}).Encode(w); err != nil {
				t.Error(err)
			}
			if err := pktline.WriteFlush(w); err != nil {
				t.Error(err)
			}
			return
		default:
			traffic.packs.Add(1)
		}
		fetch.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, traffic
}

func TestGitRoute_InvalidAdvertisementNames(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"refs/heads/*", "refs/tags/v1^{}", "refs/heads/a..b", "refs/heads/a:refs/heads/b"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			mustInitRepo(t, dir)
			repo := &manifest.GitRepository{URL: "file://" + dir}
			f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, "", sourcecache.New)}
			req := gitAcquisition{
				spec:    repo,
				options: git.CloneOptions{URL: repo.URL, NoCheckout: true},
				route:   gitAcquisitionRoute(nil, false),
			}
			key := sourcecache.GitKey{Content: repo.URL, Ref: name}
			var fetches int
			ops := sourcecache.GitOperations{
				Fetch: func(ctx context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error) {
					fetches++
					cloned, err := f.acquire(ctx, storer, worktree, &req)
					if err != nil {
						return plumbing.ZeroHash, err
					}
					return resolveRefHash(cloned, req.spec.Reference, true)
				},
			}
			policy := &sourcecache.Policy{}
			// The valid seed lets the test exercise renewal even though this name cannot fill a cache.
			warm, _, err := f.Cache.Git(t.Context(), key, policy, ops)
			assert.NoError(t, err)

			repo.Reference = &sourcev1.GitRepositoryRef{Name: name}
			req.route = gitAcquisitionRoute((*manifest.GitRepositoryRef)(repo.Reference), false)
			src := plumbing.ReferenceName(req.route.spec.Src())
			refs := make(memory.ReferenceStorage, 1)
			refs[src] = plumbing.NewHashReference(src, warm.Commit)
			ops.List = func(context.Context) plumbing.Hash { return req.route.advertisedRevision(refs) }
			_, _, expiredErr := f.Cache.Git(t.Context(), key, policy, ops)
			assert.Equal(t, fetches, 2)

			key.Content = "cold"
			_, _, coldErr := f.Cache.Git(t.Context(), key, policy, ops)
			assert.Equal(t, fetches, 3)
			if coldErr == nil || expiredErr == nil {
				t.Fatalf("expired fetch = %v, cold fetch = %v", expiredErr, coldErr)
			}
			assert.Equal(t, expiredErr.Error(), coldErr.Error())
		})
	}
}

func TestFetcher_RevalidationFallback(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"fetch succeeds", "fetch fails", "caller cancels"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			testRevalidationFallback(t, scenario)
		})
	}
}

func testRevalidationFallback(t *testing.T, scenario string) {
	t.Helper()
	src := t.TempDir()
	mustInitRepo(t, src)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var advertisements, packs atomic.Int32
	handler := gitHTTPHandler(t, src)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			switch advertisements.Add(1) {
			case 2:
				if scenario == "caller cancels" {
					cancel()
					return
				}
				http.Error(w, "listing unavailable", http.StatusServiceUnavailable)
				return
			case 3:
				if scenario == "fetch fails" {
					http.Error(w, "fetch access denied", http.StatusForbidden)
					return
				}
			}
		} else {
			packs.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, t.TempDir(), sourcecache.New)}
	repo := &manifest.GitRepository{URL: srv.URL}
	fetch := func(ctx context.Context) (*store.SourceArtifact, error) {
		return fetchtest.Fetch(ctx, f.Fetch, repo, (testInputs{}).readSet(repo), &sourcecache.Policy{}, nil)
	}
	cold, err := fetch(t.Context())
	assert.NoError(t, err)
	refreshed, err := fetch(ctx)
	switch scenario {
	case "fetch succeeds":
		assert.NoError(t, err)
		assert.Equal(t, refreshed.Content, cold.Content)
		assertWorktree(t, refreshed.FS, "hello.txt", "hi")
		assert.Equal(t, advertisements.Load(), int32(3))
		assert.Equal(t, packs.Load(), int32(2))
	case "fetch fails":
		assert.FatalIf(t, !errors.Is(err, transport.ErrAuthorizationFailed), "fallback fetch error: %v", err)
		assert.Equal(t, advertisements.Load(), int32(3))
		assert.Equal(t, packs.Load(), int32(1))
	case "caller cancels":
		assert.FatalIf(t, !errors.Is(err, context.Canceled), "caller cancellation: %v", err)
		assert.Equal(t, advertisements.Load(), int32(2))
		assert.Equal(t, packs.Load(), int32(1))
	}
	assertWorktree(t, cold.FS, "hello.txt", "hi")
}

func TestFetcher_RepairsExpiredGitGeneration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		object string
		listOK bool
	}{
		{name: "nested tree, matching list", object: "nested", listOK: true},
		{name: "nested tree, failed list", object: "nested"},
		{name: "file object, matching list", object: "nested/file", listOK: true},
		{name: "file object, failed list", object: "nested/file"},
		{name: "checkout file, matching list", listOK: true},
		{name: "checkout file, failed list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src, root := t.TempDir(), t.TempDir()
			mustInitRepoWithFiles(t, src, map[string]string{"nested/file": "required"})
			handler := gitHTTPHandler(t, src)
			var lists, packs atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					if lists.Add(1) == 2 && !tc.listOK {
						http.Error(w, "listing unavailable", http.StatusServiceUnavailable)
						return
					}
				} else {
					packs.Add(1)
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			f := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, root, sourcecache.New)}
			repo := &manifest.GitRepository{URL: srv.URL, RecurseSubmodules: tc.object == ""}
			fetch := func(maxAge time.Duration) *store.SourceArtifact {
				t.Helper()
				art, err := fetchtest.Fetch(t.Context(), f.Fetch, repo, (testInputs{}).readSet(repo),
					&sourcecache.Policy{MaxAge: maxAge}, nil)
				assert.NoError(t, err)
				return art
			}
			cold := fetch(time.Hour)
			assertWorktree(t, cold.FS, "nested/file", "required")
			dir := filepath.Join(root, "oci", "git", cold.Key, cold.Revision)
			before, err := os.ReadDir(dir)
			assert.NoError(t, err)
			assert.Equal(t, len(before), 1)
			cached := filepath.Join(dir, before[0].Name())
			if tc.object == "" {
				assert.NoError(t, os.Remove(filepath.Join(cached, "worktree", "nested", "file")))
			} else {
				removeCachedGitObject(t, src, cached, tc.object)
			}

			assert.NoError(t, f.Cache.Close())
			f.Cache = cachetest.New(t, root, sourcecache.New)
			repaired := fetch(0)
			assert.Equal(t, repaired.Revision, cold.Revision)
			assert.Equal(t, repaired.Content, cold.Content)
			assertWorktree(t, repaired.FS, "nested/file", "required")
			assert.Equal(t, lists.Load(), int32(3))
			assert.Equal(t, packs.Load(), int32(2))

			assert.NoError(t, f.Cache.Close())
			f.Cache = cachetest.New(t, root, sourcecache.New)
			assertWorktree(t, fetch(time.Hour).FS, "nested/file", "required")
			assert.Equal(t, lists.Load(), int32(3))
			after, err := os.ReadDir(dir)
			assert.NoError(t, err)
			assert.Equal(t, len(after), 2)
			assert.Equal(t, slices.ContainsFunc(after, func(d fs.DirEntry) bool {
				return d.Name() == before[0].Name()
			}), true)
			assert.Equal(t, sparseWireMarker(t, root, repaired.Key).Annotations["flate.git-generation"] ==
				cold.Key+"/"+cold.Revision+"/"+before[0].Name(), false)
		})
	}
}

func removeCachedGitObject(t *testing.T, src, cached, name string) {
	t.Helper()
	repo, err := git.PlainOpen(src)
	assert.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, repo.Close()) })
	head, err := repo.Head()
	assert.NoError(t, err)
	commit, err := repo.CommitObject(head.Hash())
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	elem, err := tree.FindEntry(name)
	assert.NoError(t, err)

	// Loose objects allow the fixture to remove one object without rewriting a pack.
	objects := filepath.Join(cached, "objects", "objects")
	assert.NoError(t, os.RemoveAll(objects))
	assert.NoError(t, os.CopyFS(objects, os.DirFS(filepath.Join(src, ".git", "objects"))))
	hash := elem.Hash.String()
	assert.NoError(t, os.Remove(filepath.Join(objects, hash[:2], hash[2:])))
}
