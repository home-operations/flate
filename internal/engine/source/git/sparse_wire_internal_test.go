package git

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	gogit "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"github.com/google/go-cmp/cmp"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/crypto/ssh/knownhosts"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

type sparsePacks struct {
	mu    sync.Mutex
	packs []testutil.SparsePack
}

func (p *sparsePacks) record(pack *testutil.SparsePack) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.packs = append(p.packs, *pack)
}

func (p *sparsePacks) snapshot() []testutil.SparsePack {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.packs)
}

func sparseHTTPS(t *testing.T, peer *testutil.SparsePeer, proxyEnabled bool) (*manifest.GitRepository, testInputs) {
	t.Helper()
	cert := tlsGitCertificate(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); !ok || user != "alice" || pass != "fixture" {
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		version := protocol.V2
		var err error
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repo/info/refs" && r.URL.Query().Get("service") == "git-upload-pack":
			w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
			err = peer.Advertise(w, true)
		case r.Method == http.MethodPost && r.URL.Path == "/repo/git-upload-pack":
			version = peer.Version
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			err = peer.Respond(r.Body, w)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.Error(w, "bad operation", http.StatusBadRequest)
			return
		}
		if h := r.Header.Get("Git-Protocol"); h != transport.GitProtocolEnv(version) {
			t.Errorf("%s Git-Protocol = %q, want %q", r.Method, h, transport.GitProtocolEnv(version))
		}
		if err != nil {
			t.Error(err)
		}
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert.certificate}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	repo := gitRepoWithSecret("wire", srv.URL+"/repo", "credentials")
	secrets := map[string]map[string]any{"credentials": {
		"ca.crt": cert.pem, "username": "alice", "password": "fixture",
	}}
	if proxyEnabled {
		proxy, connects := tlsGitProxy(t, true)
		repo.ProxySecretRef = &manifest.LocalObjectReference{Name: "proxy"}
		secrets["proxy"] = map[string]any{"address": proxy.URL, "username": "proxy", "password": "password"}
		t.Cleanup(func() { assert.ErrorIf(t, connects.Load() == 0, "CONNECT proxy was bypassed") })
	}
	return repo, sparseSecrets(secrets)
}

func sparseSecrets(secrets map[string]map[string]any) testInputs {
	return testInputs{secrets: func(_, name string) store.ReferenceFacts {
		s := &manifest.Secret{StringData: secrets[name]}
		return store.ReferenceFacts{Data: s, Original: s}
	}}
}

func TestFetcher_SparseWire(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"https", "https-proxy", "https-v1", "ssh", "ssh-pin", "ssh-pin-advertised"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testSparseWire(t, name)
		})
	}
}

func testSparseWire(t *testing.T, name string) {
	t.Helper()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	var transfer sparsePacks
	peer := &testutil.SparsePeer{
		Store: fixture.Repo.Storer, Version: protocol.V2, Filter: true, AllowPin: true, Observe: transfer.record,
	}
	var spec *manifest.GitRepository
	var inputs testInputs
	switch {
	case strings.HasPrefix(name, "ssh"):
		peer.Version, peer.AllowPin = protocol.V0, name != "ssh-pin-advertised"
		identity, key := testSSHIdentity(t)
		_, host := testSSHIdentity(t)
		ssh := &testutil.GitSSH{
			Host: host, Allowed: key.PublicKey(), Roots: []string{fixture.Root}, Upload: peer.Serve,
		}
		address := testutil.LocalGitSSH(t, ssh)
		spec = gitRepoWithSecret("wire", "ssh://git@"+address+fixture.Root, "credentials")
		inputs = sparseSecrets(map[string]map[string]any{"credentials": {
			"identity": identity, "known_hosts": knownhosts.Line([]string{address}, host.PublicKey()),
		}})
		if name != "ssh" {
			spec.Reference = &sourcev1.GitRepositoryRef{Commit: fixture.Head.String()}
		}
	case name == "https-v1":
		peer.Version = protocol.V1
		spec, inputs = sparseHTTPS(t, peer, false)
		spec.Reference = &sourcev1.GitRepositoryRef{Branch: "master", Commit: fixture.Base.String()}
	default:
		spec, inputs = sparseHTTPS(t, peer, name == "https-proxy")
		if name == "https-proxy" {
			spec.Reference = &sourcev1.GitRepositoryRef{Name: "refs/heads/master"}
		}
	}
	spec.SparseCheckout = []string{"./app", "app/input"}
	f := &Fetcher{Cache: cachetest.New(t, "", sourcecache.New), Network: networktest.New(t), Depth: 1}
	art, err := fetchtest.Fetch(
		t.Context(),
		f.Fetch,
		spec,
		inputs.readSet(spec),
		&sourcecache.Policy{MaxAge: time.Hour},
		nil,
	)
	assert.NoError(t, err)
	selectedCommit := fixture.Head
	wantDepth := 1
	if name == "https-v1" {
		selectedCommit, wantDepth = fixture.Base, 0
	}
	if name == "ssh-pin-advertised" {
		wantDepth = 0
	}
	assert.Equal(t, art.Revision, selectedCommit.String())
	commit, err := fixture.Repo.CommitObject(selectedCommit)
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	files := []string{"app/input.yaml", "app/kustomization.yaml"}
	want := make([]plumbing.Hash, 0, len(files))
	for _, file := range files {
		entry, err := tree.FindEntry(file)
		assert.NoError(t, err)
		want = append(want, entry.Hash)
		original, err := tree.File(file)
		assert.NoError(t, err)
		expected, err := original.Contents()
		assert.NoError(t, err)
		body, err := fs.ReadFile(art.FS, file)
		assert.NoError(t, err)
		assert.Equal(t, string(body), expected)
	}
	plumbing.HashesSort(want)
	packs := transfer.snapshot()
	assert.Equal(t, len(packs), 2)
	assert.Equal(t, packs[0].Filter, "blob:none")
	assert.Equal(t, packs[0].Depth, wantDepth)
	assert.Equal(t, packs[1].Depth, 0)
	assert.Diff(t, packs[1].Wants, want)
	assert.Diff(t, packs[1].Objects, want)
	for _, pack := range packs {
		assert.Equal(t, slices.Contains(pack.Objects, fixture.Large), false)
	}
	t.Logf("pack bytes=%d large=%t packs=%v", packs[0].Bytes+packs[1].Bytes, false, packs)
}

func TestFetcher_SparseWireRestart(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"no-filter", "no-filter-branch", "no-filter-pin", "refused", "refused-branch", "refused-pin",
		"incomplete", "malformed", "truncated", "shallow", "service-error", "canceled", "auth",
		"retryable-full", "nonsparse", "recursive", "empty-selection",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testSparseWireRestart(t, name)
		})
	}
	t.Run("published-reader", func(t *testing.T) {
		t.Parallel()
		testSparseWireRestartWithReader(t)
	})
}

func testSparseWireRestart(t *testing.T, name string) {
	t.Helper()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	var transfer sparsePacks
	peer := &testutil.SparsePeer{
		Store: fixture.Repo.Storer, Version: protocol.V2, Filter: !strings.HasPrefix(name, "no-filter"),
		AllowPin: true, Observe: transfer.record,
	}
	if strings.HasSuffix(name, "-pin") {
		peer.Version = protocol.V1
	}
	spec, inputs := sparseHTTPS(t, peer, false)
	spec.SparseCheckout = []string{"app"}
	switch name {
	case "no-filter-branch", "refused-branch":
		spec.Reference = &sourcev1.GitRepositoryRef{Branch: "master"}
	case "no-filter-pin", "refused-pin":
		spec.Reference = &sourcev1.GitRepositoryRef{Commit: fixture.Head.String()}
	case "nonsparse":
		spec.SparseCheckout = nil
	case "recursive":
		spec.RecurseSubmodules = true
		// go-git validates directories and applies each one as a string prefix.
		spec.SparseCheckout = append(spec.SparseCheckout, ".gitmodule")
		addSparseWireSubmodule(t, &fixture)
	case "empty-selection":
		spec.SparseCheckout = []string{"absent"}
	case "auth":
		inputs.secrets("", "credentials").Data.(*manifest.Secret).StringData["password"] = "wrong"
	}

	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	controlCtx, cancelControl := context.WithCancel(t.Context())
	defer cancelControl()
	var ordinary atomic.Int32
	peer.Observe = func(pack *testutil.SparsePack) {
		transfer.record(pack)
		if name != "canceled" || pack.Filter != "" {
			return
		}
		if pack.Exact {
			cancel()
		} else {
			cancelControl()
		}
	}
	peer.Reply = func(pack *testutil.SparsePack) (string, error) {
		if pack.Exact && name == "incomplete" {
			close(started)
			<-release
		}
		return sparseWireReply(pack, name, fixture.Base, &ordinary)
	}

	f := &Fetcher{Cache: cachetest.New(t, t.TempDir(), sourcecache.New), Network: networktest.New(t), Depth: 1}
	policy := &sourcecache.Policy{MaxAge: time.Hour, Retry: sourcecache.RetryConfig{Attempts: 1}}
	if name == "retryable-full" {
		policy.Retry = sourcecache.RetryConfig{Attempts: 2, MinWait: time.Nanosecond}
	}
	fetch := func(ctx context.Context) (*store.SourceArtifact, error) {
		return fetchtest.Fetch(ctx, f.Fetch, spec, inputs.readSet(spec), policy, nil)
	}
	var art *store.SourceArtifact
	var err error
	if name == "incomplete" {
		art = sparseWireWaiters(t, fetch, started, release)
	} else {
		art, err = fetch(ctx)
	}
	checkSparseWirePacks(t, name, transfer.snapshot(), &fixture)
	switch name {
	case "service-error", "canceled", "auth":
		f.Cache = cachetest.New(t, t.TempDir(), sourcecache.New)
		spec.SparseCheckout = nil
		_, want := fetch(controlCtx)
		testSparseWireFailure(t, name, err, want)
		return
	case "retryable-full":
		assert.Equal(t, ordinary.Load(), 2)
	}
	assert.NoError(t, err)
	assert.Equal(t, art.Revision, fixture.Head.String())
	if name == "empty-selection" {
		return
	}
	body, err := fs.ReadFile(art.FS, "app/input.yaml")
	assert.NoError(t, err)
	assert.Equal(t, strings.Contains(string(body), "after!"), true)
	if name == "recursive" {
		assertWorktree(t, art.FS, "app/module/hello.txt", "hi")
	}
	switch name {
	case "no-filter", "no-filter-branch", "no-filter-pin", "refused", "refused-branch", "refused-pin", "shallow":
		control := *spec
		control.SparseCheckout = nil
		controlFetcher := &Fetcher{
			Cache: cachetest.New(t, t.TempDir(), sourcecache.New), Network: f.Network, Depth: f.Depth,
		}
		want, err := fetchtest.Fetch(t.Context(), controlFetcher.Fetch, &control, inputs.readSet(&control), policy, nil)
		assert.NoError(t, err)
		assert.Equal(t, art.Revision, want.Revision)
		assert.Diff(t, art.Warnings, want.Warnings)
		ordinaryBody, err := fs.ReadFile(want.FS, "app/input.yaml")
		assert.NoError(t, err)
		assert.Equal(t, string(body), string(ordinaryBody))
		gotRepo, wantRepo := f.openGeneration(t, spec, art, inputs),
			controlFetcher.openGeneration(t, &control, want, inputs)
		gotShallow, err := gotRepo.Storer.Shallow()
		assert.NoError(t, err)
		wantShallow, err := wantRepo.Storer.Shallow()
		assert.NoError(t, err)
		assert.Diff(t, gotShallow, wantShallow)
		assert.Diff(t, sparseWireReferences(t, gotRepo), sparseWireReferences(t, wantRepo))
	}
}

func sparseWireReply(
	pack *testutil.SparsePack, name string, base plumbing.Hash, ordinary *atomic.Int32,
) (string, error) {
	if pack.Exact {
		switch name {
		case "refused", "refused-branch", "refused-pin", "service-error", "retryable-full":
			return "", errors.New("exact objects unavailable")
		case "incomplete", "malformed", "truncated":
			return name, nil
		case "shallow":
			pack.Shallows = []plumbing.Hash{base}
		}
	}
	if pack.Filter == "" {
		switch name {
		case "canceled":
			return "", context.Canceled
		case "service-error":
			return "", errors.New("ordinary service unavailable")
		case "retryable-full":
			if ordinary.Add(1) == 1 {
				return "truncated", nil
			}
		}
	}
	return "", nil
}

func checkSparseWirePacks(t *testing.T, name string, packs []testutil.SparsePack, fixture *testutil.SparseGit) {
	t.Helper()
	switch name {
	case "auth":
		assert.Equal(t, len(packs), 0)
		return
	case "canceled":
		assert.FatalIf(t, len(packs) != 2, "requests: %v", packs)
		assert.Equal(t, packs[0].Filter, "blob:none")
		assert.Equal(t, packs[1].Exact, true)
		assert.Equal(t, packs[1].Bytes, 0)
		return
	case "service-error":
		assert.FatalIf(t, len(packs) != 3, "requests: %v", packs)
		assert.Equal(t, packs[1].Exact, true)
		assert.Equal(t, packs[2].Filter, "")
		assert.Equal(t, packs[2].Bytes, 0)
		return
	case "empty-selection":
		assert.FatalIf(t, len(packs) != 1, "requests: %v", packs)
		assert.Equal(t, packs[0].Filter, "blob:none")
		return
	}
	wantPacks := 1
	switch name {
	case "retryable-full":
		wantPacks = 4
	case "refused", "refused-branch", "refused-pin", "incomplete", "malformed", "truncated", "shallow":
		wantPacks = 3
	}
	assert.FatalIf(t, len(packs) != wantPacks, "fetch requests: got %v, want %d", packs, wantPacks)
	if wantPacks > 1 {
		assert.Equal(t, packs[0].Filter, "blob:none")
		assert.Equal(t, packs[1].Exact, true)
	}
	if name == "shallow" {
		assert.Diff(t, packs[1].Wants, packs[1].Objects)
		assert.Diff(t, packs[1].Shallows, []plumbing.Hash{fixture.Base})
	}
	full := packs[len(packs)-1]
	assert.Equal(t, full.Filter, "")
	assert.Equal(t, full.Exact, false)
	assert.Equal(t, slices.Contains(full.Objects, fixture.Large), true)
	t.Logf("pack bytes=%d large=%t packs=%v", full.Bytes, true, packs)
}

func testSparseWireFailure(t *testing.T, name string, err, want error) {
	t.Helper()
	assert.FatalIf(t, err == nil, "expected %s to fail", name)
	assert.FatalIf(t, want == nil, "ordinary %s fetch succeeded", name)
	for _, category := range []error{manifest.ErrFlux, manifest.ErrInput, context.Canceled, transport.ErrAuthenticationRequired} {
		assert.Equal(t, errors.Is(err, category), errors.Is(want, category))
	}
	switch name {
	case "service-error":
		assert.FatalIf(t, !strings.Contains(err.Error(), "ordinary service unavailable"), "full fetch error = %v", err)
		assert.Equal(t, err.Error(), want.Error())
	case "canceled":
		assert.Equal(t, errors.Is(err, context.Canceled), true)
	case "auth":
		assert.Equal(t, err.Error(), want.Error())
		assert.Equal(t, sourcecache.CredentialsUnavailable(err), true)
	}
	t.Logf("ordinary %s error: %v", name, want)
}

func sparseWireReferences(t *testing.T, repo *gogit.Repository) []string {
	t.Helper()
	iter, err := repo.Storer.IterReferences()
	assert.NoError(t, err)
	var refs []string
	assert.NoError(t, iter.ForEach(func(ref *plumbing.Reference) error {
		refs = append(refs, ref.String())
		return nil
	}))
	slices.Sort(refs)
	return refs
}

func sparseWireWaiters(
	t *testing.T, fetch func(context.Context) (*store.SourceArtifact, error), started, release chan struct{},
) *store.SourceArtifact {
	t.Helper()
	results := make(chan testtestGenerationWaiterResult, 2)
	run := func(ctx context.Context) {
		art, err := fetch(ctx)
		results <- testtestGenerationWaiterResult{art, err}
	}
	go run(t.Context())
	select {
	case <-started:
	case first := <-results:
		t.Fatalf("fetch left before requesting missing blobs: %v", first.err)
	}
	waiter := &acquisitionWaitContext{Context: t.Context(), waiting: make(chan struct{})}
	go run(waiter)
	<-waiter.waiting
	close(release)
	first, second := <-results, <-results
	assert.NoError(t, first.err)
	assert.NoError(t, second.err)
	assert.Equal(t, first.artifact.Key, second.artifact.Key)
	assert.Equal(t, first.artifact.Content, second.artifact.Content)
	assert.Equal(t, first.artifact.Revision, second.artifact.Revision)
	assertWorktree(t, first.artifact.FS, "app/kustomization.yaml", manifesttest.Resources("input.yaml"))
	assertWorktree(t, second.artifact.FS, "app/kustomization.yaml", manifesttest.Resources("input.yaml"))
	return first.artifact
}

func addSparseWireSubmodule(t *testing.T, fixture *testutil.SparseGit) {
	t.Helper()
	module := t.TempDir()
	mustInitRepo(t, module)
	testutil.WriteFile(
		t,
		fixture.Root,
		".gitmodules",
		"[submodule \"app/module\"]\n\tpath = app/module\n\turl = file://"+module+"\n",
	)
	testutil.WriteFile(t, fixture.Root, ".gitmodule/selected", "selected")
	wt, err := fixture.Repo.Worktree()
	assert.NoError(t, err)
	for _, name := range []string{".gitmodules", ".gitmodule"} {
		_, err = wt.Add(name)
		assert.NoError(t, err)
	}
	idx, err := fixture.Repo.Storer.Index()
	assert.NoError(t, err)
	idx.Entries = append(idx.Entries, &index.Entry{
		Name: "app/module", Mode: filemode.Submodule, Hash: plumbing.NewHash(mustHead(t, module)),
	})
	assert.NoError(t, fixture.Repo.Storer.SetIndex(idx))
	fixture.Head, err = wt.Commit("add module", &gogit.CommitOptions{
		Author: &object.Signature{Name: "fixture", Email: "fixture@example.test", When: time.Unix(1, 0)},
	})
	assert.NoError(t, err)
}

func TestFetcher_SparseWirePolicy(t *testing.T) {
	t.Parallel()
	for _, checkoutFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkout-first=%t", checkoutFirst), func(t *testing.T) {
			t.Parallel()
			testSparseWirePolicy(t, checkoutFirst)
		})
	}
}

func testSparseWirePolicy(t *testing.T, checkoutFirst bool) {
	t.Helper()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	commit := fixture.AddSparsePolicy(t)
	var transfer sparsePacks
	peer := &testutil.SparsePeer{
		Store:   fixture.Repo.Storer,
		Version: protocol.V2,
		Filter:  true,
		Observe: transfer.record,
	}
	const endpoint = "git://sparse.fixture.invalid/policy"
	spec := gitRepoWithSecret("wire", endpoint, "")
	spec.SparseCheckout = []string{"./app", "app/input"}
	checkout := *spec
	checkout.SparseCheckout = []string{"app/input", "app", "app"}
	checkout.Include = []sourcev1.GitRepositoryInclude{{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}}}
	modes := []*manifest.GitRepository{spec, &checkout}
	if checkoutFirst {
		modes[0], modes[1] = modes[1], modes[0]
	}
	root := t.TempDir()
	if proofRoot := os.Getenv("FLATE_TEST_SPARSE_CACHE_PROOF"); proofRoot != "" {
		root = filepath.Join(proofRoot, strconv.FormatBool(checkoutFirst))
	}
	reopen := os.Getenv("FLATE_TEST_SPARSE_CACHE_READ") == "1"
	f := &Fetcher{
		Network: networktest.New(t), Depth: 1,
		GitTransports: Transports{"git": func(_ context.Context, req TransportRequest) (Connection, error) {
			if reopen || req.URL.String() != endpoint || req.Command != transport.UploadPackService {
				return nil, transport.ErrRepositoryNotFound
			}
			conn := peer.Connect()
			t.Cleanup(func() {
				assert.NoError(t, conn.Close())
				assert.NoError(t, <-conn.Result)
			})
			return conn, nil
		}},
	}
	var key string
	for i, mode := range modes {
		owner, err := sourcecache.New(t.Context(), root)
		assert.NoError(t, err)
		f.Cache = owner
		art, err := fetchtest.Fetch(t.Context(), f.Fetch, mode, (testInputs{}).readSet(mode),
			&sourcecache.Policy{MaxAge: time.Hour}, nil)
		assert.NoError(t, err)
		generation := f.openGeneration(t, mode, art, testInputs{})
		shallow, err := generation.Storer.Shallow()
		assert.NoError(t, err)
		assert.Diff(t, shallow, []plumbing.Hash{commit})
		_, err = generation.BlobObject(fixture.Large)
		assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)
		assert.NoError(t, owner.Close())
		if i == 0 {
			key = art.Key
		}
		assert.Equal(t, art.Key, key)
		assert.Equal(t, art.Revision, commit.String())
		data, err := fs.ReadFile(art.FS, "apple/prefix.txt")
		assert.NoError(t, err)
		assert.Equal(t, string(data), "visible\n")
		if mode == spec {
			view, ok := art.FS.(*gittree.FS)
			assert.Equal(t, ok, true)
			assert.Diff(t, view.PolicyEvidence(), any([]struct {
				Path string
				Data []byte
			}{
				{Path: ".sourceignore", Data: []byte("/app/input.yaml\n")},
				{Path: "app/.sourceignore", Data: []byte("# selected policy\n")},
				{Path: "unrelated/.sourceignore", Data: []byte("# outside policy\n")},
			}))
			_, err := fs.Stat(art.FS, "app/input.yaml")
			assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
			_, err = fs.Lstat(art.FS, "app/link")
			assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
		} else {
			_, err := fs.ReadFile(art.FS, "app/input.yaml")
			assert.NoError(t, err)
			link, err := fs.ReadLink(art.FS, "app/link")
			assert.NoError(t, err)
			assert.Equal(t, link, "input.yaml")
		}
	}
	packs := transfer.snapshot()
	if reopen {
		assert.Equal(t, len(packs), 0)
		return
	}
	assert.Equal(t, len(packs), 2)
	selected, err := fixture.Repo.CommitObject(commit)
	assert.NoError(t, err)
	tree, err := selected.Tree()
	assert.NoError(t, err)
	paths := []string{
		".sourceignore", "app/.sourceignore", "app/input.yaml", "app/kustomization.yaml",
		"app/link", "apple/prefix.txt", "unrelated/.sourceignore",
	}
	wants := make([]plumbing.Hash, 0, len(paths))
	for _, path := range paths {
		entry, err := tree.FindEntry(path)
		assert.NoError(t, err)
		wants = append(wants, entry.Hash)
	}
	plumbing.HashesSort(wants)
	assert.Diff(t, packs[1].Wants, wants)
}

func TestFetcher_SparseWireRenewal(t *testing.T) {
	t.Parallel()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	commit := fixture.AddSparsePolicy(t)
	var transfer sparsePacks
	peer := &testutil.SparsePeer{
		Store: fixture.Repo.Storer, Version: protocol.V2, Filter: true, Observe: transfer.record,
	}
	spec, inputs := sparseHTTPS(t, peer, false)
	spec.SparseCheckout = []string{"./app"}
	root := t.TempDir()
	f := &Fetcher{Cache: cachetest.New(t, root, sourcecache.New), Network: networktest.New(t), Depth: 1}
	fetch := func() *store.SourceArtifact {
		t.Helper()
		art, err := fetchtest.Fetch(t.Context(), f.Fetch, spec, inputs.readSet(spec), &sourcecache.Policy{}, nil)
		assert.NoError(t, err)
		assert.Equal(t, art.Revision, commit.String())
		assertWorktree(t, art.FS, "apple/prefix.txt", "visible\n")
		return art
	}
	first := fetch()
	assert.NoError(t, f.Cache.Close())
	start := sparseWireMarker(t, root, first.Key)
	copies := sparseWireCopyCount(t, root)
	assert.Equal(t, copies, 1)
	packs := len(transfer.snapshot())
	assert.Equal(t, packs, 2)

	f.Cache = cachetest.New(t, root, sourcecache.New)
	renewed := fetch()
	assert.NoError(t, f.Cache.Close())
	assert.Equal(t, renewed.Key, first.Key)
	assert.Equal(t, len(transfer.snapshot()), packs)
	stored := sparseWireMarker(t, root, renewed.Key)
	assert.Equal(t, stored.Digest, start.Digest)
	assert.Equal(t, sparseWireCopyCount(t, root), copies)
	previous, err := time.Parse(time.RFC3339Nano, start.Annotations["flate.resolved-at"])
	assert.NoError(t, err)
	at, err := time.Parse(time.RFC3339Nano, stored.Annotations["flate.resolved-at"])
	assert.NoError(t, err)
	assert.Equal(t, at.After(previous), true)

	f.Cache = cachetest.New(t, root, sourcecache.New)
	generation := f.openGeneration(t, spec, renewed, inputs)
	_, err = generation.BlobObject(fixture.Large)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)
	selected, err := fixture.Repo.CommitObject(commit)
	assert.NoError(t, err)
	file, err := selected.File("apple/prefix.txt")
	assert.NoError(t, err)
	removeSparseWireExactPack(t, generation, file.Hash)
	repaired := fetch()
	assert.Equal(t, repaired.Key, first.Key)
	assert.Equal(t, len(transfer.snapshot())-packs, 2)
}

func sparseWireMarker(t *testing.T, root, key string) ocispec.Descriptor {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "oci", ocispec.ImageIndexFile))
	assert.NoError(t, err)
	var diskIndex ocispec.Index
	assert.NoError(t, json.Unmarshal(data, &diskIndex))
	i := slices.IndexFunc(diskIndex.Manifests, func(desc ocispec.Descriptor) bool {
		return desc.Annotations[ocispec.AnnotationRefName] == key
	})
	assert.FatalIf(t, i < 0, "missing marker for %s", key)
	return diskIndex.Manifests[i]
}

func sparseWireCopyCount(t *testing.T, root string) int {
	t.Helper()
	count := 0
	assert.NoError(
		t,
		filepath.WalkDir(filepath.Join(root, "oci", "git"), func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() && entry.Name() == "objects" &&
				filepath.Base(filepath.Dir(path)) == "objects" {
				count++
			}
			return err
		}),
	)
	return count
}

func removeSparseWireExactPack(t *testing.T, repo *gogit.Repository, selected plumbing.Hash) {
	t.Helper()
	storer, ok := repo.Storer.(*filesystem.Storage)
	assert.FatalIf(t, !ok, "unexpected Git storer %T", repo.Storer)
	packed, err := storer.ObjectPacks()
	assert.NoError(t, err)
	promisor, err := storer.PromisorObjectPacks()
	assert.NoError(t, err)
	exact := slices.DeleteFunc(packed, func(hash plumbing.Hash) bool { return slices.Contains(promisor, hash) })
	assert.FatalIf(t, len(exact) != 1, "expected one exact pack, got %v", exact)
	assert.NoError(t, storer.DeleteOldObjectPackAndIndex(exact[0], time.Now().Add(time.Hour)))
	assert.Equal(t, errors.Is(storer.HasEncodedObject(selected), plumbing.ErrObjectNotFound), true)
}

func TestGitAcquisition_SparseKey(t *testing.T) {
	t.Parallel()
	spec := gitRepoWithSecret("wire", "https://git.example.test/repo", "")
	spec.SparseCheckout = []string{"./app", "base", "app", "./app"}
	want := *spec
	want.SparseCheckout = []string{"base", "app"}
	original := slices.Clone(spec.SparseCheckout)
	assert.Diff(t, (&gitAcquisition{spec: spec}).content(1).Source, (&gitAcquisition{spec: &want}).content(1).Source)
	assert.Diff(t, spec.SparseCheckout, original)

	for _, paths := range [][]string{{"base", "././app"}, {"app"}} {
		spec.SparseCheckout = paths
		assert.ErrorIf(t, cmp.Equal(
			(&gitAcquisition{spec: spec}).content(1).Source, (&gitAcquisition{spec: &want}).content(1).Source,
		), "different sparse set shares the same key input: %v", paths)
	}
}

func TestFetcher_SparseWirePackBytes(t *testing.T) {
	t.Parallel()
	fixture := testutil.NewSparseGit(t, 8, 1<<20)
	var transfer sparsePacks
	peer := &testutil.SparsePeer{
		Store: fixture.Repo.Storer, Version: protocol.V2, Filter: true, Observe: transfer.record,
	}
	spec, inputs := sparseHTTPS(t, peer, false)
	spec.SparseCheckout = []string{"./app"}
	f := &Fetcher{Cache: cachetest.New(t, "", sourcecache.New), Network: networktest.New(t), Depth: 1}
	art, err := fetchtest.Fetch(t.Context(), f.Fetch, spec, inputs.readSet(spec), &sourcecache.Policy{}, nil)
	assert.NoError(t, err)
	assert.Equal(t, art.Revision, fixture.Head.String())
	var bytes int
	var large bool
	packs := transfer.snapshot()
	for _, pack := range packs {
		bytes += pack.Bytes
		large = large || slices.Contains(pack.Objects, fixture.Large)
	}
	assert.ErrorIf(t, bytes == 0, "no transferred pack bytes")
	t.Logf("pack bytes=%d large=%t packs=%v", bytes, large, packs)
}

func TestFetcher_SparseWirePolicyError(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	mustInitRepoWithFiles(t, src, map[string]string{
		"app/selected": "selected", ".sourceignore/bad": "directory at the policy path",
		"unrelated/.sourceignore": "# policy after the directory\n",
	})
	repo, err := gogit.PlainOpen(src)
	assert.NoError(t, err)
	head, err := repo.Head()
	assert.NoError(t, err)
	commit := submoduleCommit(t, repo, head.Hash())
	assert.NoError(t, repo.Storer.SetReference(plumbing.NewHashReference(head.Name(), commit)))
	var transfer sparsePacks
	peer := &testutil.SparsePeer{Store: repo.Storer, Version: protocol.V2, Filter: true, Observe: transfer.record}
	spec, inputs := sparseHTTPS(t, peer, false)
	spec.SparseCheckout = []string{"app"}
	f := &Fetcher{Network: networktest.New(t), Depth: 1}
	for _, checkout := range []bool{false, true} {
		f.Cache = cachetest.New(t, "", sourcecache.New)
		view := *spec
		if checkout {
			view.Include = []sourcev1.GitRepositoryInclude{
				{GitRepositoryRef: manifest.LocalObjectReference{Name: "input"}},
			}
		}
		art, fetchErr := fetchtest.Fetch(t.Context(), f.Fetch, &view, inputs.readSet(&view), &sourcecache.Policy{}, nil)
		if checkout {
			assert.NoError(t, fetchErr)
			if art != nil {
				assertWorktree(t, art.FS, "app/selected", "selected")
			}
		} else {
			assert.ErrorIf(t, !errors.Is(fetchErr, manifest.ErrInput), "policy read error: %v", fetchErr)
			if art != nil {
				assert.Equal(t, art.FS, nil)
			}
		}
		assert.FatalIf(t, art == nil || len(art.Warnings) != 1, "missing skipped-submodule warning: %v", art)
		assert.Equal(t, art.Warnings[0].Category, manifest.WarnSkippedSubmodule)
		assert.Equal(t, art.Warnings[0].Detail[0], "module")
	}
	selected, err := repo.CommitObject(commit)
	assert.NoError(t, err)
	tree, err := selected.Tree()
	assert.NoError(t, err)
	entry, err := tree.FindEntry("app/selected")
	assert.NoError(t, err)
	packs := transfer.snapshot()
	assert.FatalIf(t, len(packs) != 4, "requests: %v", packs)
	for _, i := range []int{1, 3} {
		assert.Equal(t, packs[i].Exact, true)
		assert.Diff(t, packs[i].Wants, []plumbing.Hash{entry.Hash})
	}
}
