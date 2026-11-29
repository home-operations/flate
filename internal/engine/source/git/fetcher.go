// Package git implements the source.Fetcher for KindGitRepository.
package git

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/go-git/go-git/v6/plumbing/transport"
	gitssh "github.com/go-git/go-git/v6/plumbing/transport/ssh"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
)

// Fetcher acquires immutable Git generations through the common cache owner.
type Fetcher struct {
	Cache *sourcecache.Cache
	// Network MUST outlive acquisitions and their cache producers.
	Network       *source.Network
	GitTransports Transports

	// Depth bounds history for refs that do not require reachability validation.
	Depth int
	// RestrictSchemes permits only HTTPS and SSH for untrusted inputs.
	RestrictSchemes bool
	fallback        sync.Map
}

// Fetch publishes an immutable source view only after acquisition succeeds.
type operation struct {
	*Fetcher

	work manifest.AcquisitionWork

	reads   *store.ReadSet
	secrets source.SecretGetter
}

// Fetch acquires content using one execution's captured credentials and declarations.
func (f *Fetcher) Fetch(
	ctx context.Context,
	repo *manifest.GitRepository,
	reads *store.ReadSet,
	policyValue *sourcecache.Policy,
) (source.PreparedFetch, error) {
	policy := *policyValue
	innerOperation := operation{
		Fetcher: f,
		reads:   reads,
		secrets: source.SecretLookup(reads),
	}
	return innerOperation.fetchSource(ctx, repo, &policy)
}

func (f *operation) fetchSource(
	ctx context.Context,
	repo *manifest.GitRepository,
	policyValue *sourcecache.Policy,
) (source.PreparedFetch, error) {
	policy := *policyValue
	if err := ctx.Err(); err != nil {
		return source.PreparedFetch{}, err
	}
	f.work.Scope = f.reads.Work().Scope()
	if policy.Work != nil {
		f.work.Scope = policy.Work.Attribution()
	}
	if repo != nil {
		f.work.Scope = f.work.Scope.Source(repo.Named())
	}
	policy.Work = &f.work
	work := f.work.Scope.Record(manifest.WorkValidation, "")
	work.Add(&manifest.WorkCounts{Attempts: 1})
	request, err := f.resolveTransport(repo, &policy)
	work.Finish(err)
	if err != nil {
		return source.PreparedFetch{}, err
	}
	return source.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			return request.complete(ctx, f.Fetcher, &policy, local)
		},
	}, nil
}

func (f *operation) resolveTransport(
	repo *manifest.GitRepository,
	policyValue *sourcecache.Policy,
) (gitAcquisition, error) {
	policy := *policyValue
	endpoint, err := f.validateRepo(repo, true)
	if err != nil {
		return gitAcquisition{}, err
	}
	secrets := f.secrets
	sec := source.ResolveSecretRef(secrets, new(manifest.DiagnosticFor(repo.Named(), repo)), repo.SecretRef)
	auth, authErr := f.resolveAuth(repo, &sec, endpoint)
	if authErr != nil && !errors.Is(authErr, manifest.ErrMissingSecret) {
		return gitAcquisition{}, authErr
	}
	skipTLS := endpoint.Scheme == sshScheme
	var inputs []source.TransportInput
	if repo.SecretRef != nil && !skipTLS {
		inputs = append(
			inputs,
			source.TransportInput{
				Reference:   repo.SecretRef,
				Use:         source.TransportSecret,
				OptionalTLS: true,
				CAFallback:  true,
			},
		)
	}
	inputs = append(inputs, source.TransportInput{Reference: repo.ProxySecretRef, Use: source.TransportProxy})
	owner := manifest.DiagnosticFor(repo.Named(), repo)
	resolved, err := source.ResolveTransport(func(namespace, name string) store.ReferenceFacts {
		if repo.SecretRef != nil && namespace == repo.Namespace && name == repo.SecretRef.Name {
			return sec
		}
		return source.ResolveSecretRef(secrets, &owner, &manifest.LocalObjectReference{Name: name})
	}, owner, inputs)
	if err != nil {
		return gitAcquisition{}, err
	}
	opts := git.CloneOptions{
		URL: repo.URL, NoCheckout: true, Depth: f.Depth,
	}
	if reference := (*manifest.GitRepositoryRef)(
		repo.Reference,
	).Effective(); opts.Depth > 0 &&
		reference.Kind == commitReference {
		opts.Depth = 0
	}
	var secretMaterial any
	if sec.Data != nil {
		secretMaterial = sec.Data.Snapshot()
	}
	material := resolved.Identity(secretMaterial)
	if authErr == nil && auth == nil && repo.Provider == sourcev1.GitProviderGitHub {
		authErr = source.MissingSecretErr(
			manifest.DiagnosticFor(repo.Named(), repo),
			"",
			"provider authentication unavailable offline",
		)
	}
	request := gitAcquisition{
		work:      &f.work,
		protocol:  endpoint.Scheme,
		spec:      repo,
		options:   opts,
		material:  material,
		auth:      auth,
		transport: resolved,
	}
	if authErr == nil || repo.Provider == sourcev1.GitProviderGitHub {
		return request, authErr
	}
	missing, _ := errors.AsType[*source.MissingSecretError](authErr)
	if skipTLS {
		timeout := repo.OperationTimeout()
		policy.Timeout = &timeout
		missing.RetryAmbient = func(ctx context.Context) (source.PreparedFetch, error) {
			return f.retrySSH(ctx, &request, &policy, endpoint)
		}
		return request, authErr
	}
	missing.RetryAmbient = func(ctx context.Context) (source.PreparedFetch, error) {
		prepared, err := source.AcquireMachine(
			ctx,
			&policy,
			func(context.Context) error { return nil },
			func(ctx context.Context, policyValue *sourcecache.Policy, local *store.SourceArtifact) (*store.SourceArtifact, error) {
				policy := *policyValue
				return request.complete(ctx, f.Fetcher, &policy, local)
			},
		)
		prepared.LocalUnavailable = missing
		return prepared, err
	}
	return request, authErr
}

type gitAcquisition struct {
	auth      any
	transport source.TransportMaterial
	work      *manifest.AcquisitionWork
	protocol  string
	timeout   time.Duration
	spec      *manifest.GitRepository
	options   git.CloneOptions
	route     gitRoute
	material  any
}

func (r *gitAcquisition) content(depth int) *gitContent {
	spec := *r.spec
	spec.SparseCheckout = slices.Clone(gittree.NormalizeSparsePaths(spec.SparseCheckout))
	slices.Sort(spec.SparseCheckout)
	spec.SparseCheckout = slices.Compact(spec.SparseCheckout)
	ref := (*manifest.GitRepositoryRef)(spec.Reference)
	return &gitContent{Source: spec.Content(ref.Normalized()), Transport: r.material, Depth: depth}
}

func (r *gitAcquisition) restartFull() error {
	r.options.Filter = ""
	return sourcecache.ErrRestartGit
}

func (r *gitAcquisition) complete(
	ctx context.Context,
	f *Fetcher,
	policyValue *sourcecache.Policy,
	local *store.SourceArtifact,
) (*store.SourceArtifact, error) {
	policy := *policyValue
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("acquire git: %w", err)
	}
	if local != nil {
		return local, nil
	}
	if _, err := f.validateRepo(r.spec, false); err != nil {
		return nil, err
	}
	ref := (*manifest.GitRepositoryRef)(r.spec.Reference)
	if ref.Effective().Kind == commitReference {
		if err := ref.Validate(); err != nil {
			return nil, manifest.NewError(manifest.ErrInput, err, "")
		}
	}
	return f.fetch(ctx, r, &policy)
}

func (f *Fetcher) fetch(
	ctx context.Context, requestValue *gitAcquisition,
	policyValue *sourcecache.Policy,
) (*store.SourceArtifact, error) {
	request, policy := *requestValue, *policyValue
	repo := request.spec
	ref := (*manifest.GitRepositoryRef)(repo.Reference)
	request.route = gitAcquisitionRoute(ref, repo.RecurseSubmodules)
	refLabel := cmp.Or(ref.Label(), "HEAD")
	content := request.content(f.Depth)
	content.work.Scope, request.work, policy.Work = request.work.Attribution(), &content.work, &content.work
	key := sourcecache.GitKey{Content: content, Ref: refLabel, RecurseSubmodules: repo.RecurseSubmodules}
	if ref.Pinned() {
		policy.MaxAge = sourcecache.Forever
	}
	viewOptions := gittree.ViewOptions{Content: content, Sparse: repo.SparseCheckout}
	if repo.Ignore != nil {
		viewOptions.Ignore = *repo.Ignore
	}
	if repo.Composition().Composed() {
		viewOptions.Mode, viewOptions.Ignore = gittree.Checkout, ""
	}
	policy.Timeout = new(repo.OperationTimeout())
	if len(repo.SparseCheckout) > 0 && !repo.RecurseSubmodules {
		request.options.Filter = packp.FilterBlobNone()
	}
	view := gitCacheView{options: viewOptions}
	generation, id, err := f.Cache.Git(ctx, key, &policy, sourcecache.GitOperations{
		List: func(ctx context.Context) plumbing.Hash { return f.listRevision(ctx, &request) },
		Fetch: func(ctx context.Context, storer storage.Storer, worktree billy.Filesystem) (plumbing.Hash, error) {
			view.input = nil
			cloned, hash, err := f.acquireRevision(ctx, storer, worktree, &request)
			if err != nil {
				return plumbing.ZeroHash, err
			}
			if request.options.Filter == "" {
				return hash, nil
			}
			backing := storer.(*filesystem.Storage).Filesystem() //nolint:errcheck // Cache.Git supplies a filesystem storer.
			generation := &sourcecache.GitGeneration{Backing: backing, Worktree: worktree, Commit: hash}
			err = view.open(ctx, generation, true, func(ctx context.Context, wants []plumbing.Hash) error {
				return request.fetchBlobs(ctx, cloned, wants)
			})
			if errors.Is(err, gittree.ErrPrepareBlobs) {
				return plumbing.ZeroHash, request.restartFull()
			}
			if err != nil {
				return plumbing.ZeroHash, manifest.NewError(
					manifest.ErrInput,
					fmt.Errorf("validate git view: %w", err),
					"",
				)
			}
			return hash, nil
		},
		Validate: view.validate,
	})
	if err != nil {
		return gitWarningArtifact(view.input, repo.Named(), repo.URL, refLabel), err
	}
	if err := view.resolve(ctx, generation); err != nil {
		return gitWarningArtifact(view.input, repo.Named(), repo.URL, refLabel), manifest.NewError(
			manifest.ErrInput, err, "",
		)
	}

	return &store.SourceArtifact{
		Kind:     manifest.KindGitRepository,
		URL:      repo.URL,
		Revision: generation.Commit.String(),
		FS:       view.input,
		Key:      id,
		Content:  view.identity,
		Warnings: gitWarnings(view.input, repo.Named(), repo.URL, refLabel),
	}, nil
}

func (f *Fetcher) acquireRevision(
	ctx context.Context,
	storer storage.Storer,
	worktree billy.Filesystem,
	request *gitAcquisition,
) (*git.Repository, plumbing.Hash, error) {
	cloned, err := f.acquire(ctx, storer, worktree, request)
	if request.options.Filter != "" && errors.Is(err, transport.ErrFilterNotSupported) {
		return nil, plumbing.ZeroHash, request.restartFull()
	}
	if err != nil {
		return nil, plumbing.ZeroHash, errors.Join(ctx.Err(), err)
	}
	hash, err := resolveRefHash(cloned, request.spec.Reference, true)
	if err != nil {
		return nil, plumbing.ZeroHash, err
	}
	if worktree == nil {
		return cloned, hash, nil
	}
	if err := checkoutRef(cloned, hash, request.spec.SparseCheckout); err != nil {
		return nil, plumbing.ZeroHash, err
	}
	if err := f.updateSubmodules(ctx, cloned, submoduleOptions{
		auth:  request.auth,
		depth: git.DefaultSubmoduleRecursionDepth,
		work:  request.work,
	}); err != nil {
		return nil, plumbing.ZeroHash, errors.Join(ctx.Err(), err)
	}
	return cloned, hash, nil
}

type gitCacheView struct {
	options   gittree.ViewOptions
	input     *gittree.FS
	identity  string
	validated *sourcecache.GitGeneration
}

func (v *gitCacheView) validate(ctx context.Context, generation *sourcecache.GitGeneration, checkObjects bool) error {
	if err := v.open(ctx, generation, checkObjects, nil); err != nil {
		return manifest.NewError(manifest.ErrInput, fmt.Errorf("validate git view: %w", err), "")
	}
	v.validated = generation
	return nil
}

func (v *gitCacheView) resolve(ctx context.Context, generation *sourcecache.GitGeneration) error {
	if v.validated == generation {
		return nil
	}
	return v.open(ctx, generation, false, nil)
}

func (v *gitCacheView) open(
	ctx context.Context, generation *sourcecache.GitGeneration, checkObjects bool,
	prepare func(context.Context, []plumbing.Hash) error,
) error {
	v.validated = nil
	options := v.options
	options.Worktree, options.CheckObjects, options.PrepareBlobs = generation.Worktree, checkObjects, prepare
	var err error
	v.input, v.identity, err = gittree.New(ctx, generation.Backing, generation.Commit, options)
	return err
}

func gitWarningArtifact(input *gittree.FS, id manifest.NamedResource, repository, ref string) *store.SourceArtifact {
	warnings := gitWarnings(input, id, repository, ref)
	if len(warnings) == 0 {
		return nil
	}
	return &store.SourceArtifact{Warnings: warnings}
}

func gitWarnings(input *gittree.FS, id manifest.NamedResource, repository, ref string) []manifest.Warning {
	if input == nil || len(input.Warnings) == 0 {
		return nil
	}
	var coordinates []string
	if endpoint, err := transport.ParseURL(repository); err == nil {
		endpoint.User = nil
		endpoint.RawQuery, endpoint.Fragment = "", ""
		coordinates = append(coordinates, endpoint.String())
	}
	if ref != "" {
		coordinates = append(coordinates, ref)
	}
	warnings := slices.Clone(input.Warnings)
	for i := range warnings {
		warnings[i].Resource = id
		warnings[i].Detail = append(slices.Clone(warnings[i].Detail), coordinates...)
	}
	return warnings
}

func (f *Fetcher) client(request *gitAcquisition) (*Client, error) {
	return newClient(
		&ClientConfig{Transports: f.GitTransports, Network: f.Network, Material: request.transport},
		request.auth,
	)
}

func (f *Fetcher) acquire(
	ctx context.Context,
	storer storage.Storer,
	worktree billy.Filesystem, requestValue *gitAcquisition,
) (*git.Repository, error) {
	request := *requestValue
	route := request.route
	options := request.options
	client, err := f.client(&request)
	if err != nil {
		return nil, err
	}
	options.ClientOptions = client.options
	requestValue.options.ClientOptions = client.options
	fetch := &git.FetchOptions{
		ClientOptions: client.options, Depth: options.Depth, Tags: git.NoTags, Filter: options.Filter,
	}

	if route.pin {
		repo, initErr := initRemote(storer, worktree, options.URL)
		if initErr != nil {
			return nil, initErr
		}
		fetch.Depth, fetch.RefSpecs = 1, []config.RefSpec{config.RefSpec("+" + route.ref.Value + ":refs/flate/pin")}
		if fetchErr := request.fetchPin(ctx, f, repo, fetch); fetchErr != nil {
			return nil, fetchErr
		}
		return repo, nil
	}
	if request.spec.RecurseSubmodules {
		options.Depth, fetch.Depth = 0, 0
	}
	var specs []config.RefSpec
	if route.spec != "" {
		specs = []config.RefSpec{route.spec}
	}
	if route.clone {
		repo, cloneErr := request.clone(ctx, storer, worktree, &options)
		if cloneErr != nil {
			return nil, cloneErr
		}
		switch route.ref.Kind {
		case namedReference:
		case commitReference:
			specs = []config.RefSpec{fetchAllRefs}
		default:
			return repo, nil
		}
		fetch.Depth, fetch.RefSpecs = 0, specs
		err = request.fetchRevision(ctx, repo, fetch)
		if errors.Is(err, git.NoErrAlreadyUpToDate) {
			err = nil
		}
		return repo, err
	}
	repo, err := initRemote(storer, worktree, options.URL)
	if err != nil {
		return nil, err
	}
	fetch.RefSpecs = specs
	err = request.fetchRevision(ctx, repo, fetch)
	if errors.Is(err, git.NoErrAlreadyUpToDate) {
		err = nil
	}
	return repo, err
}

func (r *gitAcquisition) clone(
	ctx context.Context,
	storer storage.Storer,
	worktree billy.Filesystem,
	options *git.CloneOptions,
) (*git.Repository, error) {
	cloneCtx := ctx
	var cancel context.CancelFunc
	if r.timeout > 0 {
		cloneCtx, cancel = context.WithTimeout(ctx, r.timeout)
	}
	repo, err := git.CloneContext(cloneCtx, storer, worktree, options)
	recordTransfer(r.work, r.protocol, err)
	if cancel != nil {
		cancel()
	}
	if err != nil {
		return nil, fmt.Errorf("clone git repository: %w", err)
	}
	return repo, nil
}

func initRemote(storer storage.Storer, worktree billy.Filesystem, remoteURL string) (*git.Repository, error) {
	repo, err := git.Init(storer, git.WithWorkTree(worktree))
	if err != nil {
		return nil, fmt.Errorf("initialize git repository: %w", err)
	}
	_, err = repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{remoteURL}})
	if err != nil {
		return repo, fmt.Errorf("create git remote: %w", err)
	}
	return repo, nil
}

func (f *Fetcher) validateRepo(repo *manifest.GitRepository, admitted bool) (*url.URL, error) {
	if repo == nil {
		return nil, errors.New("git repository is nil")
	}
	if repo.URL == "" {
		return nil, manifest.NewError(manifest.ErrInput, nil, "missing url")
	}
	endpoint, err := transport.ParseURL(repo.URL)
	if err != nil {
		return nil, manifest.NewError(manifest.ErrInput, fmt.Errorf("parse git endpoint: %w", err), "")
	}
	if f.RestrictSchemes && !admitted {
		// Restricted scp-style remotes require an explicit user.
		allowedSSH := endpoint.Scheme == sshScheme &&
			(endpoint.User.Username() != "" || strings.HasPrefix(repo.URL, "ssh://"))
		if endpoint.Scheme != "https" && !allowedSSH {
			return nil, manifest.NewError(
				manifest.ErrInput,
				nil,
				fmt.Sprintf(
					"url %q uses a scheme not allowed under egress restriction (only https:// and ssh:// remotes are permitted)",
					repo.URL,
				),
			)
		}
	}
	return endpoint, nil
}

func (f *operation) retrySSH(
	ctx context.Context, request *gitAcquisition, policyValue *sourcecache.Policy, endpoint *url.URL,
) (source.PreparedFetch, error) {
	policy := *policyValue
	repo := request.spec
	user := cmp.Or(endpoint.User.Username(), "git")
	prepared := *request
	var conn net.Conn
	var stop func() bool
	result, err := source.AcquireMachine(ctx, &policy, func(preparation context.Context) error {
		auth, opened, keys, err := machineSSHAuthentication(preparation, repo, user)
		conn = opened
		if err != nil {
			return err
		}
		stop = context.AfterFunc(ctx, func() { _ = opened.Close() })
		prepared.auth = auth
		prepared.material = [3]any{request.material, user, keys}
		return nil
	}, func(ctx context.Context, policyValue *sourcecache.Policy, local *store.SourceArtifact) (*store.SourceArtifact, error) {
		policy := *policyValue
		defer stop()
		defer conn.Close()
		return prepared.complete(ctx, f.Fetcher, &policy, local)
	})
	if err != nil {
		if stop != nil {
			stop()
		}
		if conn != nil {
			_ = conn.Close()
		}
	} else {
		result.Close = func() {
			stop()
			_ = conn.Close()
		}
	}
	return result, err
}

func machineSSHAuthentication(
	ctx context.Context, repo *manifest.GitRepository, user string,
) (*gitssh.PublicKeysCallback, net.Conn, []string, error) {
	socket := os.Getenv("SSH_AUTH_SOCK")
	if socket == "" {
		return nil, nil, nil, source.MissingSecretErr(
			manifest.DiagnosticFor(repo.Named(), repo),
			"",
			"SSH agent unavailable",
		)
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", socket)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED) {
			return nil, conn, nil, source.MissingSecretErr(
				manifest.DiagnosticFor(repo.Named(), repo),
				"",
				"SSH agent unavailable",
			)
		}
		return nil, conn, nil, fmt.Errorf("connect SSH agent: %w", err)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	signers, err := agent.NewClient(conn).Signers()
	if err != nil {
		return nil, conn, nil, fmt.Errorf("read SSH agent identities: %w", err)
	}
	if len(signers) == 0 {
		return nil, conn, nil, source.MissingSecretErr(
			manifest.DiagnosticFor(repo.Named(), repo),
			"",
			"SSH agent has no identities",
		)
	}
	homeDir, err := os.UserHomeDir()
	if err != nil {
		return nil, conn, nil, fmt.Errorf("locate SSH known hosts: %w", err)
	}
	callback, err := gitssh.NewKnownHostsCallback(filepath.Join(homeDir, ".ssh", "known_hosts"))
	if err != nil {
		return nil, conn, nil, fmt.Errorf("load SSH known hosts: %w", err)
	}
	auth := &gitssh.PublicKeysCallback{
		User:     user,
		Callback: func() ([]ssh.Signer, error) { return signers, nil },
	}
	auth.HostKeyCallback = callback
	keys := make([]string, len(signers))
	for i, signer := range signers {
		keys[i] = string(ssh.MarshalAuthorizedKey(signer.PublicKey()))
	}
	slices.Sort(keys)
	return auth, conn, keys, nil
}

func (r *gitAcquisition) fetchRevision(ctx context.Context, repo *git.Repository, fetch *git.FetchOptions) error {
	fetchCtx := ctx
	if r.timeout > 0 {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithTimeout(ctx, r.timeout)
		defer cancel()
	}
	err := repo.FetchContext(fetchCtx, fetch)
	recordTransfer(r.work, r.protocol, err)
	if err != nil {
		return fmt.Errorf("fetch revision: %w", err)
	}
	return nil
}

func (r *gitAcquisition) fetchPin(
	ctx context.Context,
	f *Fetcher,
	repo *git.Repository,
	fetch *git.FetchOptions,
) error {
	err := r.fetchRevision(ctx, repo, fetch)
	if errors.Is(err, transport.ErrFilterNotSupported) {
		return err
	}
	if err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
			sourcecache.CredentialsUnavailable(err) {
			return err
		}
		if _, loaded := f.fallback.LoadOrStore(r.options.URL, struct{}{}); !loaded {
			slog.Debug("git: exact commit fetch refused; fetching full history", "url", r.options.URL)
		}
		fetch.Depth, fetch.RefSpecs = 0, []config.RefSpec{fetchAllRefs}
		if err := r.fetchRevision(ctx, repo, fetch); err != nil && !errors.Is(err, git.NoErrAlreadyUpToDate) {
			return err
		}
	}
	return nil
}

type gitContent struct {
	Source, Transport any
	Depth             int
	work              manifest.AcquisitionWork
}
