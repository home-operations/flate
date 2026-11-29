package cache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/memfs"
	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	objectcache "github.com/go-git/go-git/v6/plumbing/cache"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"github.com/google/uuid"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/home-operations/flate/pkg/manifest"
)

// GitKey identifies a Git family, its normalized requested ref and recursion policy.
// Content MUST include the effective credentials used by the producer.
type GitKey struct {
	Content           any
	Ref               string
	RecurseSubmodules bool
}

// GitGeneration retains sealed object backing and any upstream recursive checkout.
// Every reader MUST construct its own storer; publication retains no producer handles.
type GitGeneration struct {
	Backing  billy.Filesystem
	Worktree billy.Filesystem
	Commit   plumbing.Hash
	id       string
}

// ErrRestartGit discards one unpublished generation before retry classification.
var ErrRestartGit = errors.New("restart Git acquisition")

// GitOperations supplies the remote operations and validates the retained backing before publication.
type GitOperations struct {
	Fetch    func(context.Context, storage.Storer, billy.Filesystem) (plumbing.Hash, error)
	List     func(context.Context) plumbing.Hash
	Validate func(ctx context.Context, generation *GitGeneration, checkObjects bool) error
}

type gitProducer struct {
	key GitKey
}

func (p gitProducer) identity() string {
	return manifest.Fingerprint(acquisitionContent{Git: p.key})
}

// Git acquires an immutable generation through the common freshness and publication path.
// Its acquisition identity is empty on failure.
func (c *Cache) Git(
	ctx context.Context,
	key GitKey,
	policyValue *Policy,
	ops GitOperations,
) (*GitGeneration, string, error) {
	policy := *policyValue
	producer := gitProducer{key: key}
	callbacks := acquisitionCallbacks{produce: func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
		return producer.produce(ctx, c, staged, &ops)
	}}
	if ops.List != nil {
		callbacks.revalidate = func(ctx context.Context, c *Cache, staged *payload) (*entry, error) {
			return producer.revalidate(ctx, c, staged, &ops)
		}
	}
	e, id, err := c.acquire(ctx, new(acquireKey{producer: producer}), &policy, callbacks)
	if err != nil {
		return nil, "", err
	}
	return e.git, id, nil
}

func (p gitProducer) revalidate(ctx context.Context, c *Cache, staged *payload, ops *GitOperations) (*entry, error) {
	previous, err := (ProducerInput{cache: c, payload: staged}).previousEntry(ctx)
	if err != nil {
		return nil, err
	}
	if previous == nil {
		if staged.disk == nil {
			return nil, nil //nolint:nilnil // Memory acquisition has no other copies to recover.
		}
		available, err := c.hasGitCopies(staged.key.id)
		if err != nil || !available {
			return nil, err
		}
	}
	listCtx := ctx
	if timeout := staged.key.policy.Timeout; timeout != nil {
		var cancel context.CancelFunc
		listCtx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	if listCtx.Err() != nil {
		return nil, ctx.Err()
	}
	hash := ops.List(listCtx)
	if listCtx.Err() != nil || hash.IsZero() {
		return nil, ctx.Err()
	}
	recovery := gitRecovery{producer: p, cache: c, ops: ops, commit: hash}
	return recovery.recover(ctx, staged, "")
}

func (c *Cache) hasGitCopies(acquisition string) (bool, error) {
	dirs, err := fs.ReadDir(c.root.FS(), generationPath(acquisition))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read git acquisition: %w", err)
	}
	for _, dir := range dirs {
		if !isGitRevisionDir(dir) {
			continue
		}
		f, err := c.root.Open(generationPath(acquisition + "/" + dir.Name()))
		if err != nil {
			return false, fmt.Errorf("open git copy directory: %w", err)
		}
		var found bool
		for err == nil && !found {
			copies, readErr := f.ReadDir(1)
			err = readErr
			found = len(copies) != 0 && isGitCopyDir(copies[0])
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if readErr := errors.Join(err, f.Close()); readErr != nil {
			return false, readErr
		}
		if found {
			return true, nil
		}
	}
	return false, nil
}

type gitRecovery struct {
	producer gitProducer
	cache    *Cache
	ops      *GitOperations
	commit   plumbing.Hash
}

func (r *gitRecovery) recover(ctx context.Context, staged *payload, private string) (*entry, error) {
	previous := staged.previous
	if previous != nil && retainGitGeneration(ctx, r.ops, previous.git, r.commit) {
		return staged.complete(ctx, r.cache, &ProducerResult{Descriptor: previous.descriptor, Unchanged: true})
	}
	if staged.disk == nil {
		return nil, ctx.Err()
	}
	commitDir := gitCommitDir(staged.key.id, r.commit)
	excluded := ""
	if previous != nil && previous.git != nil {
		excluded = previous.git.id
	}
	g, err := r.findCopy(ctx, commitDir, excluded)
	if err != nil {
		return nil, err
	}
	if g != nil {
		return r.producer.markGeneration(ctx, staged, g)
	}
	g, err = r.findCopy(ctx, gitStagingDir(staged.key.id), private)
	if g == nil || err != nil {
		return nil, err
	}
	g, err = r.producer.install(ctx, staged, g.id, r.commit)
	if err != nil {
		return nil, err
	}
	return r.producer.markGeneration(ctx, staged, g)
}

func (p gitProducer) produce(ctx context.Context, c *Cache, staged *payload, ops *GitOperations) (*entry, error) {
	if _, err := (ProducerInput{cache: c, payload: staged}).previousEntry(ctx); err != nil {
		return nil, err
	}
	e, err := p.fetchGeneration(ctx, c, staged, ops.Fetch)
	if errors.Is(err, ErrRestartGit) {
		if discardErr := discardGitStaging(staged); discardErr != nil {
			return nil, discardErr
		}
		e, err = p.fetchGeneration(ctx, c, staged, ops.Fetch)
		if errors.Is(err, ErrRestartGit) {
			return nil, newProducerError(err)
		}
	}
	if err != nil {
		return nil, err
	}
	g := e.git
	// A failed or unavailable listing leaves the fetched revision as the recovery key.
	if !g.Commit.IsZero() {
		recovery := gitRecovery{producer: p, cache: c, ops: ops, commit: g.Commit}
		recovered, recoverErr := recovery.recover(ctx, staged, g.id)
		if recoverErr != nil || recovered != nil {
			return recovered, recoverErr
		}
	}
	if validateErr := validateGitGeneration(ctx, ops, g, staged.disk != nil); validateErr != nil {
		return nil, validateErr
	}
	if staged.disk != nil {
		// Recovery owns the validated copy even if installation or tagging fails.
		staged.discard = nil
		g, err = p.install(ctx, staged, g.id, g.Commit)
		if err != nil {
			return nil, err
		}
	}
	return p.markGeneration(ctx, staged, g)
}

func (p gitProducer) markGeneration(ctx context.Context, staged *payload, g *GitGeneration) (*entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e := &entry{git: g, descriptor: ocispec.Descriptor{Annotations: map[string]string{
		prefix + "revision": g.Commit.String(), prefix + "git-ref": p.key.Ref, prefix + "git-generation": g.id,
	}}}
	if _, err := io.WriteString(staged, g.id); err != nil {
		return nil, err //nolint:wrapcheck // The publisher classifies marker write errors.
	}
	return e, nil
}

func (p gitProducer) fetchGeneration(
	ctx context.Context,
	c *Cache,
	staged *payload,
	fetch func(context.Context, storage.Storer, billy.Filesystem) (plumbing.Hash, error),
) (*entry, error) {
	e, err := p.prepareGeneration(c, staged)
	if err != nil {
		return nil, err
	}
	g := e.git
	storer := filesystem.NewStorageWithOptions(g.Backing, objectcache.NewObjectLRU(0), filesystem.Options{})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, errors.Join(ctxErr, storer.Close())
	}
	hash, err := fetch(ctx, storer, g.Worktree)
	closeErr := storer.Close()
	if errors.Is(err, ErrRestartGit) {
		if closeErr != nil {
			return nil, closeErr //nolint:wrapcheck // A storage failure takes precedence over the restart signal.
		}
		return nil, ErrRestartGit
	}
	if err != nil {
		if closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
		return nil, newProducerError(err)
	}
	if joinErr := errors.Join(closeErr, ctx.Err()); joinErr != nil {
		return nil, joinErr
	}
	g.Commit = hash
	return e, nil
}

func retainGitGeneration(ctx context.Context, ops *GitOperations, retained *GitGeneration, hash plumbing.Hash) bool {
	if retained == nil || hash.IsZero() || retained.Commit != hash || ctx.Err() != nil {
		return false
	}
	if retained.Worktree != nil {
		storer := filesystem.NewStorageWithOptions(retained.Backing, objectcache.NewObjectLRU(0), filesystem.Options{})
		checkout := gitCheckout{storer: storer, files: retained.Worktree}
		if !checkout.complete(ctx, int(git.DefaultSubmoduleRecursionDepth), hash) {
			return false
		}
	}
	return validateGitGeneration(ctx, ops, retained, true) == nil
}

func completeGitCheckout(ctx context.Context, repo *git.Repository, depth int) bool {
	worktree, err := repo.Worktree()
	if err != nil {
		return false
	}
	idx, err := repo.Storer.Index()
	if err != nil || idx.ModTime.IsZero() {
		return false
	}
	// The index records sparse omissions. A filesystem walk alone cannot detect missing files.
	input := worktree.Filesystem()
	for _, item := range idx.Entries {
		if item.SkipWorktree || item.Mode == filemode.Submodule {
			continue
		}
		if _, statErr := input.Lstat(item.Name); statErr != nil || ctx.Err() != nil {
			return false
		}
	}
	if depth < 0 {
		return true
	}
	modules, err := worktree.Submodules()
	if err != nil {
		return false
	}
	for _, module := range modules {
		cfg := module.Config()
		child, err := repo.Storer.Module(cfg.Name)
		if err != nil {
			return false
		}
		files, err := input.Chroot(cfg.Path)
		if err != nil {
			return false
		}
		checkout := gitCheckout{storer: child, files: files}
		if !checkout.complete(ctx, depth-1, plumbing.ZeroHash) {
			return false
		}
	}
	return true
}

type gitCheckout struct {
	storer storage.Storer
	files  billy.Filesystem
}

func (g gitCheckout) complete(ctx context.Context, depth int, hash plumbing.Hash) bool {
	repo, err := git.Open(g.storer, g.files)
	if err != nil {
		if closer, ok := g.storer.(io.Closer); ok {
			_ = closer.Close()
		}
		return false
	}
	if !hash.IsZero() {
		head, err := repo.Head()
		if err != nil || head.Hash() != hash {
			_ = repo.Close()
			return false
		}
	}
	complete := completeGitCheckout(ctx, repo, depth)
	return repo.Close() == nil && complete
}

func validateGitGeneration(ctx context.Context, ops *GitOperations, g *GitGeneration, checkObjects bool) error {
	if ops.Validate != nil {
		if err := ops.Validate(ctx, g, checkObjects); err != nil {
			return newProducerError(err)
		}
	}
	return ctx.Err()
}

func discardGitStaging(staged *payload) error {
	if staged.discard == nil {
		return nil
	}
	if err := staged.discard(); err != nil {
		return err
	}
	staged.discard = nil
	return nil
}

func (p gitProducer) install(
	ctx context.Context,
	staged *payload,
	private string,
	hash plumbing.Hash,
) (*GitGeneration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := staged.disk
	commitDir := gitCommitDir(staged.key.id, hash)
	id := commitDir + "/" + filepath.Base(private)
	if err := c.root.MkdirAll(generationPath(commitDir), cacheDirectoryMode); err != nil {
		return nil, fmt.Errorf("create git commit directory: %w", err)
	}
	if err := c.root.Rename(generationPath(private), generationPath(id)); err != nil {
		return nil, fmt.Errorf("install git generation: %w", err)
	}
	return p.openBacking(c, id, hash), nil
}

func (p gitProducer) prepareGeneration(c *Cache, staged *payload) (*entry, error) {
	if staged.disk == nil {
		g := &GitGeneration{id: uuid.NewString(), Backing: memfs.New()}
		if p.key.RecurseSubmodules {
			g.Worktree = memfs.New()
		}
		return &entry{git: g}, nil
	}
	id := gitStagingDir(staged.key.id) + "/" + uuid.NewString()
	path := generationPath(id)
	staged.discard = func() error { return c.root.RemoveAll(path) }
	if err := c.root.MkdirAll(gitObjectsPath(path), cacheDirectoryMode); err != nil {
		return nil, fmt.Errorf("create git object directory: %w", err)
	}
	if p.key.RecurseSubmodules {
		if err := c.root.MkdirAll(gitWorktreePath(path), cacheDirectoryMode); err != nil {
			return nil, fmt.Errorf("create git worktree directory: %w", err)
		}
	}
	return &entry{git: p.openBacking(c, id, plumbing.ZeroHash)}, nil
}

func (p gitProducer) openBacking(c *Cache, id string, hash plumbing.Hash) *GitGeneration {
	path := generationPath(id)
	g := &GitGeneration{
		id: id, Commit: hash, Backing: osfs.New(filepath.Join(c.root.Name(), gitObjectsPath(path))),
	}
	if p.key.RecurseSubmodules {
		g.Worktree = osfs.New(filepath.Join(c.root.Name(), gitWorktreePath(path)))
	}
	return g
}

func (r *gitRecovery) findCopy(ctx context.Context, dir, excluded string) (*GitGeneration, error) {
	copies, err := fs.ReadDir(r.cache.root.FS(), generationPath(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("read git copies: %w", err)
	}
	for _, candidate := range copies {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		id := dir + "/" + candidate.Name()
		if id == excluded || !isGitCopyDir(candidate) {
			continue
		}
		g, err := r.producer.loadCopy(r.cache, id, r.commit)
		if err != nil {
			return nil, err
		}
		if retainGitGeneration(ctx, r.ops, g, r.commit) {
			return g, nil
		}
	}
	return nil, ctx.Err()
}

//nolint:gocritic // A value descriptor preserves its snapshot without allocating through the dynamic producer interface.
func (p gitProducer) restore(_ context.Context, c *Cache, desc ocispec.Descriptor, e *entry) error {
	if e.git != nil {
		return nil
	}
	resolved := e.resolved
	e.resolved = time.Time{}
	a := desc.Annotations
	id := a[prefix+"git-generation"]
	copyID, valid := gitMarkerCopy(id, &desc)
	if !valid || copyID.acquisition != p.identity() ||
		copyID.revision != a[prefix+"revision"] || a[prefix+"git-ref"] != p.key.Ref {
		return nil
	}
	g, err := p.loadCopy(c, id, plumbing.NewHash(copyID.revision))
	if g != nil {
		e.git, e.resolved = g, resolved
	}
	return err
}

func (p gitProducer) loadCopy(c *Cache, id string, hash plumbing.Hash) (*GitGeneration, error) {
	path := generationPath(id)
	dirs := [2]string{gitObjectDataPath(path)}
	count := 1
	if p.key.RecurseSubmodules {
		dirs[1], count = gitWorktreePath(path), 2
	}
	for _, dir := range dirs[:count] {
		info, err := c.root.Stat(dir)
		if errors.Is(err, fs.ErrNotExist) || err == nil && !info.IsDir() {
			return nil, nil //nolint:nilnil // An incomplete copy is a cache miss.
		}
		if err != nil {
			return nil, fmt.Errorf("inspect git copy: %w", err)
		}
	}
	g := p.openBacking(c, id, hash)
	storer := filesystem.NewStorageWithOptions(g.Backing, objectcache.NewObjectLRU(0), filesystem.Options{})
	commit, err := object.GetCommit(storer, hash)
	if err == nil {
		_, err = commit.Tree()
	}
	closeErr := storer.Close()
	if errors.Is(err, plumbing.ErrObjectNotFound) || errors.Is(err, io.EOF) {
		return nil, closeErr //nolint:wrapcheck // An absent copy does not mask storer close failure.
	}
	if loadErr := errors.Join(err, closeErr); loadErr != nil {
		return nil, loadErr
	}
	return g, nil
}
