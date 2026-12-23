package cache

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/gofrs/flock"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
)

// SweepOpts tunes Sweep's behavior.
type SweepOpts struct {
	// MaxAge retires named tags whose payload mtime predates now-MaxAge.
	// Coalesced access timestamps allow one second of retention grace.
	// Zero disables age retirement; unreachable Git generations are always collected.
	MaxAge time.Duration
	// DryRun reports the selection without locking or changing the cache.
	DryRun bool
}

// SweepResult summarizes Sweep's selection and any failures applying it.
type SweepResult struct {
	// Removed lists selected tags and absolute Git-generation paths, sorted together.
	Removed []string
	// Bytes counts selected Git-generation bytes only. Upstream graph GC decides
	// blob reclamation; dry-run does not estimate reclaimed blob bytes.
	Bytes int64
	// Errors aggregates failures applying the selection.
	Errors []error
}

// Sweep retires unused named tags and collects unreachable Git generations.
// Destructive sweeps require exclusive store ownership; dry-run never writes.
func Sweep(ctx context.Context, root string, opts SweepOpts) (SweepResult, error) {
	var res SweepResult
	if err := ctx.Err(); err != nil {
		return res, &Error{err}
	}
	if root == "" {
		return res, &Error{errors.New("sweep: empty cache root")}
	}
	if opts.MaxAge < 0 {
		return res, &Error{errors.New("sweep: max age must be non-negative")}
	}
	if _, err := os.Stat(root); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return res, nil
		}
		return res, &Error{fmt.Errorf("stat sweep root: %w", err)}
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return res, &Error{fmt.Errorf("resolve sweep root: %w", err)}
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		return res, &Error{fmt.Errorf("open sweep root: %w", err)}
	}
	defer func() { _ = r.Close() }()
	if _, statErr := r.Stat(ociDir); statErr != nil {
		if errors.Is(statErr, fs.ErrNotExist) {
			return res, nil
		}
		return res, &Error{fmt.Errorf("stat store: %w", statErr)}
	}
	if !opts.DryRun {
		lock := flock.New(filepath.Join(r.Name(), ociLock), flock.SetPermissions(privateFileMode))
		defer func() { _ = lock.Close() }()
		locked, tryLockErr := lock.TryLock()
		if tryLockErr != nil {
			return res, &Error{fmt.Errorf("lock sweep store: %w", tryLockErr)}
		}
		if !locked {
			return res, &Error{errors.New("sweep: store is busy")}
		}
	}
	selection, err := selectSweep(ctx, r, opts.MaxAge)
	if err != nil {
		return res, err
	}
	res = selection.result
	if opts.DryRun {
		return res, nil
	}
	return selection.apply(ctx)
}

// Selection MUST finish every read before maintenance opens a writable store.
type sweepSelection struct {
	root        *os.Root
	store       *oci.ReadOnlyStore
	retained    map[string]struct{}
	seen        map[digest.Digest]bool
	result      SweepResult
	tags        []string
	generations []string
	gitDirs     []string
}

func (s *sweepSelection) apply(ctx context.Context) (SweepResult, error) {
	res, r := s.result, s.root
	if err := ctx.Err(); err != nil {
		return res, &Error{err}
	}
	writable, err := oci.NewWithContext(ctx, filepath.Join(r.Name(), ociDir))
	if err != nil {
		return res, &Error{fmt.Errorf("open sweep store: %w", err)}
	}
	writable.AutoSaveIndex = false
	for _, tag := range s.tags {
		if err := ctx.Err(); err != nil {
			return res, &Error{err}
		}
		if err := writable.Untag(ctx, tag); err != nil {
			res.Errors = append(res.Errors, fmt.Errorf("untag %q: %w", tag, err))
		}
	}
	// Failed retirement may leave a selected generation reachable.
	if len(res.Errors) > 0 {
		return res, nil
	}
	// A canceled GC may already have deleted some blobs. Only retained tags
	// may be visible on disk before allowing ORAS to start reclamation.
	if _, err := publishIndex(ctx, r, writable); err != nil {
		if ctx.Err() != nil {
			return res, &Error{err}
		}
		res.Errors = append(res.Errors, fmt.Errorf("save swept index: %w", err))
		return res, nil
	}
	if err := writable.GC(ctx); err != nil {
		if ctx.Err() != nil {
			return res, &Error{err}
		}
		res.Errors = append(res.Errors, fmt.Errorf("collect store blobs: %w", err))
		return res, nil
	}
	return s.collectGit(ctx)
}

func (s *sweepSelection) collectGit(ctx context.Context) (SweepResult, error) {
	res, r := s.result, s.root
	for _, path := range s.generations {
		if err := ctx.Err(); err != nil {
			return res, &Error{err}
		}
		if err := r.RemoveAll(path); err != nil {
			res.Errors = append(res.Errors, fmt.Errorf("remove git generation: %w", err))
		}
	}
	if len(res.Errors) == 0 {
		for _, path := range s.gitDirs {
			if err := ctx.Err(); err != nil {
				return res, &Error{err}
			}
			if err := r.Remove(path); err != nil {
				res.Errors = append(res.Errors, fmt.Errorf("remove empty git lookup directory: %w", err))
			}
		}
	}
	return res, nil
}

func selectSweep(ctx context.Context, r *os.Root, maxAge time.Duration) (sweepSelection, error) {
	fsys, err := fs.Sub(r.FS(), ociDir)
	if err != nil {
		return sweepSelection{}, &Error{fmt.Errorf("open store: %w", err)}
	}
	store, err := oci.NewFromFS(ctx, fsys)
	if err != nil {
		return sweepSelection{}, &Error{fmt.Errorf("read sweep store: %w", err)}
	}
	selection := sweepSelection{
		root:     r,
		store:    store,
		retained: make(map[string]struct{}),
		seen:     make(map[digest.Digest]bool),
	}
	var tags []string
	if tagsErr := store.Tags(ctx, "", func(names []string) error {
		tags = append(tags, names...)
		return nil
	}); tagsErr != nil {
		return sweepSelection{}, &Error{fmt.Errorf("list sweep tags: %w", tagsErr)}
	}
	cutoff := time.Time{}
	if maxAge > 0 {
		cutoff = time.Now().Add(-maxAge).Add(-accessInterval)
	}
	for _, tag := range tags {
		if selectErr := selection.selectTag(ctx, tag, cutoff); selectErr != nil {
			return sweepSelection{}, selectErr
		}
	}

	entries, err := fs.ReadDir(r.FS(), generationPath(""))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return sweepSelection{}, &Error{fmt.Errorf("read git generations: %w", err)}
	}
	for _, acquisition := range entries {
		if !acquisition.IsDir() || !validGitAcquisition(acquisition.Name()) {
			continue
		}
		if err := selection.selectGitAcquisition(ctx, acquisition.Name()); err != nil {
			return sweepSelection{}, &Error{err}
		}
	}

	if err := ctx.Err(); err != nil {
		return sweepSelection{}, &Error{err}
	}
	selection.result.Removed = append(selection.result.Removed, selection.tags...)
	for _, path := range selection.generations {
		selection.result.Removed = append(selection.result.Removed, filepath.Join(r.Name(), path))
	}
	slices.Sort(selection.result.Removed)
	return selection, nil
}

func (s *sweepSelection) visit(ctx context.Context, descValue *ocispec.Descriptor, keep bool) error {
	desc := *descValue
	if err := ctx.Err(); err != nil {
		return err
	}
	if id := desc.Annotations[prefix+"git-generation"]; id != "" {
		if _, valid := gitMarkerCopy(id, &desc); !valid {
			return fmt.Errorf("invalid git generation %q", id)
		}
		if keep {
			s.retained[id] = struct{}{}
		}
	}
	// Retained paths MUST revisit nodes first reached from a retiring tag.
	if kept, ok := s.seen[desc.Digest]; ok && (kept || !keep) {
		return nil
	}
	s.seen[desc.Digest] = keep
	if err := desc.Digest.Validate(); err != nil {
		return fmt.Errorf("validate cache payload digest: %w", err)
	}
	if _, err := s.root.Stat(blobPath(desc.Digest)); err != nil {
		return err //nolint:wrapcheck // sweepSelection.visit forwards the payload Stat PathError with its digest path.
	}
	children, err := content.Successors(ctx, s.store, desc)
	if err != nil {
		return fmt.Errorf("read cache successors: %w", err)
	}
	for _, child := range children {
		if err := s.visit(ctx, &child, keep); err != nil {
			return err
		}
	}
	return nil
}

func (s *sweepSelection) selectTag(ctx context.Context, tag string, cutoff time.Time) error {
	desc, resolveErr := s.store.Resolve(ctx, tag)
	if resolveErr != nil {
		return &Error{fmt.Errorf("resolve sweep tag %q: %w", tag, resolveErr)}
	}
	if validateErr := desc.Digest.Validate(); validateErr != nil {
		return &Error{fmt.Errorf("validate sweep tag %q: %w", tag, validateErr)}
	}
	info, resolveErr := s.root.Stat(blobPath(desc.Digest))
	if resolveErr != nil {
		return &Error{fmt.Errorf("stat sweep tag %q: %w", tag, resolveErr)}
	}
	keep := cutoff.IsZero() || info.ModTime().After(cutoff)
	if visitErr := s.visit(ctx, &desc, keep); visitErr != nil {
		return &Error{fmt.Errorf("walk sweep tag %q: %w", tag, visitErr)}
	}
	if !keep {
		s.tags = append(s.tags, tag)
	}
	return nil
}

func (s *sweepSelection) selectGitAcquisition(ctx context.Context, acquisition string) error {
	path := generationPath(acquisition)
	dirs, err := fs.ReadDir(s.root.FS(), path)
	if err != nil {
		return fmt.Errorf("read git acquisition: %w", err)
	}
	removed := 0
	for _, dir := range dirs {
		if !isGitRevisionDir(dir) {
			continue
		}
		empty, err := s.selectGitCopies(ctx, acquisition+"/"+dir.Name())
		if err != nil {
			return err
		}
		if empty {
			removed++
		}
	}
	if removed == len(dirs) {
		s.gitDirs = append(s.gitDirs, path)
	}
	return nil
}

func (s *sweepSelection) selectGitCopies(ctx context.Context, dir string) (bool, error) {
	path := generationPath(dir)
	copies, err := fs.ReadDir(s.root.FS(), path)
	if err != nil {
		return false, fmt.Errorf("read git copies: %w", err)
	}
	before := len(s.generations)
	for _, candidate := range copies {
		if !isGitCopyDir(candidate) {
			continue
		}
		id := dir + "/" + candidate.Name()
		if _, keep := s.retained[id]; keep {
			continue
		}
		if err := s.selectGeneration(ctx, generationPath(id)); err != nil {
			return false, err
		}
	}
	if len(s.generations)-before != len(copies) {
		return false, nil
	}
	s.gitDirs = append(s.gitDirs, path)
	return true, nil
}

func (s *sweepSelection) selectGeneration(ctx context.Context, path string) error {
	if err := fs.WalkDir(s.root.FS(), path, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !d.IsDir() {
			info, err := d.Info()
			if err != nil {
				return fmt.Errorf("inspect cache generation entry: %w", err)
			}
			s.result.Bytes += info.Size()
		}
		return nil
	}); err != nil {
		return &Error{fmt.Errorf("size git generation: %w", err)}
	}
	s.generations = append(s.generations, path)
	return nil
}
