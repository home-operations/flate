package change

import (
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"sync"

	"github.com/go-git/go-git/v6/plumbing"

	"golang.org/x/sync/errgroup"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type hashJob struct {
	name         string
	present      [2]bool
	changed      bool
	readRequired bool
}

func hashJobs(ctx context.Context, inputs [2]*store.SourceArtifact, jobs []hashJob) error {
	var sources [2]*gittree.FS
	for side, input := range inputs {
		source, native := input.FS.(*gittree.FS)
		if !native {
			var err error
			source, _, err = gittree.New(
				ctx, nil, plumbing.ZeroHash,
				gittree.ViewOptions{Mode: gittree.Direct, Current: input.FS},
			)
			if err != nil {
				return err
			}
		}
		sources[side] = source
	}
	hg, hashCtx := errgroup.WithContext(ctx)
	const hashWorkers = 8
	for worker := range min(hashWorkers, len(jobs)) {
		hg.Go(func() error {
			for i := worker; i < len(jobs); i += hashWorkers {
				if err := hashCtx.Err(); err != nil {
					return fmt.Errorf("context: %w", err)
				}
				if err := jobs[i].compare(hashCtx, sources); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := hg.Wait(); err != nil {
		return fmt.Errorf("wait: %w", err)
	}
	return nil
}

func (j *hashJob) compare(ctx context.Context, sources [2]*gittree.FS) error {
	if j.readRequired {
		// Known changes still need complete reads to surface checkout errors.
		var sums [2][sha256.Size]byte
		for side, source := range sources {
			if !j.present[side] {
				continue
			}
			sum, err := j.readCandidate(ctx, source)
			if err != nil {
				return manifest.NewError(manifest.ErrInput, err, "")
			}
			sums[side] = sum
		}
		j.changed = j.changed || sums[0] != sums[1]
		return nil
	}
	var identities [2]string
	for side, source := range sources {
		identity, err := source.FreshRegular(ctx, j.name)
		if err != nil {
			return err
		}
		if identity == "" {
			return fmt.Errorf("read %s: %w", j.name, fs.ErrNotExist)
		}
		identities[side] = identity
	}
	j.changed = identities[0] != identities[1]
	return nil
}

type hashBuffer struct {
	hash  hash.Hash
	bytes [32 * 1024]byte
	sum   [sha256.Size]byte
}

var hashBuffers = sync.Pool{New: func() any {
	return &hashBuffer{hash: sha256.New()}
}}

func (j *hashJob) readCandidate(ctx context.Context, input fs.FS) ([sha256.Size]byte, error) {
	if err := ctx.Err(); err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("context: %w", err)
	}
	f, err := input.Open(j.name)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("open %s: %w", j.name, err)
	}
	defer func() { _ = f.Close() }()
	buf := hashBuffers.Get().(*hashBuffer) //nolint:errcheck // The pool stores only hashBuffer pointers.
	defer hashBuffers.Put(buf)
	h := buf.hash
	h.Reset()
	for {
		if err := ctx.Err(); err != nil {
			return [sha256.Size]byte{}, fmt.Errorf("context: %w", err)
		}
		n, err := f.Read(buf.bytes[:])
		if localErr := ctx.Err(); localErr != nil {
			return [sha256.Size]byte{}, fmt.Errorf("context: %w", localErr)
		}
		if n > 0 && !j.changed {
			_, _ = h.Write(buf.bytes[:n])
		}
		if err == io.EOF { //nolint:errorlint // io.Reader requires an unwrapped EOF; preserve other read errors.
			break
		}
		if err != nil {
			return [sha256.Size]byte{}, fmt.Errorf("read %s: %w", j.name, err)
		}
	}
	if j.changed {
		return [sha256.Size]byte{}, nil
	}
	h.Sum(buf.sum[:0])
	return buf.sum, nil
}
