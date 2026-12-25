package testfixture

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/opencontainers/go-digest"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFixture_CacheFailureReplay(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	s := &plan.Schema
	failure := &CacheFailure{
		Cache: "default", Repository: "https://charts.example.invalid", Chart: "demo", Version: "0.1.0", Attempts: 12,
	}
	s.Overlays = append(s.Overlays, Overlay{Name: "failure", Operations: []Operation{{CacheFailure: failure}}})

	f := PrepareGenerated(t, plan).Materialize(t)
	key := cacheFailureKey(t, failure)
	for range 2 {
		f.Restore(t)
		root := f.Cache(t, &Invocation{})
		c, err := sourcecache.New(t.Context(), root)
		assert.NoError(t, err)
		_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{},
			func(_ context.Context, target sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
				const payload = "last-good chart"
				_, writeErr := target.Write([]byte(payload))
				return sourcecache.ProducerResult{
					Digest: digest.FromString(payload), Size: int64(len(payload)),
					Annotations: map[string]string{
						"flate.chart-version": "0.1.0",
						"flate.chart-url":     "https://charts.example.invalid/demo-0.1.0.tgz",
					},
				}, writeErr
			})
		assert.NoError(t, err)
		assert.NoError(t, c.Close())
		f.Edit(t, Step{Edit: &Operation{Overlay: "failure"}})
		c, err = sourcecache.New(t.Context(), root)
		assert.NoError(t, err)
		_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{},
			func(context.Context, sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
				t.Fatal("capped replay invoked the producer")
				return sourcecache.ProducerResult{}, nil
			})
		terminal, ok := errors.AsType[*sourcecache.TerminalError](err)
		if !ok || terminal.Attempted || !errors.Is(err, manifest.ErrFlux) || !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("declared failure lost its cached classification: %v", err)
		}
		assert.NoError(t, c.Close())
	}

	t.Run("commit overlay", func(t *testing.T) {
		t.Parallel()
		plan := fixtureSource()
		s := &plan.Schema
		s.Overlays[0].Operations = []Operation{{CacheFailure: failure}}

		scenario := PrepareGenerated(t, plan)
		f := scenario.Materialize(t)
		other := scenario.Materialize(t)
		for range 2 {
			f.StartReplay(t)
			c, err := sourcecache.New(t.Context(), f.CachePath(failure.Cache))
			assert.NoError(t, err)
			_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{},
				func(context.Context, sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
					t.Fatal("replay lost the cache seed")
					return sourcecache.ProducerResult{}, nil
				})
			terminal, ok := errors.AsType[*sourcecache.TerminalError](err)
			if !ok || terminal.Attempted || !errors.Is(err, manifest.ErrFlux) || !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("declared failure lost its cached classification: %v", err)
			}
			assert.NoError(t, c.Close())
			assert.NoError(t, os.RemoveAll(f.CachePath(failure.Cache)))
			_, err = os.Stat(other.CachePath(failure.Cache))
			assert.NoError(t, err)
		}
	})
}
