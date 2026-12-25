package harness

import (
	"context"
	"errors"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

//nolint:paralleltest // CLI invocations replace process-wide state.
func TestCase_TerminalReplayKeepsNonAttemptClassification(t *testing.T) {
	plan, want, _ := fluxgen.GenerateEntryPackages(t, fluxgen.TerminalChart)
	fixture := OpenGenerated(t, plan, time.Now().Add(time.Minute))
	failure := plan.Schema.Overlays[0].Operations[0].CacheFailure
	repository := &manifest.HelmRepository{}
	repository.URL = failure.Repository
	chart := &manifest.HelmChartSource{}
	chart.Chart, chart.Version = failure.Chart, failure.Version
	material, err := source.ResolveTransport(nil, manifest.DiagnosticFor(repository.Named(), repository), nil)
	assert.NoError(t, err)
	key := sourcecache.BlobKey{
		Content: struct{ Repository, Chart, Transport any }{
			repository.Content(), chart.Content(), material.Identity(nil),
		},
		Required: []string{"chart-version", "chart-url"},
	}
	var previous []Result
	for range 2 {
		got := fixture.run(t, nil, firstReplay)
		CheckModelDocuments(t, got, want)
		if previous != nil {
			checkResults(t, previous, got, true)
		}
		previous = got
		c, err := sourcecache.New(t.Context(), fixture.fixture.CachePath(failure.Cache))
		assert.NoError(t, err)
		_, _, _, err = c.Blob(t.Context(), key, &sourcecache.Policy{},
			func(context.Context, sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
				t.Fatal("fresh replay invoked the producer")
				return sourcecache.ProducerResult{}, nil
			})
		terminal, ok := errors.AsType[*sourcecache.TerminalError](err)
		if !ok || terminal.Attempted || !errors.Is(err, manifest.ErrFlux) || !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("fresh replay lost its non-attempt classification: %v", err)
		}
		assert.NoError(t, c.Close())
	}
}

//nolint:paralleltest // The fixture replaces process-wide environment and transports.
func TestCase_FailedOwnerDoesNotAdmitRawReleases(t *testing.T) {
	plan, _, _ := fluxgen.GenerateEntryPackages(t, fluxgen.FailedChartOwner)
	fixture := OpenGenerated(t, plan, time.Now().Add(time.Minute))
	fixture.fixture.Restore(t)
	args := fixture.fixture.Plan.Steps[0].Invoke.Argv
	entry := fixture.fixture.Resolve(t, args[slices.Index(args, "--path")+1], "")
	objects := store.New()
	_, err := runDiscovery(t.Context(), discovery.Config{
		Path: entry, RepoRoot: fixture.fixture.Repo, Store: objects,
	})
	assert.NoError(t, err)
	if releases := objects.ListObjects(manifest.HelmReleaseDomain, manifest.KindHelmRelease); len(releases) != 0 {
		t.Fatalf("failed owner's raw releases entered discovery: %+v", releases)
	}
}
