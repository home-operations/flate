package generated_test

import (
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

const (
	packageTimeout = 10 * time.Minute
	cleanupTime    = 4 * time.Minute
)

//nolint:gochecknoglobals // Both generated test groups share the package's start time.
var packageDeadline = time.Now().Add(packageTimeout)

func generatedCutoff(t *testing.T) time.Time {
	t.Helper()
	deadline := packageDeadline
	if testDeadline, ok := t.Deadline(); ok && testDeadline.Before(deadline) {
		deadline = testDeadline
	}
	return deadline.Add(-cleanupTime)
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_Generated(t *testing.T) {
	cutoff := generatedCutoff(t)
	single, pair := fluxgen.PerPRSingleSeeds(), fluxgen.PerPRPairSeeds()
	for _, catalog := range []struct {
		name  string
		tier  fluxgen.Tier
		seeds []uint64
	}{
		{name: "Single", tier: fluxgen.Single, seeds: single[:]},
		{name: "Pair", tier: fluxgen.Pair, seeds: pair[:]},
	} {
		t.Run(catalog.name, func(t *testing.T) {
			for _, seed := range catalog.seeds {
				//nolint:thelper // runGeneratedCase passes the callback to t.Run.
				runGeneratedCase(t, cutoff, strconv.FormatUint(seed, 10), func(t *testing.T) {
					spec := fluxgen.Generate(seed, catalog.tier)
					harness.CheckGenerated(t, &spec, cutoff)
				})
			}
		})
	}
}

type generatedCaseParent interface {
	Run(string, func(*testing.T)) bool
	FailNow()
}

func runGeneratedCase(parent generatedCaseParent, cutoff time.Time, name string, body func(*testing.T)) {
	if !parent.Run(name, body) && !time.Now().Before(cutoff) {
		parent.FailNow()
	}
}

type generatedCaseProbe struct {
	duration time.Duration
	passed   bool
	started  int
}

func (p *generatedCaseProbe) Run(_ string, _ func(*testing.T)) bool {
	p.started++
	if p.started == 1 {
		synctest.Sleep(p.duration)
		return p.passed
	}
	return true
}

func (p *generatedCaseProbe) FailNow() {
	runtime.Goexit()
}

func TestGeneratedCase_StopAtCutoff(t *testing.T) {
	t.Parallel()
	const reserve = 2 * time.Nanosecond
	for _, tc := range []struct {
		name        string
		passed      bool
		offset      time.Duration
		wantStarted int
	}{
		{name: "failed before", offset: -time.Nanosecond, wantStarted: 2},
		{name: "failed at", wantStarted: 1},
		{name: "failed after", offset: time.Nanosecond, wantStarted: 1},
		{name: "passed after", passed: true, offset: time.Nanosecond, wantStarted: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				cutoff := time.Now().Add(reserve)
				parent := &generatedCaseProbe{duration: reserve + tc.offset, passed: tc.passed}
				var cases sync.WaitGroup
				cases.Go(func() {
					runGeneratedCase(parent, cutoff, "first", nil)
					runGeneratedCase(parent, cutoff, "next", nil)
				})
				cases.Wait()
				if parent.started != tc.wantStarted {
					t.Errorf("started %d cases, want %d", parent.started, tc.wantStarted)
				}
			})
		})
	}
}
