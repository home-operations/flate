package generated_test

import (
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_Generated(t *testing.T) {
	cutoff := harness.GeneratedCutoff(t)
	for _, catalog := range harness.GeneratedCatalog(t) {
		t.Run(catalog.Name, func(t *testing.T) {
			for index, choice := range catalog.Cases {
				//nolint:thelper // runGeneratedCase passes the callback to t.Run.
				runGeneratedCase(t, cutoff, strconv.Itoa(index), func(t *testing.T) {
					spec := fluxgen.GenerateConstrained(catalog.Seed, catalog.Tier, choice)
					harness.CheckGenerated(t, &spec, cutoff)
				})
			}
		})
	}
}

//nolint:paralleltest // CLI fixtures change process-wide state.
func TestE2E_UnchangedNamedChild(t *testing.T) {
	const seed = 16109348839140446731
	spec := fluxgen.GenerateConstrained(seed, fluxgen.Pair, fluxgen.Choice{
		Feature: fluxgen.Substitute, Edit: fluxgen.NoOp, Mode: fluxgen.Dirty,
	})
	harness.CheckGenerated(t, &spec, harness.GeneratedCutoff(t))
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
