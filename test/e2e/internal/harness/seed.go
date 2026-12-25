package harness

import (
	"fmt"
	"math/rand/v2"
	"os"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/testfixture"
)

const (
	fixtureSeedEnv = "FLATE_TEST_SEED"
	fullCatalogEnv = "FLATE_TEST_GENERATED_ALL"
	recipeVersion  = 3
)

// FreshFixtureSeed returns a fresh test seed or the explicit seed from a replay command.
func FreshFixtureSeed(t *testing.T) uint64 {
	t.Helper()
	seed, pinned := ReplayFixtureSeed(t)
	if !pinned {
		seed = rand.Uint64()
	}
	return seed
}

// ReplayFixtureSeed distinguishes an explicit replay from a fresh run.
func ReplayFixtureSeed(t *testing.T) (uint64, bool) {
	t.Helper()
	value, ok := os.LookupEnv(fixtureSeedEnv)
	if !ok {
		return 0, false
	}
	seed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		t.Fatalf("invalid %s %q: %v", fixtureSeedEnv, value, err)
	}
	return seed, true
}

//nolint:gochecknoglobals // All generated cases share the test process's shutdown reserve.
var packageStarted = time.Now()

// GeneratedCutoff reserves at most half a short replay for cancellation and cleanup.
func GeneratedCutoff(t *testing.T) time.Time {
	t.Helper()
	const (
		caseBudget  = 6 * time.Minute
		cleanupTime = 30 * time.Second
		half        = 2
	)
	deadline, bounded := t.Deadline()
	if !bounded {
		// A fuzz worker can outlive any single test case.
		return time.Now().Add(caseBudget)
	}
	reserve := min(cleanupTime, deadline.Sub(packageStarted)/half)
	return deadline.Add(-reserve)
}

// ExplorationCutoff also bounds each fuzz input when the worker has no test deadline.
func ExplorationCutoff(t *testing.T) time.Time {
	t.Helper()
	if _, bounded := t.Deadline(); !bounded {
		// A coordinator can stop workers at the fuzz budget before a stalled input is reported.
		const inputBudget = 10 * time.Second
		return time.Now().Add(inputBudget)
	}
	cutoff := GeneratedCutoff(t)
	if limit := time.Now().Add(time.Minute); limit.Before(cutoff) {
		return limit
	}
	return cutoff
}

// RunSeeds uses consecutive seeds to visit each decoder residue once. An explicit replay selects one repository.
func RunSeeds(t *testing.T, layouts uint64, check func(*testing.T, uint64)) {
	t.Helper()
	first, pinned := ReplayFixtureSeed(t)
	if pinned {
		layouts = 1
	} else {
		first = min(FreshFixtureSeed(t), ^uint64(0)-(layouts-1))
	}
	for offset := range layouts {
		seed := first + offset
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) { check(t, seed) })
	}
}

func logReplay(t *testing.T, plan *testfixture.Generated) {
	t.Helper()
	source := &plan.Schema.Source
	t.Logf("family=%s version=%d seed=%d choices=%s", t.Name(), recipeVersion, *source.Seed, source.Choices)
	for _, step := range plan.Schema.Case.Steps {
		if inv := step.Invoke; inv != nil {
			t.Logf("%s implicitBase=%q argv=%q", step.ID, inv.ImplicitBase, inv.Argv)
			for _, key := range []string{"FLATE_BASE", "FLATE_PATH_ORIG"} {
				if value, ok := inv.Env[key]; ok {
					t.Logf("%s %s=%q", step.ID, key, value)
				}
			}
		}
	}
	pkg := "./test/e2e/..."
	if info, ok := debug.ReadBuildInfo(); ok {
		if rel, ok := strings.CutPrefix(info.Path, info.Main.Path+"/"); ok {
			pkg = "./" + strings.TrimSuffix(rel, ".test")
		}
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" || setting.Key == "vcs.modified" {
				t.Logf("%s=%s", setting.Key, setting.Value)
			}
		}
	}
	t.Log(replayCommand(pkg, t.Name(), *source.Seed, os.Getenv(fullCatalogEnv) == "1"))
}

func replayCommand(pkg, name string, seed uint64, expanded bool) string {
	env := fmt.Sprintf("env %s=%d ", fixtureSeedEnv, seed)
	if strings.HasPrefix(name, "Fuzz") {
		// Membership runs each route beneath the corpus name. Workers have only
		// the route until Go saves the minimized input.
		_, path, named := strings.Cut(name, "/")
		if !named || path == "directory" || path == "dirty" {
			return "Use the Go fuzz coordinator's replay command for the saved input."
		}
		env = ""
	} else if expanded && strings.HasPrefix(name, "TestE2E_Generated/") {
		env += fullCatalogEnv + "=1 "
	}
	selector := strings.ReplaceAll(regexp.QuoteMeta(name), "/", "$/^")
	return fmt.Sprintf("%sgo test -race -count=1 %s -run '^%s$'", env, pkg, selector)
}
