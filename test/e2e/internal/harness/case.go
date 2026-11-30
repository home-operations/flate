// Package harness provides shared in-process CLI and fixture support for e2e scenarios.
package harness

import (
	"log"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/cli"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

// Result retains output and exit status for each invocation independently.
type Result struct {
	Step   string
	Stdout string
	Stderr string
	Code   int
}

// Case shares one materialization across its ordered invocation steps.
type Case struct {
	fixture    *testfixture.Fixture
	transport  *fixtureTransport
	probeRoot  string
	references map[referenceKey]Result
}

// Open isolates process state before any fixture invokes the CLI.
func Open(t *testing.T, scenario, caseName string) *Case {
	t.Helper()
	return open(t, testfixture.Prepare(t, scenario).Materialize(t, caseName))
}

// Prepare shares immutable scenario input among cases in the enclosing test.
func Prepare(t *testing.T, scenario string) func(*testing.T, string) *Case {
	t.Helper()
	prepared := testfixture.Prepare(t, scenario)
	return func(t *testing.T, name string) *Case {
		t.Helper()
		return open(t, prepared.Materialize(t, name))
	}
}

func open(t *testing.T, f *testfixture.Fixture) *Case {
	t.Helper()
	isolate(t, f)
	transport := serve(t, f)
	c := &Case{fixture: f, transport: transport}
	if f.RepeatableReferences() {
		c.probeRoot = t.TempDir()
		c.references = make(map[referenceKey]Result)
	}
	return c
}

// Run starts each replay with the declared fixture and cache state.
func (c *Case) Run(t *testing.T, flags ...string) []Result {
	t.Helper()
	f := c.fixture
	f.StartReplay(t)
	c.transport.update(t, nil)
	results := make([]Result, 0, len(f.Plan.Steps))
	for _, step := range f.Plan.Steps {
		if step.Edit != nil {
			f.Edit(t, step)
			continue
		}
		t.Run(step.ID, func(t *testing.T) {
			inv := step.Invoke
			inputs := c.invocationArgs(t, inv, flags)
			args := inputs.args
			var comparison *diffInvocation
			if args[0] == diffVerb {
				comparison = c.prepareDiff(t, args, &step, inputs.cache)
			}
			result := guardedCLI(t, args, cli.RunConfig{GitTransports: c.transport.git})
			results = append(
				results,
				Result{
					Step:   step.ID,
					Stdout: testDuration(args, result.Stdout),
					Stderr: testDuration(args, result.Stderr),
					Code:   result.Code,
				},
			)
			if comparison != nil {
				comparison.compare(t, result)
			}
		})
	}
	return results
}

type invocationInputs struct {
	args  []string
	cache string
}

func (c *Case) invocationArgs(t *testing.T, inv *testfixture.Invocation, flags []string) invocationInputs {
	t.Helper()
	if len(inv.Transport) > 0 {
		c.transport.update(t, inv.Transport)
	}
	cache := c.fixture.Cache(t, inv)
	if c.fixture.Plan.Directory != "" {
		t.Chdir(c.fixture.Resolve(t, c.fixture.Plan.Directory, cache))
	}
	for _, env := range []map[string]string{c.fixture.Plan.Env, inv.Env} {
		for key, value := range env {
			t.Setenv(key, c.fixture.Resolve(t, value, cache))
		}
	}
	args := make([]string, len(inv.Argv), len(inv.Argv)+len(flags))
	for i, arg := range inv.Argv {
		args[i] = c.fixture.Resolve(t, arg, cache)
	}
	args = append(args, flags...)
	return invocationInputs{args: args, cache: cache}
}

func guardedCLI(t *testing.T, args []string, config cli.RunConfig) Result {
	t.Helper()
	restore := restoreLogging()
	defer restore()
	result, canceled := runCLI(t.Context(), t, args, config)
	assert.FatalIf(
		t,
		canceled,
		"CLI did not finish before the test guard: code=%d stderr=%s",
		result.Code,
		result.Stderr,
	)
	return result
}

func restoreLogging() func() {
	previous, writer := slog.Default(), log.Writer()
	return func() { slog.SetDefault(previous); log.SetOutput(writer) }
}

// Want must not reset caches or change the materialized case.
func (c *Case) Want(t *testing.T) []Result {
	t.Helper()
	f := c.fixture
	want := make([]Result, 0, len(f.Plan.Steps))
	for _, step := range f.Plan.Steps {
		if step.Invoke == nil {
			continue
		}
		inv := step.Invoke
		name := inv.Cache.Name
		if name == "" {
			name = "default"
		}
		cachePath := f.CachePath(name)
		want = append(
			want,
			Result{
				Step:   step.ID,
				Stdout: readExpectation(t, f, inv.Expect.Stdout, cachePath),
				Stderr: readExpectation(t, f, inv.Expect.Stderr, cachePath),
				Code:   *inv.Expect.Code,
			},
		)
	}
	return want
}

func testDuration(args []string, stream string) string {
	if len(args) == 0 || args[0] != "test" {
		return stream
	}
	// Keep this grammar identical to corpus-parity.sh:normalize's durations expression.
	pattern := regexp.MustCompile(
		`^([[:space:]]*(✓|✗) [0-9]+ passed( · [0-9]+ (skipped|failed|blocked))*[[:space:]]+)([0-9]+h)?([0-9]+m)?[0-9]+(\.[0-9]+)?(ns|µs|us|ms|s|m|h)$`,
	)
	lines := strings.Split(stream, "\n")
	for i, line := range lines {
		lines[i] = pattern.ReplaceAllString(line, `${1}<DUR>`)
	}
	return strings.Join(lines, "\n")
}

func isolate(t *testing.T, f *testfixture.Fixture) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if isolatedKey(key) {
			t.Setenv(key, "")
		}
	}
	for _, key := range []string{"HOME", "USERPROFILE", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE", "DOCKER_CONFIG", "HELM_CONFIG_HOME", "HELM_CACHE_HOME", "HELM_DATA_HOME"} {
		t.Setenv(key, f.Home)
	}
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
}

func isolatedKey(key string) bool {
	for _, prefix := range []string{"FLATE_", "AWS_", "AZURE_", "GOOGLE_", "GITHUB_", "GH_", "HELM_", "DOCKER_", "GIT_"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	switch strings.ToUpper(key) {
	case "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "KUBECONFIG", "SSL_CERT_FILE", "SSL_CERT_DIR":
		return true
	default:
		return false
	}
}
