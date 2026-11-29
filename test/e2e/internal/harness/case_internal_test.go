package harness

import (
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/cli"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_PersistenceExpectations(t *testing.T) {
	t.Logf("render persistence: backing=disk disabled reason=%q", sourcecache.RenderPersistenceDisabledReason())
	for _, tc := range []struct{ scenario, name string }{
		{"entry-root", "invalid-log-level"},
		{"entry-root", "literal-app-cached"},
		{"dependency-readiness", "ready-expr--emitted-indexed-false"},
		{"chart-inputs", "helm-source-root-values-files-changed-only-template-strict-delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := Open(t, tc.scenario, tc.name)
			want := fixture.Want(t)
			for range 2 {
				assert.Diff(t, fixture.Run(t), want)
			}
		})
	}
}

func TestResult_RenderPersistenceDisabled(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, stderr string
		disabled     bool
	}{
		{name: "empty"},
		{name: "unrelated warning", stderr: "    [PathConfig] input path changed\n"},
		{
			name:     "persistence warning",
			stderr:   "    [PathConfig] input path changed\n    [RenderPersistenceDisabled] render persistence is disabled\n",
			disabled: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			result := Result{Stderr: test.stderr}
			assert.Equal(t, result.RenderPersistenceDisabled(), test.disabled)
		})
	}
}

func TestConcurrencyDefault_ExpectationToken(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"<CONCURRENCY_DEFAULT>", "default <CONCURRENCY_DEFAULT>\n", "<CONCURRENCY_DEFAULT> <CONCURRENCY_DEFAULT>"} {
		t.Run(input, func(t *testing.T) {
			t.Parallel()
			want := strings.ReplaceAll(input, "<CONCURRENCY_DEFAULT>", strconv.Itoa(cli.DefaultConcurrency()))
			got, err := resolveDependencyTokens("help.stdout", input)
			assert.NoError(t, err)
			assert.Equal(t, got, want)
			if got := testDuration([]string{"build", "--help"}, input); got != input {
				t.Fatalf("actual help changed: %q", got)
			}
		})
	}
}

func TestTestDuration_Grammar(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, args, input, want string }{
		{"passed", "test", "  ✓ 2 passed  1.2ms\n", "  ✓ 2 passed  <DUR>\n"},
		{"failed", "test", "✗ 1 passed · 2 failed 1h2m3.4s", "✗ 1 passed · 2 failed <DUR>"},
		{"skipped blocked", "test", "✓ 0 passed · 3 skipped · 4 blocked  15µs\n", "✓ 0 passed · 3 skipped · 4 blocked  <DUR>\n"},
		{"units", "test", "✓ 3 passed  2h\n✓ 4 passed  3m\n✓ 5 passed  4ns\n✓ 6 passed  5us\n", "✓ 3 passed  <DUR>\n✓ 4 passed  <DUR>\n✓ 5 passed  <DUR>\n✓ 6 passed  <DUR>\n"},
		{"build", "build", "✓ 1 passed 1s\n", "✓ 1 passed 1s\n"},
		{"diff", "diff", "✓ 1 passed 1s\n", "✓ 1 passed 1s\n"},
		{"near matches", "test", "prefix ✓ 1 passed 1s\n✓ 1 passed 1s trailing\n✓ 1 passed\n✓ 1 passed .2s\nvalue: 1s\nretry-after: 2s\n\x1b[31m✓ 1 passed 1s\x1b[0m\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := tc.want
			if tc.name == "near matches" {
				want = tc.input
			}
			if got := testDuration(strings.Fields(tc.args), tc.input); got != want {
				t.Fatalf("want %q, got %q", want, got)
			}
		})
	}
}

//nolint:paralleltest // The case changes the process environment, directory, logging and transports.
func TestCase_RestoresProcessState(t *testing.T) {
	t.Setenv("FLATE_PATH", "/inherited")
	t.Setenv("AWS_ACCESS_KEY_ID", "credential-canary")
	directory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	logger, transport := slog.Default(), http.DefaultTransport
	for _, tc := range []struct {
		name string
		open func(*testing.T, string) *Case
	}{
		{"open", func(t *testing.T, name string) *Case {
			t.Helper()
			return Open(t, "entry-root", name)
		}},
		{"prepare", Prepare(t, "entry-root")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc.open(t, "literal-app")
			assert.Equal(t, os.Getenv("FLATE_PATH"), "")
			assert.Equal(t, os.Getenv("AWS_ACCESS_KEY_ID"), "")
			fixture.fixture.Plan.Directory = "@@repo@@"
			want := fixture.Want(t)
			for range 2 {
				assert.Diff(t, fixture.Run(t), want)
				current, err := os.Getwd()
				assert.NoError(t, err)
				assert.Equal(t, current, directory)
				assert.Equal(t, slog.Default(), logger)
			}
		})
		assert.Equal(t, os.Getenv("FLATE_PATH"), "/inherited")
		assert.Equal(t, os.Getenv("AWS_ACCESS_KEY_ID"), "credential-canary")
		assert.Equal(t, http.DefaultTransport, transport)
	}
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ContinuesAfterFailure(t *testing.T) {
	fixture := Open(t, "entry-root", "literal-app")
	want := fixture.Want(t)
	step := fixture.fixture.Plan.Steps[0]
	failed := *step.Invoke
	failed.Argv = []string{"unknown-fixture-command"}
	first := step
	first.ID, first.Invoke = "failed", &failed
	fixture.fixture.Plan.Steps = append([]testfixture.Step{first}, step)
	got := fixture.Run(t)
	if len(got) != 2 || got[0].Step != "failed" || got[0].Code != 1 || got[1] != want[0] {
		t.Fatalf("failed invocation suppressed or changed later results: %#v", got)
	}
}
