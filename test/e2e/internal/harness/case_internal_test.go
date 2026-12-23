package harness

import (
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/cli"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/fluxgen"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

//nolint:paralleltest // Cobra command preparation changes process logging.
func TestCase_ReplayArguments(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "separator after flag value",
			args: []string{"build", "ks", "--namespace", "--", "--concurrency", "-1", "--", "app"},
			want: []string{"build", "ks", "--namespace", "--", "--concurrency", "-1", "--concurrency=8", "--", "app"},
		},
		{
			name: "missing trailing value",
			args: []string{"build", "ks", "app", "--concurrency"},
			want: []string{"build", "ks", "app", "--concurrency"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := &Case{transport: &fixtureTransport{}}
			args, _ := fixture.prepareInvocation(t, nil, invocationInputs{args: tc.args}, true)
			assert.Diff(t, args, tc.want)
		})
	}
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_GeneratedDiffEvidence(t *testing.T) {
	spec := fluxgen.Generate(50, fluxgen.Single)
	prepared := testfixture.PrepareGenerated(t, spec.Write(t))

	t.Run("missing streams", func(t *testing.T) {
		fixture := open(t, "seed-50", prepared.Materialize(t, fluxgen.CaseName))
		plan := &fixture.fixture.Plan
		plan.Steps = slices.DeleteFunc(slices.Clone(plan.Steps), func(step testfixture.Step) bool {
			return step.ID != "prepare-head" && step.ID != "diff"
		})
		assert.Equal(t, len(plan.Steps), 2)
		fixture.Check(t)
	})

	for _, mode := range []string{"authored", "generated"} {
		t.Run(mode+" unresolved snapshots", func(t *testing.T) {
			var fixture *Case
			if mode == "authored" {
				fixture = Open(t, "cli-flags", "parser-errors-4")
			} else {
				fixture = open(t, "seed-50", prepared.Materialize(t, fluxgen.CaseName))
			}
			stepID := "exclusive-baselines"
			if fixture.fixture.Generated() {
				stepID = "diff"
			}
			at := slices.IndexFunc(fixture.fixture.Plan.Steps, func(step testfixture.Step) bool {
				return step.ID == stepID
			})
			assert.FatalIf(t, at < 0, "missing step %q", stepID)
			step := fixture.fixture.Plan.Steps[at]
			invoke := *step.Invoke
			step.Invoke = &invoke
			if fixture.fixture.Generated() {
				failure := 1
				step.Invoke.Expect.Code = &failure
				step.Invoke.Argv = append(slices.Clone(step.Invoke.Argv), "--base=base", "--path-orig=.")
			}
			inputs := fixture.invocationArgs(t, step.Invoke, nil)
			args, comparison := fixture.prepareInvocation(t, &step, inputs, true)
			expectComparison(t, comparison.inputErr, "conflicting baseline arguments")
			result := guardedCLI(t, args, cli.RunConfig{GitTransports: fixture.transport.git}, fixture.cutoff)
			assert.Equal(t, result.Code, 1)
			if fixture.fixture.Generated() {
				expectComparison(t, comparison.compare(t, result), "diff input could not be prepared")
				return
			}
			expectComparison(t, comparison.compare(t, result), "")
			for _, tc := range []struct {
				name string
				edit func(*testfixture.Expectation, *Result)
			}{
				{name: "missing stdout path", edit: func(e *testfixture.Expectation, _ *Result) { e.Stdout = "" }},
				{name: "expected exit zero", edit: func(e *testfixture.Expectation, _ *Result) { code := 0; e.Code = &code }},
				{name: "actual exit zero", edit: func(_ *testfixture.Expectation, r *Result) { r.Code = 0 }},
				{name: "stdout mismatch", edit: func(_ *testfixture.Expectation, r *Result) { r.Stdout += "unexpected output" }},
				{name: "stderr mismatch", edit: func(_ *testfixture.Expectation, r *Result) { r.Stderr += "unexpected output" }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					original := invoke.Expect
					expect, got := original, result
					tc.edit(&expect, &got)
					step.Invoke.Expect = expect
					t.Cleanup(func() { step.Invoke.Expect = original })
					expectComparison(t, comparison.compare(t, got), "diff input could not be prepared")
				})
			}
		})
	}
}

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
			Open(t, tc.scenario, tc.name).Check(t)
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
		{"trailing warning", "test", "✓ 1 passed 1s\nwarning 3s", "✓ 1 passed <DUR>\nwarning 3s"},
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
	t.Setenv("SSH_AUTH_SOCK", "/inherited/agent")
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
			assert.Equal(t, os.Getenv("SSH_AUTH_SOCK"), "")
			fixture.fixture.Plan.Directory = "@@repo@@"
			want := fixture.expectations(t)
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
		assert.Equal(t, os.Getenv("SSH_AUTH_SOCK"), "/inherited/agent")
		assert.Equal(t, http.DefaultTransport, transport)
	}
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ContinuesAfterFailure(t *testing.T) {
	fixture := Open(t, "entry-root", "literal-app")
	want := fixture.expectations(t)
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

const cachedReference = "cached reference"

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ReferenceReplay(t *testing.T) {
	open := Prepare(t, "readiness-parity")
	for _, tc := range []struct {
		name       string
		persistent bool
	}{
		{name: "disabled"},
		{name: "persistent", persistent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := open(t, "source-republication")
			f := fixture.fixture
			step := f.Plan.Steps[2]
			invoke := *step.Invoke
			step.Invoke = &invoke
			render := func(t *testing.T, replay bool, flags ...string) renderedSnapshots {
				t.Helper()
				inputs := fixture.invocationArgs(t, step.Invoke, flags)
				if tc.persistent {
					inputs.args = append(inputs.args, "--cache-dir="+inputs.cache)
				}
				_, invocation := fixture.prepareInvocation(t, &step, inputs, replay)
				return invocation.renderSnapshots(t)
			}
			f.StartReplay(t)
			first := render(t, false)
			for side, result := range first.full {
				assert.Equal(t, result.Code, 0)
				assert.Equal(t, first.absent[side], false)
			}
			assert.Equal(t, len(fixture.references), 2)
			markSavedReferences(fixture)
			basePath := filepath.Join(fixture.probeRoot, "base")
			before, err := os.Stat(basePath)
			assert.NoError(t, err)
			f.StartReplay(t)
			replayed := render(t, true)
			after, err := os.Stat(basePath)
			assert.NoError(t, err)
			assert.Equal(t, os.SameFile(before, after), true)
			for side, result := range replayed.full {
				assert.Equal(t, result.Step, cachedReference)
				assert.Equal(t, result.Stdout, first.full[side].Stdout)
				assert.Equal(t, result.Stderr, first.full[side].Stderr)
			}

			if !tc.persistent {
				t.Run("effective-environment", func(t *testing.T) {
					step.Invoke.Env = map[string]string{"NO_COLOR": "2"}
					t.Cleanup(func() { step.Invoke.Env = nil })
					changed := render(t, false).full[1]
					assert.Equal(t, changed.Step, "")
					assert.Equal(t, changed.Code, 0)
					assert.Equal(t, changed.Stdout, first.full[1].Stdout)
					assert.Equal(t, len(fixture.references), 4)
				})
				t.Run("effective-args", func(t *testing.T) {
					changed := render(t, true, "--concurrency=3").full[1]
					assert.Equal(t, changed.Step, "")
					assert.Equal(t, changed.Code, 0)
					assert.Equal(t, changed.Stdout, first.full[1].Stdout)
					assert.Equal(t, len(fixture.references), 6)
				})
				t.Run("response-body", func(t *testing.T) {
					original := fixture.transport.responses.Load()
					responses := slices.Clone(*original)
					const marker = "fixture reference response changed"
					index := slices.IndexFunc(responses, func(r testfixture.Response) bool {
						return r.Method == http.MethodGet && strings.HasPrefix(r.Path, "/v2/demo/manifests/sha256:")
					})
					assert.FatalIf(t, index < 0, "missing chart manifest response")
					responses[index].Status = http.StatusBadRequest
					responses[index].Headers = map[string]string{"Content-Type": "application/json"}
					responses[index].Body = `{"errors":[{"code":"UNKNOWN","message":"` + marker + `"}]}`
					fixture.transport.responses.Store(&responses)
					t.Cleanup(func() { fixture.transport.responses.Store(original) })
					changed := render(t, false).full[1]
					assert.Equal(t, changed.Step, "")
					assert.Equal(t, changed.Code, 1)
					assert.ErrorIf(t, !strings.Contains(changed.Stderr, marker), "%s", changed.Stderr)
					markSavedReferences(fixture)
					retried := render(t, false).full[1]
					assert.Equal(t, retried.Step, "")
					assert.Equal(t, retried.Code, 1)
					assert.ErrorIf(t, !strings.Contains(retried.Stderr, marker), "%s", retried.Stderr)
				})
			}

			if tc.persistent {
				marker := filepath.Join(f.CachePath("disabled"), "received")
				assert.NoError(t, os.WriteFile(marker, []byte("different starting cache"), 0o600))
				changed := render(t, false)
				assert.Equal(t, changed.full[1].Step, "")
				assert.Equal(t, changed.full[1].Code, 0)
				assert.Equal(t, changed.full[1].Stdout, first.full[1].Stdout)
			}

			path := filepath.Join(filepath.Dir(f.Repo), "source-republication", "release", "release.yaml")
			data, err := os.ReadFile(path)
			assert.NoError(t, err)
			updated := strings.ReplaceAll(string(data), "replicas: 2", "replicas: 17")
			assert.NoError(t, os.WriteFile(path, []byte(updated), 0o600))
			changed := render(t, false)
			assert.Equal(t, changed.full[1].Step, "")
			assert.Equal(t, changed.full[1].Code, 0)
			assert.ErrorIf(t, !strings.Contains(changed.full[1].Stdout, `"replicas": 17`), "%s", changed.full[1].Stdout)
		})
	}
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ReferenceReplayExclusions(t *testing.T) {
	prepareCase := Prepare(t, "readiness-parity")
	external := t.TempDir()
	testutil.WriteFile(t, external, "auth.json", "{}")
	testutil.WriteFile(t, external, "supply.yaml", `apiVersion: v1
kind: Secret
metadata:
  name: unused
  namespace: default
`)

	for _, tc := range []struct {
		name, flag, probeRoot string
		planEnv, stepEnv      map[string]string
	}{
		{name: "source-root", flag: "--source-root=flux-system/cluster=."},
		{name: "supply", flag: "--supply=" + filepath.Join(external, "supply.yaml")},
		{name: "registry-config", flag: "--registry-config=" + filepath.Join(external, "auth.json")},
		{name: "probe-source-root", probeRoot: "flux-system/cluster=.."},
		{name: "plan-env", planEnv: map[string]string{"FIXTURE_REFERENCE_TEST": "plan"}},
		{name: "step-env", stepEnv: map[string]string{"FIXTURE_REFERENCE_TEST": "step"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := prepareCase(t, "source-republication")
			assert.Equal(t, fixture.references != nil, true)
			step := fixture.fixture.Plan.Steps[2]
			invoke := *step.Invoke
			step.Invoke = &invoke
			if tc.planEnv != nil {
				fixture.fixture.Plan.Env = tc.planEnv
			}
			invoke.Env = tc.stepEnv
			invoke.ProbeSourceRoot = tc.probeRoot
			if tc.flag != "" {
				invoke.Argv = append(slices.Clone(invoke.Argv), tc.flag)
			}
			assertFreshReferences(t, fixture, &step)
		})
	}

	t.Run("warm-replay", func(t *testing.T) {
		f := testfixture.Materialize(t, "readiness-parity", "source-republication")
		f.Plan.Cache.Repeat = "reuse"
		fixture := open(t, "readiness-parity", f)
		step := &f.Plan.Steps[2]
		step.Invoke.Argv = append(slices.Clone(step.Invoke.Argv), "--cache-dir=@@cache@@")
		f.StartReplay(t)
		assertFreshReference(t, fixture, step)
		cache := f.CachePath("disabled")
		testutil.WriteFile(t, cache, "marker", "warm cache")
		f.StartReplay(t)
		assertFreshReference(t, fixture, step)
		data, err := os.ReadFile(filepath.Join(cache, "marker"))
		assert.NoError(t, err)
		assert.Equal(t, string(data), "warm cache")
	})

	t.Run("live-registry", func(t *testing.T) {
		fixture := Open(t, "helm-oci", "inline-oci-chart")
		assertFreshReferences(t, fixture, &fixture.fixture.Plan.Steps[2])
	})

	t.Run("cache-failure", func(t *testing.T) {
		fixture := Open(t, "scope-orphans", "namespace-terminal-replay")
		f := fixture.fixture
		step := f.Plan.Steps[0]
		inv := *step.Invoke
		inv.Argv = append([]string{"diff"}, inv.Argv[1:]...)
		inv.Argv = append(inv.Argv, "--path-orig=@@repo@@/flux", "--cache-dir=")
		step.Invoke = &inv
		reference := func(t *testing.T) {
			t.Helper()
			f.StartReplay(t)
			f.Edit(t, f.Plan.Steps[1])
			assertFreshReference(t, fixture, &step)
		}
		reference(t)
		reference(t)
	})
}

func assertFreshReferences(t *testing.T, fixture *Case, step *testfixture.Step) {
	t.Helper()
	for range 2 {
		fixture.fixture.StartReplay(t)
		assertFreshReference(t, fixture, step)
	}
}

func assertFreshReference(t *testing.T, fixture *Case, step *testfixture.Step) {
	t.Helper()
	inputs := fixture.invocationArgs(t, step.Invoke, nil)
	_, invocation := fixture.prepareInvocation(t, step, inputs, false)
	assert.NoError(t, invocation.inputErr)
	snapshots := invocation.renderSnapshots(t)
	for side, result := range snapshots.full {
		assert.Equal(t, snapshots.absent[side], false)
		assert.FatalIf(t, result.Code != 0, "reference exited %d: %s", result.Code, result.Stderr)
		assert.Equal(t, result.Step, "")
	}
	assert.Equal(t, len(fixture.references), 0)
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ReferenceReplaySparseGit(t *testing.T) {
	fixture := Open(t, "discovery-sparse-git", "added")
	step := &fixture.fixture.Plan.Steps[0]
	fixture.fixture.StartReplay(t)
	inputs := fixture.invocationArgs(t, step.Invoke, nil)
	_, invocation := fixture.prepareInvocation(t, step, inputs, false)
	first := invocation.renderSnapshots(t)
	assert.Equal(t, len(fixture.references), 2)
	markSavedReferences(fixture)
	fixture.UseSparseGit(t, "git://sparse.fixture.invalid/remote", nil)
	_, invocation = fixture.prepareInvocation(t, step, inputs, true)
	replayed := invocation.renderSnapshots(t)
	assert.Equal(t, replayed, first)
	assert.Equal(t, len(fixture.references), 0)
	CheckResults(t, fixture.expectations(t), fixture.Run(t))
}

func markSavedReferences(fixture *Case) {
	for key, result := range fixture.references {
		result.Step = cachedReference
		fixture.references[key] = result
	}
}
