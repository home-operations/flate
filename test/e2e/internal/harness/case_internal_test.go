package harness

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	git "github.com/go-git/go-git/v6"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	corev1 "k8s.io/api/core/v1"
	"oras.land/oras-go/v2/registry/remote/errcode"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/cli"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
)

func TestCase_IsolatesCLIEnvironment(t *testing.T) {
	const key = "FLATE_SKIP_KINDS"
	t.Setenv(key, "ConfigMap")
	t.Run("isolated", func(t *testing.T) {
		isolate(t, &testfixture.Fixture{Home: t.TempDir()})
		_, present := os.LookupEnv(key)
		assert.Equal(t, present, false)
	})
	assert.Equal(t, os.Getenv(key), "ConfigMap")
}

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
		fixture := open(t, "seed-50", prepared.Materialize(t))
		plan := &fixture.fixture.Plan
		plan.Steps = slices.DeleteFunc(slices.Clone(plan.Steps), func(step testfixture.Step) bool {
			return step.ID != "prepare-head" && step.ID != "diff"
		})
		assert.Equal(t, len(plan.Steps), 2)
		fixture.Check(t)
	})

	for _, test := range []struct {
		seed              uint64
		diagnostic, cause string
	}{
		{9, "--path-orig and --base", "conflicting baseline arguments"},
		{10, "admit directory", "no such file or directory"},
	} {
		t.Run(test.diagnostic, func(t *testing.T) {
			plan, want := fluxgen.GenerateCLI(t, test.seed)
			fixture := OpenGenerated(t, plan, GeneratedCutoff(t))
			index := slices.IndexFunc(
				want,
				func(p fluxgen.CLIProperty) bool { return strings.Contains(p.Stderr, test.diagnostic) },
			)
			assert.FatalIf(t, index < 0, "no rejection for %q", test.diagnostic)
			p := want[index]
			step := fixture.fixture.Plan.Steps[index]
			assert.Equal(t, step.ID, p.Step)
			prediction := Result{Code: p.Code, Stdout: *p.Stdout, Stderr: fixture.fixture.Resolve(t, p.Stderr, "")}
			fixture.rejections = map[string]Result{p.Step: prediction}
			inputs := fixture.invocationArgs(t, step.Invoke, nil)
			args, comparison := fixture.prepareInvocation(t, &step, inputs, true)
			expectComparison(t, comparison.inputErr, test.cause)
			result := guardedCLI(t, args, cli.RunConfig{GitTransports: fixture.transport.git}, fixture.cutoff)
			assert.Equal(t, result.Code, 1)
			comparison.rejection = Result{}
			const rejected = "diff input could not be prepared"
			expectComparison(t, comparison.compare(t, result), rejected)
			comparison.rejection = prediction
			expectComparison(t, comparison.compare(t, result), "")
			for _, tc := range []struct {
				name string
				edit func(*testfixture.Invocation, *Result)
			}{
				{name: "expected exit zero", edit: func(e *testfixture.Invocation, _ *Result) { e.Code = new(0) }},
				{name: "actual exit zero", edit: func(_ *testfixture.Invocation, r *Result) { r.Code = 0 }},
				{name: "stdout mismatch", edit: func(_ *testfixture.Invocation, r *Result) { r.Stdout += "unexpected output" }},
				{name: "stderr mismatch", edit: func(_ *testfixture.Invocation, r *Result) { r.Stderr += "unexpected output" }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					original, got := step.Invoke.Code, result
					t.Cleanup(func() { step.Invoke.Code = original })
					tc.edit(step.Invoke, &got)
					expectComparison(t, comparison.compare(t, got), rejected)
				})
			}
		})
	}
}

const literalEntrySeed = 20

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_PersistenceExpectations(t *testing.T) {
	t.Logf("render persistence: backing=disk disabled reason=%q", sourcecache.RenderPersistenceDisabledReason())
	t.Run("cached-entry-and-invalid-level", func(t *testing.T) {
		CheckAcquisition(t, literalEntrySeed, GeneratedCutoff(t), fluxgen.DeleteApplication.GenerateHistorySelection)
	})
	t.Run("suspended-target", func(t *testing.T) {
		const suspended = 8
		CheckAcquisition(t, suspended, GeneratedCutoff(t), fluxgen.GenerateDependencyInputs)
	})
	t.Run("required-values-file", func(t *testing.T) {
		const strictDelete = 6
		plan, want := fluxgen.GenerateChartInputs(t, strictDelete)
		prepared := testfixture.PrepareGenerated(t, plan)
		fixture := open(t, t.Name(), prepared.Materialize(t))
		CheckModelDocuments(t, fixture.Check(t), want)
	})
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
	plan, want, _ := fluxgen.DeleteApplication.GenerateHistorySelection(t, literalEntrySeed)
	prepared := testfixture.PrepareGenerated(t, plan)
	for _, mode := range []string{"generated", "prepared"} {
		t.Run(mode, func(t *testing.T) {
			var fixture *Case
			if mode == "generated" {
				fixture = OpenGenerated(t, plan, GeneratedCutoff(t))
			} else {
				fixture = open(t, t.Name(), prepared.Materialize(t))
			}
			assert.Equal(t, os.Getenv("FLATE_PATH"), "")
			assert.Equal(t, os.Getenv("AWS_ACCESS_KEY_ID"), "")
			assert.Equal(t, os.Getenv("SSH_AUTH_SOCK"), "")
			fixture.fixture.Plan.Directory = "@@repo@@"
			for range 2 {
				CheckModelDocuments(t, fixture.run(t, nil, firstReplay), want)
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
	plan, want, _ := fluxgen.DeleteApplication.GenerateHistorySelection(t, literalEntrySeed)
	fixture := OpenGenerated(t, plan, GeneratedCutoff(t))
	step := fixture.fixture.Plan.Steps[0]
	failed := *step.Invoke
	failed.Argv = []string{"unknown-fixture-command"}
	first := step
	first.ID, first.Invoke = "failed", &failed
	fixture.fixture.Plan.Steps = append([]testfixture.Step{first}, step)
	got := fixture.run(t, nil, firstReplay)
	if len(got) != 2 || got[0].Step != "failed" || got[0].Code != 1 {
		t.Fatalf("failed invocation suppressed or changed later results: %#v", got)
	}
	CheckModelDocuments(t, got[1:], want[:1])
}

const cachedReference = "cached reference"

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ReferenceReplay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		persistent bool
	}{
		{name: "disabled"},
		{name: "persistent", persistent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, _ := registryReplay(t, false)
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
						return r.Method == http.MethodGet &&
							r.Headers["Content-Type"] == ocispec.MediaTypeImageManifest &&
							path.Base(r.Path) == r.Headers["Docker-Content-Digest"]
					})
					assert.FatalIf(t, index < 0, "missing chart manifest response")
					responses[index].Status = http.StatusBadRequest
					responses[index].Headers = map[string]string{"Content-Type": "application/json"}
					responses[index].Body = string(
						manifesttest.JSON(
							map[string]errcode.Errors{
								"errors": {{Code: errcode.ErrorCodeManifestInvalid, Message: marker}},
							},
						).Raw,
					)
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
				marker := filepath.Join(f.Cache(t, step.Invoke), "received")
				assert.NoError(t, os.WriteFile(marker, []byte("different starting cache"), 0o600))
				changed := render(t, false)
				assert.Equal(t, changed.full[1].Step, "")
				assert.Equal(t, changed.full[1].Code, 0)
				assert.Equal(t, changed.full[1].Stdout, first.full[1].Stdout)
			}

			repo, err := git.PlainOpen(f.Repo)
			assert.NoError(t, err)
			tree, err := repo.Worktree()
			assert.NoError(t, err)
			status, err := tree.Status()
			assert.NoError(t, err)
			files := slices.Collect(maps.Keys(status))
			assert.Equal(t, len(files), 1)
			data, err := os.ReadFile(filepath.Join(f.Repo, files[0]))
			assert.NoError(t, err)
			var release helmv2.HelmRelease
			assert.NoError(t, yaml.Unmarshal(data, &release))
			release.Spec.Values = manifesttest.JSON(map[string]int{"replicas": 17})
			testutil.WriteManifests(t, f.Repo, files[0], &release)
			changed := render(t, false)
			assert.Equal(t, changed.full[1].Step, "")
			assert.Equal(t, changed.full[1].Code, 0)
			assert.ErrorIf(t, !strings.Contains(changed.full[1].Stdout, `"replicas": 17`), "%s", changed.full[1].Stdout)
		})
	}

	const seed = 174
	spec := fluxgen.Generate(seed, fluxgen.Pair)
	spec.Edit.MissingInput = true
	spec.Exits = fluxgen.Exits{ProbeExits: [2]int{0, 1}, Diff: 1}
	t.Run("generated-work", func(t *testing.T) {
		unrelated := spec
		testGeneratedWorkReplay(t, &unrelated)
	})
	t.Run("affected-owner", func(t *testing.T) {
		spec.Edit.Owner = spec.Placements[0].Subject
		prepared := testfixture.PrepareGenerated(t, spec.Write(t))
		f := prepared.Materialize(t)
		steps := f.Plan.Steps
		index := slices.IndexFunc(steps, func(step testfixture.Step) bool {
			return step.ID == "scoped"
		})
		assert.FatalIf(t, index < 0, "missing scoped diff")
		invoke := steps[index].Invoke
		assert.FatalIf(t, invoke == nil || invoke.Code == nil, "missing scoped diff exit")
		assert.Equal(t, *invoke.Code, 1)
		assert.Equal(t, invoke.ProbeExits, [2]int{0, 1})

		f.Plan.Steps = slices.DeleteFunc(slices.Clone(steps), func(step testfixture.Step) bool {
			return step.Invoke != nil && step.ID != "scoped"
		})
		results := open(t, "affected-owner", f).run(t, nil, firstReplay)
		assert.FatalIf(t, len(results) != 1, "expected scoped diff: %v", results)
		assert.Equal(t, results[0].Step, "scoped")
		assert.Equal(t, results[0].Code, 1)
	})
}

func testGeneratedWorkReplay(t *testing.T, spec *fluxgen.Spec) {
	t.Helper()
	placement := spec.Placements[0]
	for i := range spec.Owners {
		if i != placement.Subject && i != placement.Peer {
			spec.Edit.Owner = i
			break
		}
	}
	prepared := testfixture.PrepareGenerated(t, spec.Write(t))
	c := open(t, "generated-work", prepared.Materialize(t))
	normal := c.Check(t)
	want := slices.DeleteFunc(slices.Clone(normal), func(result Result) bool {
		return result.Step != "diff" && result.Step != "scoped" && result.Step != "noop"
	})
	assert.FatalIf(t, len(want) != 3, "expected diff, scoped, and noop: %v", want)
	assert.Equal(t, want[0].Code, 1)
	assert.Equal(t, want[1].Step, "scoped")
	assert.Equal(t, want[1].Code, 0)
	assert.Equal(t, want[2].Code, 0)

	debugFlags := []string{"--log-level", "debug"}
	references := len(c.references)
	debug := c.run(t, debugFlags, measuredReplay, "diff", "noop")
	assert.FatalIf(t, len(debug) != 2, "expected diff and noop: %v", debug)
	for i, index := range [...]int{0, 2} {
		assert.Equal(t, debug[i].Step, want[index].Step)
		assert.Equal(t, debug[i].Code, want[index].Code)
		assert.Equal(t, debug[i].Stdout, want[index].Stdout)

		// Keep the cache across replays so only the measured step can clear the marker.
		c.fixture.Plan.ReuseCache = true
		marker := filepath.Join(c.fixture.CachePath("default"), "before-"+debug[i].Step)
		testutil.WriteFileAt(t, marker, "must clear before invoking the CLI")
		c.run(t, debugFlags, measuredReplay, debug[i].Step)
		_, err := os.Stat(marker)
		assert.Equal(t, errors.Is(err, fs.ErrNotExist), true)
	}
	assert.Equal(t, len(c.references), references)
}

//nolint:paralleltest // CLI invocations change process logging and environment.
func TestCase_ReferenceReplayExclusions(t *testing.T) {
	external := t.TempDir()
	testutil.WriteFile(t, external, "auth.json", "{}")
	testutil.WriteFile(
		t,
		external,
		"supply.yaml",
		manifesttest.Manifests(&corev1.Secret{Name: "unused", Namespace: "default"}),
	)

	for _, tc := range []struct {
		name, flag, probeRoot string
		planEnv, stepEnv      map[string]string
	}{
		{name: "source-root", flag: "--source-root=%s=."},
		{name: "supply", flag: "--supply=" + filepath.Join(external, "supply.yaml")},
		{name: "registry-config", flag: "--registry-config=" + filepath.Join(external, "auth.json")},
		{name: "probe-source-root", probeRoot: "%s=.."},
		{name: "plan-env", planEnv: map[string]string{"FIXTURE_REFERENCE_TEST": "plan"}},
		{name: "step-env", stepEnv: map[string]string{"FIXTURE_REFERENCE_TEST": "step"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, source := registryReplay(t, false)
			assert.Equal(t, fixture.references != nil, true)
			step := fixture.fixture.Plan.Steps[2]
			invoke := *step.Invoke
			step.Invoke = &invoke
			if tc.planEnv != nil {
				fixture.fixture.Plan.Env = tc.planEnv
			}
			invoke.Env = tc.stepEnv
			if tc.probeRoot != "" {
				invoke.ProbeSourceRoot = fmt.Sprintf(tc.probeRoot, source.NamespacedName())
			}
			if tc.name == "source-root" {
				tc.flag = fmt.Sprintf(tc.flag, source.NamespacedName())
			}
			if tc.flag != "" {
				invoke.Argv = append(slices.Clone(invoke.Argv), tc.flag)
			}
			assertFreshReferences(t, fixture, &step)
		})
	}

	t.Run("warm-replay", func(t *testing.T) {
		fixture, _ := registryReplay(t, true)
		f := fixture.fixture
		step := &f.Plan.Steps[2]
		step.Invoke.Argv = append(slices.Clone(step.Invoke.Argv), "--cache-dir=@@cache@@")
		f.StartReplay(t)
		assertFreshReference(t, fixture, step)
		cache := f.Cache(t, step.Invoke)
		testutil.WriteFile(t, cache, "marker", "warm cache")
		f.StartReplay(t)
		assertFreshReference(t, fixture, step)
		data, err := os.ReadFile(filepath.Join(cache, "marker"))
		assert.NoError(t, err)
		assert.Equal(t, string(data), "warm cache")
	})

	t.Run("inline-registry", func(t *testing.T) {
		plan, _ := fluxgen.ReleaseInterval.GenerateRegistryRelease(t, 0)
		prepared := testfixture.PrepareGenerated(t, plan)
		fixture := open(t, t.Name(), prepared.Materialize(t))
		assertFreshReferences(t, fixture, &fixture.fixture.Plan.Steps[2])
	})

	t.Run("cache-failure", func(t *testing.T) {
		plan, _, _ := fluxgen.GenerateEntryPackages(t, fluxgen.TerminalChart)
		fixture := OpenGenerated(t, plan, time.Now().Add(time.Minute))
		f := fixture.fixture
		step := f.Plan.Steps[0]
		inv := *step.Invoke
		inv.Argv = append([]string{"diff"}, inv.Argv[1:]...)
		entry := inv.Argv[slices.Index(inv.Argv, "--path")+1]
		inv.Argv = append(inv.Argv, "--path-orig="+entry, "--cache-dir=")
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
	plan, want, endpoint := fluxgen.GenerateSparseEntry(t, 0)
	prepared := testfixture.PrepareGenerated(t, plan)
	fixture := open(t, t.Name(), prepared.Materialize(t))
	step := &fixture.fixture.Plan.Steps[0]
	fixture.fixture.StartReplay(t)
	inputs := fixture.invocationArgs(t, step.Invoke, nil)
	_, invocation := fixture.prepareInvocation(t, step, inputs, false)
	first := invocation.renderSnapshots(t)
	assert.Equal(t, len(fixture.references), 2)
	markSavedReferences(fixture)
	fixture.UseSparseGit(t, endpoint, nil)
	_, invocation = fixture.prepareInvocation(t, step, inputs, true)
	replayed := invocation.renderSnapshots(t)
	assert.Equal(t, replayed, first)
	assert.Equal(t, len(fixture.references), 0)
	CheckModelDocuments(t, fixture.run(t, nil, firstReplay), want)
}

func markSavedReferences(fixture *Case) {
	for key, result := range fixture.references {
		result.Step = cachedReference
		fixture.references[key] = result
	}
}

func registryReplay(t *testing.T, reuse bool) (*Case, manifest.NamedResource) {
	t.Helper()
	const publication = 4
	plan, _ := fluxgen.ReleaseInterval.GenerateRegistryRelease(t, publication)
	c := &plan.Schema.Case
	if reuse {
		c.ReuseCache = true
	}
	// An explicit registry path excludes the external file from the reference cache.
	diff := c.Steps[2].Invoke
	index := slices.Index(diff.Argv, "--registry-config")
	assert.FatalIf(t, index < 0, "registry config flag missing")
	diff.Argv = slices.Delete(diff.Argv, index, index+2)
	fixture := OpenGenerated(t, plan, GeneratedCutoff(t))
	t.Setenv("DOCKER_CONFIG", fixture.fixture.Inputs)
	for name, body := range plan.Files {
		if !strings.HasPrefix(name, plan.Schema.Repositories[0].Directory+"/") || path.Ext(name) != ".yaml" {
			continue
		}
		docs, err := testutil.SplitDocs([]byte(body))
		assert.NoError(t, err)
		for _, doc := range docs {
			if id := manifest.DocIdentity(doc); id.Kind == manifest.KindGitRepository {
				return fixture, id
			}
		}
	}
	t.Fatal("publication has no GitRepository")
	return nil, manifest.NamedResource{}
}
