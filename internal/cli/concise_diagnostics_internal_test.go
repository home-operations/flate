package cli

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_ConciseFailureDiagnostics(t *testing.T) {
	current, orig := writeFixture(t), writeFixture(t)
	testutil.WriteFile(
		t,
		current,
		"flux/cluster.yaml",
		testutil.KustomizationYAML(
			"apps",
			"flux-system",
			"  path: ./apps\n  sourceRef: {kind: GitRepository, name: flux-system}\n  postBuild: {substitute: {flate-campaign: value}}\n",
		),
	)
	for _, command := range []string{"test", "build", "diff"} {
		t.Run(command, func(t *testing.T) { runConciseFailureDiagnosticsCommand(t, &command, &current, &orig) })
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_ConciseEntryFailureDiagnostics(t *testing.T) {
	root := t.TempDir()
	testutil.WriteFile(t, root, "kustomization.yaml", "resources: [missing.yaml]\n")
	var first string
	for _, level := range []string{"error", "debug"} {
		cli := runCLI(
			t,
			"build",
			"all",
			"--path",
			root,
			"--concurrency",
			"2",
			"--no-progress",
			"--cache-dir",
			t.TempDir(),
			"--log-level",
			level,
		)
		stderr, code := cli.stderr, cli.code
		assert.FatalIf(t, code != 1, "exit=%d stderr=%s", code, stderr)
		found := false
		for row := range strings.SplitSeq(stderr, "\n") {
			if !strings.Contains(row, "✗") || !strings.Contains(row, "missing.yaml") {
				continue
			}
			found = true
			assert.FatalIf(t, first != "" && first != row, "debug changed entry failure: %q != %q", row, first)
			first = row
		}
		assert.FatalIf(t, !found || !strings.Contains(stderr, "missing.yaml"), "missing entry failure: %s", stderr)
		for _, message := range []string{"orchestrator: entry failed", "cli: invocation failed"} {
			assert.FatalIf(
				t,
				strings.Contains(stderr, message) != (level == "debug"),
				"diagnostic %q at %s: %s",
				message,
				level,
				stderr,
			)
		}
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_Diff_UnresolvedEntry(t *testing.T) {
	const remote = "https://checkout.fixture.invalid/site"
	const source = "apiVersion: source.toolkit.fluxcd.io/v1\nkind: GitRepository\n" +
		"metadata: {name: flux-system, namespace: flux-system}\n" +
		"spec:\n  interval: 1m\n  url: " + remote + "\n  ref: {branch: main}\n"
	const filtered = source + "  ignore: /entry/kustomization.yaml\n"
	const configMap = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: input}\ndata: {value: "

	for _, tc := range []struct {
		name, base, current, failureSide string
		builder                          bool
	}{
		{name: "current snapshot", base: source, current: filtered, failureSide: "current", builder: true},
		{name: "original snapshot", base: filtered, current: source, failureSide: "orig", builder: true},
		{name: "builderless entry", base: source, current: filtered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if tc.builder {
				testutil.WriteFile(t, root, "entry/kustomization.yaml", "resources: [source.yaml, input.yaml]\n")
			}
			testutil.WriteFile(t, root, "entry/source.yaml", tc.base)
			testutil.WriteFile(t, root, "entry/input.yaml", configMap+"before}\n")
			repo := testutil.GitInit(t, root)
			_, err := repo.CreateRemote(&config.RemoteConfig{Name: "origin", URLs: []string{remote}})
			assert.NoError(t, err)
			testutil.GitCommitAll(t, repo, "base", &git.CommitOptions{
				Author: &object.Signature{Name: "fixture", Email: "fixture@example.test"},
			})
			entry := filepath.Join(root, "entry")
			args := []string{
				"diff", "--base", "HEAD", "-p", entry, "-o", "diff", "--concurrency", "2",
				"--no-progress", "--cache-dir", t.TempDir(),
			}
			if tc.name == "current snapshot" {
				unchanged := runCLI(t, args...)
				assert.Equal(t, unchanged.code, 0)
				assert.Equal(t, unchanged.stdout, "")
			}

			testutil.WriteFile(t, root, "entry/source.yaml", tc.current)
			testutil.WriteFile(t, root, "entry/input.yaml", configMap+"after}\n")
			result := runCLI(t, args...)
			if tc.failureSide == "" {
				assert.FatalIf(t, result.code != 0, "exit=%d stderr=%s", result.code, result.stderr)
				return
			}
			assert.Equal(t, result.code, 1)
			assert.Equal(t, result.stdout, "")
			want := tc.failureSide + " snapshot: entry " + strconv.Quote(entry) + " could not be resolved"
			assert.ErrorIf(t, !strings.Contains(result.stderr, want), "missing entry diagnostic: %s", result.stderr)
		})
	}
}

func runConciseFailureDiagnosticsCommand(t *testing.T, command, current, orig *string) {
	t.Helper()

	var first string
	for _, level := range []string{"error", "debug"} {
		args := []string{
			(*command),
			"all",
			"--path",
			(*current),
			"--concurrency",
			"2",
			"--no-progress",
			"--cache-dir",
			t.TempDir(),
			"--log-level",
			level,
		}
		if (*command) == "diff" {
			args = append(args, "--path-orig", (*orig))
		}
		cli := runCLI(t, args...)
		stdout, stderr, code := cli.stdout, cli.stderr, cli.code
		assert.FatalIf(t, code != 1, "exit=%d stdout=%s stderr=%s", code, stdout, stderr)
		report := stderr
		if (*command) == "test" {
			report = stdout
		}
		rows := strings.Split(report, "\n")
		found := false
		for _, row := range rows {
			if !strings.Contains(row, "✗") || !strings.Contains(row, "flux-system/apps") {
				continue
			}
			found = true
			assert.FatalIf(t, strings.Count(row, "flux-system/apps") != 1 ||
				strings.Count(row, "invalid substitute variable flate-campaign") != 1 ||
				strings.Contains(row, "flux error") ||
				strings.Contains(row, "invalid substitute reference"), "failure row: %s", row)
			assert.FatalIf(t, first != "" && row != first, "debug changed the report: %q != %q", row, first)
			first = row
		}
		assert.FatalIf(t, !found, "missing failure row: %s", report)
		assert.FatalIf(
			t,
			strings.Contains(stderr, "must match") != (level == "debug"),
			"debug details at %s: %s",
			level,
			stderr,
		)
	}
}
