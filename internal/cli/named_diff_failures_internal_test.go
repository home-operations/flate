package cli

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_NamedScope_DiffFatalWriteError(t *testing.T) {
	root, orig := writeNamedScopeFixture(t), writeNamedScopeFixture(t)
	editScopeObject(
		t,
		root,
		"cluster/hr.yaml",
		func(hr *helmv2.HelmRelease) { hr.Spec.DependsOn = []helmv2.DependencyReference{{Name: "missing"}} },
	)
	want := errors.New("fatal diagnostic write failed")
	cmd := New("test", RunConfig{})
	cmd.SetContext(t.Context())
	cmd.SetArgs(
		[]string{
			"diff",
			"hr",
			"selected",
			"--path",
			filepath.Join(root, "cluster"),
			"--path-orig",
			filepath.Join(orig, "cluster"),
			"--cache-dir",
			t.TempDir(),
			"--concurrency",
			"2",
		},
	)
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetErr(failingWriter{err: want})
	{
		got := cmd.Execute()
		assert.FatalIf(t, !errors.Is(got, want), "fatal diff diagnostic write failure discarded: %v", got)
	}
}
