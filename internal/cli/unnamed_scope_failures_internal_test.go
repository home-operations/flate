package cli

import (
	"bytes"
	"path/filepath"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestNew_UnnamedScope_ErrorBytes(t *testing.T) {
	preservePersistenceNoticeState(t)
	root := writeNamedScopeFixture(t)
	want := "reconcile completed with 1 failure(s):\n  Kustomization." + kustomizev1.GroupVersion.Group + "/flux-system/outside: not found\n  (+1 blocked by failed/missing dependencies)"
	for _, verb := range []string{"get", "test"} {
		t.Run(verb, func(t *testing.T) {
			kind := "ks"
			if verb == "test" {
				kind = "all"
			}
			args := []string{
				verb,
				kind,
				"--path",
				filepath.Join(root, "cluster"),
				"--cache-dir",
				t.TempDir(),
				"--concurrency",
				"2",
			}
			cmd := New("test", RunConfig{})
			cmd.SetContext(t.Context())
			cmd.SetArgs(args)
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(&bytes.Buffer{})
			err := cmd.Execute()
			assert.FatalIf(t, err == nil, "%v", "unnamed failure returned nil")
			expected := want
			if verb == "test" {
				expected = "test failures detected\n" + want
			}
			assert.Equal(t, err.Error(), expected)
		})
	}
}
