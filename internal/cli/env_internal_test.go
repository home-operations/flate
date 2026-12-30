package cli

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEnv_SliceFlagParsesCSV(t *testing.T) {
	for _, tc := range []struct {
		name, env string
		args      []string
		want      []string
		setEnv    bool
		changed   bool
	}{
		{name: "defaults", want: []string{"Secret", "CustomResourceDefinition"}},
		{name: "replacement flag", args: []string{"--skip-kinds", "Job"}, want: []string{"Job"}, changed: true},
		{name: "empty flag", args: []string{"--skip-kinds", ""}, want: []string{}, changed: true},
		{name: "environment", env: "ConfigMap,Secret", setEnv: true, want: []string{"ConfigMap", "Secret"}, changed: true},
		{name: "empty environment", setEnv: true, want: []string{}, changed: true},
		{name: "flag overrides environment", env: "ConfigMap", setEnv: true, args: []string{"--skip-kinds", "Secret"}, want: []string{"Secret"}, changed: true},
		{name: "empty flag overrides environment", env: "ConfigMap", setEnv: true, args: []string{"--skip-kinds", ""}, want: []string{}, changed: true},
		{name: "flag overrides empty environment", setEnv: true, args: []string{"--skip-kinds", "Job"}, want: []string{"Job"}, changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.setEnv {
				t.Setenv("FLATE_SKIP_KINDS", tc.env)
			}
			cmd := &cobra.Command{}
			var flags commonFlags
			bindCommon(cmd.Flags(), &flags)
			assert.NoError(t, cmd.Flags().Parse(tc.args))
			assert.NoError(t, applyEnvVars(cmd))
			assert.Diff(t, flags.skipKinds, tc.want)
			assert.Equal(t, cmd.Flags().Changed("skip-kinds"), tc.changed)
		})
	}
}

// TestEnvKey pins the kebab→snake transform so future refactors don't
// silently change which env vars users export.
func TestEnvKey(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"path":         "FLATE_PATH",
		"path-orig":    "FLATE_PATH_ORIG",
		"log-level":    "FLATE_LOG_LEVEL",
		"skip-kinds":   "FLATE_SKIP_KINDS",
		"api-versions": "FLATE_API_VERSIONS",
		"source-root":  "FLATE_SOURCE_ROOT",
	} {
		{
			got := envKey(in)
			assert.ErrorIf(t, got != want, "envKey(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEnv_SourceRoots(t *testing.T) {
	const key = "FLATE_SOURCE_ROOT"
	list := "sync=apps=a" + string(filepath.ListSeparator) + "team/sync=other"
	for _, tc := range []struct {
		name, env, wantErr string
		args, want         []string
	}{
		{name: "list", env: list, want: []string{"sync=apps=a", "team/sync=other"}},
		{name: "empty", want: []string{}},
		{name: "empty element", env: string(filepath.ListSeparator) + "sync=apps", wantErr: key + " path 1 is empty"},
		{
			name: "repeated flags replace invalid environment list",
			env:  string(filepath.ListSeparator),
			args: []string{"--source-root", "sync=a:b", "--source-root", "team/sync=other"},
			want: []string{"sync=a:b", "team/sync=other"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(key, tc.env)
			cmd := &cobra.Command{}
			var flags commonFlags
			bindCommon(cmd.Flags(), &flags)
			assert.NoError(t, cmd.Flags().Parse(tc.args))
			err := applyEnvVars(cmd)
			if tc.wantErr != "" {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error, got %v", err)
				assert.Equal(t, err.Error(), tc.wantErr)
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, buildOrchCfg(&flags).SourceRoots, tc.want)
		})
	}
}

func TestPathListEnv_EmptySupplyPath(t *testing.T) {
	t.Parallel()
	separator := string(filepath.ListSeparator)
	for _, input := range []string{separator, "file" + separator, separator + "file"} {
		t.Run(input, func(t *testing.T) {
			t.Parallel()
			_, err := pathListEnv("FLATE_SUPPLY", input)
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error, got %v", err)
			assert.ErrorIf(t, !strings.HasPrefix(err.Error(), "FLATE_SUPPLY path "), "unexpected error: %v", err)
		})
	}
}
