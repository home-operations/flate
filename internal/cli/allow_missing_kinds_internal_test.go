package cli

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestBindCommon_AllowMissingKinds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		args, want []string
	}{
		{name: "default"},
		{name: "Secret", args: []string{"--allow-missing-kinds=Secret"}, want: []string{manifest.KindSecret}},
		{name: "ConfigMap", args: []string{"--allow-missing-kinds=ConfigMap"}, want: []string{manifest.KindConfigMap}},
		{name: "CRD", args: []string{"--allow-missing-kinds=CustomResourceDefinition"}, want: []string{manifest.KindCustomResourceDefinition}},
		{name: "repeated CSV and duplicates", args: []string{"--allow-missing-kinds=Secret,ConfigMap", "--allow-missing-kinds=Secret,CustomResourceDefinition"}, want: []string{manifest.KindSecret, manifest.KindConfigMap, manifest.KindSecret, manifest.KindCustomResourceDefinition}},
		{name: "explicit empty", args: []string{"--allow-missing-kinds="}, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var flags commonFlags
			fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
			bindCommon(fs, &flags)
			assert.NoError(t, fs.Parse(tc.args))
			assert.NoError(t, flags.loadInputs(t.Context(), nil))
			assert.Diff(t, buildOrchCfg(&flags).AllowMissingKinds, tc.want)
		})
	}
}

func TestLoadInputs_AllowMissingKindsBeforeSupply(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ arg, invalid string }{{"secret", "secret"}, {"Unknown", "Unknown"}, {"true", "true"}, {"Secret,,ConfigMap", ""}, {"Secret,", ""}} {
		t.Run(tc.arg, func(t *testing.T) {
			t.Parallel()
			var flags commonFlags
			fs := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
			bindCommon(fs, &flags)
			assert.NoError(
				t,
				fs.Parse([]string{"--supply", filepath.Join(t.TempDir(), "absent"), "--allow-missing-kinds=" + tc.arg}),
			)
			err := flags.loadInputs(t.Context(), nil)
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected unsupported kind, got %v", err)
			assert.Equal(t, err.Error(), fmt.Sprintf("--allow-missing-kinds: unsupported kind %q", tc.invalid))
		})
	}
	t.Run("missing value", func(t *testing.T) {
		t.Parallel()
		fs := pflag.NewFlagSet(t.Name(), pflag.ContinueOnError)
		bindCommon(fs, &commonFlags{})
		err := fs.Parse([]string{"--allow-missing-kinds"})
		assert.FatalIf(t, err == nil, "expected missing value")
		assert.Equal(t, err.Error(), "flag needs an argument: --allow-missing-kinds")
	})
}

func TestEnv_AllowMissingKindsPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name, environment string
		flags, want       []string
		invalid           bool
	}{
		{name: "CSV", environment: "Secret,ConfigMap,CustomResourceDefinition", want: []string{manifest.KindSecret, manifest.KindConfigMap, manifest.KindCustomResourceDefinition}},
		{name: "invalid", environment: "secret", invalid: true},
		{name: "argument replaces environment", environment: "invalid", flags: []string{"--allow-missing-kinds=Secret"}, want: []string{manifest.KindSecret}},
		{name: "empty replaces environment", environment: "invalid", flags: []string{"--allow-missing-kinds="}, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FLATE_ALLOW_MISSING_KINDS", tc.environment)
			cmd := &cobra.Command{}
			var flags commonFlags
			bindCommon(cmd.Flags(), &flags)
			assert.NoError(t, cmd.Flags().Parse(tc.flags))
			assert.NoError(t, applyEnvVars(cmd))
			err := flags.loadInputs(t.Context(), nil)
			if tc.invalid {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected unsupported kind, got %v", err)
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, buildOrchCfg(&flags).AllowMissingKinds, tc.want)
		})
	}
}
