package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/home-operations/flate/pkg/manifest"
)

// envPrefix is prepended to every flag name to form its env-var key.
// `--path` ↦ FLATE_PATH, `--skip-kinds` ↦ FLATE_SKIP_KINDS, etc.
const envPrefix = "FLATE_"

// envKey returns the env-var name corresponding to a cobra flag.
// Identity transform: kebab → snake, uppercase, FLATE_ prefix.
func envKey(flagName string) string {
	var key strings.Builder
	key.Grow(len(envPrefix) + len(flagName))
	writeEnvKey(&key, flagName)
	return key.String()
}

func writeEnvKey(dst *strings.Builder, flagName string) {
	dst.WriteString(envPrefix)
	for _, r := range flagName {
		if r == '-' {
			r = '_'
		}
		dst.WriteRune(unicode.ToUpper(r))
	}
}

// applyEnvVars fills any flag on cmd that wasn't explicitly set on
// the command line from its FLATE_<UPPER_SNAKE> env var. CLI args
// always win — env vars only cover the gap. Slice/map/bool/duration
// values parse the same form pflag accepts on argv (CSV for slices,
// `k=v,k=v` for maps, `true/false/1/0` for bools, `30m` for durations).
// An invalid value fails loud with the offending env key named.
//
//nolint:errcheck // Both path-list flags use StringArray, which implements pflag.SliceValue.
func applyEnvVars(cmd *cobra.Command) error {
	var firstErr error
	cmd.Flags().VisitAll(func(f *pflag.Flag) {
		if firstErr != nil || f.Changed || (f.Name == "help" || f.Name == versionFlag) {
			return
		}
		key := envKey(f.Name)
		v, ok := os.LookupEnv(key)
		if !ok {
			return
		}
		if f.Name == "supply" || f.Name == "source-root" {
			entries, err := pathListEnv(key, v)
			if err != nil {
				firstErr = err
				return
			}
			firstErr = f.Value.(pflag.SliceValue).Replace(entries)
			f.Changed = firstErr == nil
			return
		}
		if err := f.Value.Set(v); err != nil {
			firstErr = fmt.Errorf("invalid %s %q: %w", key, v, err)
			return
		}
		f.Changed = true
	})
	return firstErr
}

func pathListEnv(key, input string) ([]string, error) {
	if input == "" {
		return nil, nil
	}
	paths := filepath.SplitList(input)
	for i, path := range paths {
		if path == "" {
			return nil, manifest.NewError(manifest.ErrInput, nil, fmt.Sprintf("%s path %d is empty", key, i+1))
		}
	}
	return paths, nil
}

// annotateEnvUsage appends `[env: FLATE_X]` to every flag's Usage in
// the command tree so the env-var surface is discoverable through
// `--help`. cobra short-circuits on `--help` without running PreRun,
// so the annotation must be baked into the usage string at command-
// construction time.
//
// Walks LocalFlags() at every node: that's local-non-persistent +
// own-persistent, which covers each flag exactly once across the
// tree — root contributes its own persistent flags (e.g. log-level),
// subcommands contribute their local flags, and inherited persistent
// flags are picked up via cobra's shared *pflag.Flag pointer so
// rendering inherited flags shows the annotation too. Using Flags()
// here would miss root's own persistent flags (cobra only merges
// persistent flags from *parents*, and root has none).
func annotateEnvUsage(root *cobra.Command) {
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		cmd.LocalFlags().VisitAll(func(f *pflag.Flag) {
			if f.Name == "help" || f.Name == versionFlag {
				return
			}
			usage := strings.TrimRight(f.Usage, " ")
			var text strings.Builder
			text.Grow(len(usage) + len(" [env: ]") + len(envPrefix) + len(f.Name))
			text.WriteString(usage)
			text.WriteString(" [env: ")
			writeEnvKey(&text, f.Name)
			text.WriteByte(']')
			f.Usage = text.String()
		})
		for _, sub := range cmd.Commands() {
			walk(sub)
		}
	}
	walk(root)
}
