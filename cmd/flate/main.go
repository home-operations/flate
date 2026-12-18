// flate — local validator for Flux GitOps repositories.
package main

import (
	"os"
	"runtime/debug"

	"github.com/KimMachineGun/automemlimit/memlimit"

	"github.com/home-operations/flate/internal/cli"
	flateversion "github.com/home-operations/flate/internal/core/version"
)

// version and commit are stamped at build time via -ldflags: goreleaser
// sets version for release binaries, and the container Dockerfile sets both.
// With a plain `go build` / `go install` they keep their defaults and we
// fall back to the module BuildInfo for a useful version display.
//
//nolint:gochecknoglobals // Release builds inject version and commit with linker flags.
var (
	version = "dev"
	commit  = "unknown"
)

const (
	shortCommitLength = 7
	gcPercent         = 400
	memoryLimitRatio  = 0.8
)

func main() {
	tuneGC(memlimit.Set)
	flateversion.Set(resolvedVersion())
	os.Exit(cli.Execute(versionString()))
}

// versionString renders the value behind `flate --version`, appending a
// short commit when one was stamped in (the container build sets it).
func versionString() string {
	v := resolvedVersion()
	if commit == "unknown" {
		return v
	}
	return v + " (" + commit[:min(len(commit), shortCommitLength)] + ")"
}

// tuneGC raises the GC target for flate's short-lived, allocation-heavy
// batch runs. A cold reconcile churns hundreds of GC cycles at the
// default GOGC=100. A higher heap goal reduces collections at the cost
// of peak resident memory. The cgroup limit sets a separate soft limit.
// GOGC overrides the GC target; GOMEMLIMIT or AUTOMEMLIMIT=off overrides
// the soft memory limit.
func tuneGC(setMemoryLimit func(...memlimit.Option) (int64, error)) {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(gcPercent)
	}
	// Cgroup detection is best effort, including on unsupported platforms.
	_, _ = setMemoryLimit(
		memlimit.WithProvider(memlimit.FromCgroup),
		memlimit.WithRatio(memoryLimitRatio),
		memlimit.WithLogger(nil),
	)
}

func resolvedVersion() string {
	if version != "dev" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return version
}
