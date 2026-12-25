package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	cacheVerb    = "cache"
	cacheAgeFlag = "max-age"
)

type cacheSweep struct {
	cache.SweepOpts

	Directory string
	Binding   optionBinding
}

func chooseSweep(seed uint64, entry string) cacheSweep {
	opts := cacheSweep{Directory: cacheToken, Binding: optionBinding(seed) % optionBindings}
	variant := seed / uint64(optionBindings)
	opts.DryRun = variant&1 != 0
	const (
		_ = iota
		absentDirectory
		negativeAge
		missingRoot
		modes
	)
	switch (variant >> 1) % modes {
	case absentDirectory:
		opts.Directory = path.Join(cacheToken, entry)
	case negativeAge:
		opts.MaxAge = -time.Second * time.Duration(1+seed%uint64(time.Minute/time.Second))
	case missingRoot:
		opts.Directory = ""
	}
	return opts
}

func (c cacheSweep) command() (testfixture.Step, CLIProperty) {
	inv := &testfixture.Invocation{Argv: []string{cacheVerb, "gc"}, Env: make(map[string]string)}
	if c.Directory != "" {
		c.Binding.set(inv, cacheDirFlag, c.Directory)
		if c.DryRun || c.Binding != fromArgument || c.MaxAge != 0 {
			c.Binding.set(inv, "--"+cacheAgeFlag, c.MaxAge.String())
			c.Binding.set(inv, "--dry-run", strconv.FormatBool(c.DryRun))
		}
	}
	property := CLIProperty{Step: inv.Argv[1], Stdout: new(string)}
	switch {
	case c.Directory == "":
		property.Stderr = "flate error: cache: sweep: empty cache root\n"
	case c.MaxAge < 0:
		property.Stderr = "flate error: --max-age must be non-negative\n"
	default:
		line := "0 entries, 0 B in Git generations; blob reclamation is decided by OCI graph GC\n"
		if c.DryRun {
			line = "[dry-run] " + line
		}
		property.Stdout = &line
	}
	if property.Stderr != "" {
		property.Code = 1
	}
	inv.Code = new(property.Code)
	return testfixture.Step{ID: property.Step, Invoke: inv}, property
}

func (c *composition) warmSource(plan *testfixture.Generated, scenario *testfixture.Case, model *CompositionModel) {
	chart := c.Graph.Placements[0].Chart
	source := chart.Source
	owner := Owner{Name: chart.Name, Namespace: source.Namespace, Path: chart.Name}
	plan.Files[path.Join(repository, source.Name, source.Name+".yaml")] = manifesttest.Manifests(
		localGitRepository(source), fluxKustomization(&owner, source))
	warm := *c
	warm.Graph.Entry = source.Name
	scenario.ReuseCache = true
	warm.cache = cacheToken
	docs := []map[string]any{
		configMapModel(
			owner.identity(),
			chart.Name,
			map[string]string{chartVersionKey: chart.Versions[len(chart.Versions)-1]},
		),
	}
	for _, step := range []string{"prime", "warm"} {
		build := warm.invoke(step, repoToken, buildVerb, allTarget, "--git-depth", "0")
		scenario.Steps = append(scenario.Steps, build)
		model.Documents = append(
			model.Documents,
			CLIProperty{Step: step, Format: c.Format, Documents: docs, Stderr: persistenceNotice()},
		)
	}
}

func externalSnapshotWarnings(owner, source manifest.NamedResource) []string {
	rows := []string{sideOrig, sideCurrent}
	for i, side := range rows {
		rows[i] = fmt.Sprintf("[%s] %s snapshot: %s %s: external source %s is outside the local tree; not rendered",
			manifest.WarnExternalSource, side, owner.Kind, owner.NamespacedName(), source)
	}
	return rows
}

func persistenceNotice(additional ...string) string {
	var rows []string
	if reason := cache.RenderPersistenceDisabledReason(); reason != "" {
		rows = append(rows, fmt.Sprintf(
			"[%s] render persistence is disabled: %s; source caching remains available",
			manifest.WarnRenderPersistenceDisabled,
			reason,
		))
	}
	return warningNotice(append(rows, additional...)...)
}

func warningNotice(rows ...string) string {
	if len(rows) == 0 {
		return ""
	}
	return fmt.Sprintf("\n  ⚠ warnings (%d)\n    %s\n", len(rows), strings.Join(rows, "\n    "))
}
