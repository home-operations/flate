package fluxgen

import (
	"fmt"
	"math/rand/v2"
	"path"
	"testing"
	"time"

	"github.com/go-git/go-git/v6/plumbing"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type historySelection struct {
	App, Peer     Owner
	Entry, Target string
	Source        manifest.NamedResource
	Mode          Mode
	Edit          EditKind
	Suspended     Side
	Package       bool
	WithoutGit    bool
}

const (
	historyUnchanged = iota
	historyPayload
	historySuspendBase
	historySuspendHead
	historyRemoved
	historyRenamed
	historyEdits
)

const (
	noCheckoutMetadata = 2*historyEdits + iota
	loosePackage
	workingRevision
	unrelatedRevision
	removeApplication
	restoreApplication
	// RootApplication compares a Helm-installed sync at the checkout root.
	RootApplication
	looseAlias
	literalEntry
	failedBoth
	suspendedBoth
	movedPath
	movedPathContent
	// HistoryLayouts covers implicit and explicit sources, available Git states and owner transitions.
	HistoryLayouts
)

func chooseHistory(seed, layout uint64) historySelection {
	const stream = 5
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // Seeded test choices.
	apps := cliApps(rng)
	cmd := chooseCLI(seed, rng, apps)
	h := historySelection{
		App: apps[0], Peer: apps[1], Entry: cmd.Entry, Target: cmd.Target,
		Source: manifest.BootstrapSourceID, Mode: Dirty, Edit: EditInput,
	}
	if layout/historyEdits%2 != 0 {
		h.Source = repositorySource(seed)
	}
	if rng.Uint64()&1 == 0 {
		h.App.Path = path.Join(h.Peer.Name, h.App.Path)
	}
	switch layout % historyEdits {
	case historyUnchanged:
		h.Edit = NoOp
		h.WithoutGit = layout == noCheckoutMetadata
	case historySuspendBase:
		h.Suspended = Base
	case historySuspendHead:
		h.Suspended = Head
	case historyRemoved, historyRenamed:
		h.Mode = Committed
		h.Edit = Remove
		if layout%historyEdits == historyRenamed {
			h.Edit = Rename
		}
		h.Peer.Namespace = "peer-" + h.App.Namespace
		h.Peer.Name = h.App.Name
	}
	h.Package = h.Mode == Dirty && layout != loosePackage && layout != looseAlias
	return h
}

func (h *historySelection) snapshot(tb testing.TB, side Side) packageState {
	tb.Helper()
	app := h.App
	owner := app.declaration(h.Source)
	owner.Spec.Suspend = side == h.Suspended
	file := app.Name + ".yaml"
	declarations := []runtime.Object{owner}
	if h.Source != manifest.BootstrapSourceID {
		git := localGitRepository(h.Source)
		git.Spec.Reference = nil
		declarations = append(declarations, git)
	}
	files := map[string]string{path.Join(h.Entry, file): manifesttest.Manifests(declarations...)}
	if h.Package {
		files[path.Join(h.Entry, kustFile)] = manifesttest.Resources(file)
	}
	name, value := app.Name, app.Role
	var resources []string
	if h.Mode == Committed {
		control := "fixed-" + app.Name
		files[path.Join(app.Path, control+".yaml")] = manifesttest.Manifests(
			manifesttest.ConfigMap(app.Namespace, control, nil),
		)
		resources = append(resources, control+".yaml")
		if side == Head {
			peer := h.Peer
			files[path.Join(h.Entry, peer.Namespace+".yaml")] = manifesttest.Manifests(peer.declaration(h.Source))
			files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(file)
			files[path.Join(peer.Path, file)] = manifesttest.Manifests(
				manifesttest.ConfigMap(peer.Namespace, peer.Name, nil),
			)
			name = "renamed-" + name
		}
	}
	if side == Head && h.Edit == EditInput && h.Suspended == 0 {
		value = "changed-" + app.Role
	}
	state := packageState{files: files}
	if side == Base || h.Edit != Remove {
		object := manifesttest.ConfigMap(app.Namespace, name, map[string]string{providerValue: value})
		files[path.Join(app.Path, name+".yaml")] = manifesttest.Manifests(object)
		resources = append(resources, name+".yaml")
		state.resource = app.ownedDocument(tb, object)
	}
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(resources...)
	if h.Suspended != 0 {
		state.resource = manifesttest.Document(owner)
	}
	return state
}

func unchangedWarnings(clusters ...string) []string {
	if len(clusters) == 0 {
		clusters = []string{""}
	}
	prefixes := [...]string{origSnapshot, currentSnapshot}
	const message = "no changes detected between current and base inputs; output is empty; Flux-excluded files do not count"
	warnings := make([]string, 0, len(clusters)*len(prefixes))
	for _, cluster := range clusters {
		if cluster != "" {
			cluster += ": "
		}
		for _, prefix := range prefixes {
			warnings = append(warnings, fmt.Sprintf("[%s] %s%s%s", manifest.WarnPathConfig, prefix, cluster, message))
		}
	}
	return warnings
}

func (h *historySelection) report(tb testing.TB, before, after *packageState) CLIProperty {
	tb.Helper()
	dir := h.App.Path
	var warnings []string
	switch {
	case h.Edit == NoOp:
		warnings = unchangedWarnings()
	case h.Suspended != 0:
		dir = h.Entry
		side := sideCurrent
		if h.Suspended == Base {
			side = sideOrig
		}
		warnings = append(
			warnings,
			fmt.Sprintf("[%s] %s %s: 1 object not rendered on the %s side; diff suppressed (suspended on %s)",
				manifest.WarnDiffSuppressed, manifest.KindKustomization, h.App.identity().NamespacedName(), side, side),
		)
	}
	return CLIProperty{
		Stdout: new(testutil.UnifiedResource(tb, dir, before.resource, after.resource)),
		Stderr: persistenceNotice(warnings...),
	}
}

// ApplicationCleanup varies what remains in Git after the parent stops listing a child.
type ApplicationCleanup uint8

// Each cleanup keeps the same parent resources edit.
const (
	DeleteApplication ApplicationCleanup = iota
	DeletePayload
	EditRecipeOnly
	DeleteDeclaration
)

// ApplicationCleanups bounds the independent deletion choices explored by the fuzzer.
const ApplicationCleanups = uint8(DeleteDeclaration) + 1

// GenerateHistorySelection compares Git revisions with explicit scope, suspension, and in-tree cache placement.
func (ac ApplicationCleanup) GenerateHistorySelection(
	tb testing.TB,
	seed uint64,
) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	layout := seed % HistoryLayouts
	switch layout {
	case failedBoth, suspendedBoth, movedPath, movedPathContent:
		h := chooseHistory(seed, historyPayload)
		return h.ownerTransition(tb, seed, layout)
	case removeApplication, restoreApplication, RootApplication:
		r := newReleaseRun(seed)
		r.applicationHistory(tb, layout, ac)
		return r.plan, r.want, false
	case workingRevision, unrelatedRevision, literalEntry:
		r := newEntryScope(seed, layout)
		switch layout {
		case workingRevision:
			r.workingRevision(tb)
		case unrelatedRevision:
			r.unrelatedRevision()
		case literalEntry:
			r.literalEntry(tb)
		}
		return r.plan, r.want, layout == workingRevision
	}
	h := chooseHistory(seed, layout)
	return h.generate(tb, seed)
}

func (h *historySelection) ownerTransition(
	tb testing.TB, seed, layout uint64,
) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	cmd := cliChoice{Entry: h.Entry, Target: "ks", Format: jsonFormat}
	run := newCLIRun(generatedCheckout(seed, h.Source), []any{h, layout}, &cmd)
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	var sides [2]packageState
	var failures [2]string
	var declarations [2]map[string]any
	for i, side := range []Side{Base, Head} {
		if side == Head && (layout == movedPath || layout == movedPathContent) {
			h.App.Path = path.Join(h.Peer.Name, h.App.Path)
		}
		if layout != movedPathContent {
			h.Edit = NoOp
		}
		sides[i] = h.snapshot(tb, side)
		decl := h.App.declaration(h.Source)
		if layout == suspendedBoth {
			decl.Spec.Suspend = true
			decl.Spec.Interval.Duration *= time.Duration(i + 1)
		}
		name := h.App.Name + ".yaml"
		sides[i].files[path.Join(h.Entry, name)] = manifesttest.YAML(decl)
		declarations[i] = modeledObject(decl)
		if layout == failedBoth {
			missing := []string{h.App.Name, h.Peer.Name}[i] + ".missing"
			sides[i].files[path.Join(h.App.Path, kustFile)] = manifesttest.Resources(name, missing)
			failures[i] = missingEntryResource(decl.Spec.Path, missing, false)
		}
	}
	var want CLIProperty
	exits := [2]int{}
	id := h.App.identity()
	if layout == failedBoth {
		note := diff.Suppression{
			Parent: diff.Parent{NamedResource: id}, Side: sideBoth,
			Reason: "failed on both sides: orig: " + failures[0] + "; current: " + failures[1],
		}
		report.Suppressed = append(report.Suppressed, note)
		for i, side := range []string{origSnapshot, currentSnapshot} {
			want.Stderr += fmt.Sprintf("\n  ✗  %s%s  %s  %s\n", side, id.Kind, id.NamespacedName(), failures[i])
		}
		want.Stderr += warningNotice(suppressionMessage(&note)) + "\n  ✗ 2 failed\n"
		want.Code, exits = 1, [2]int{1, 1}
	} else {
		report.Changes = append(
			report.Changes,
			documentChange(&diff.Parent{Path: h.Entry}, declarations[0], declarations[1]),
		)
		if layout == suspendedBoth {
			note := suspendedSnapshots(id)
			report.Suppressed = append(report.Suppressed, note)
			want.Stderr = warningNotice(suppressionMessage(&note))
		}
		if layout == movedPathContent {
			parent := diff.Parent{NamedResource: id, Path: h.App.Path}
			report.Changes = append(report.Changes, documentChange(&parent, sides[0].resource, sides[1].resource))
		}
	}
	want.Stdout = jsonOutput(tb, report)
	route := directoryComparison(run.plan, h.Entry, sides[0].files, sides[1].files)
	inv := run.invoke(cmd.diff(route, jsonFormat), &want)
	inv.ProbeExits = exits
	inv.ProbeUnlabelled = []manifest.NamedResource{id}
	return run.plan, run.want, false
}

func (h *historySelection) generate(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	run := newCLIRun(
		generatedCheckout(seed, h.Source),
		h,
		&cliChoice{Entry: h.Entry, Target: h.Target, Format: yamlFormat, cache: h.App.Name},
	)
	plan, c := run.plan, &run.plan.Schema.Case
	c.Setup = []testfixture.Operation{{Commit: baseCommit}}
	c.Directory = repoToken
	before, after := h.snapshot(tb, Base), h.snapshot(tb, Head)
	copyFiles(plan.Files, repository, before.files)
	if h.Edit != NoOp {
		plan.Schema.Overlays = []testfixture.Overlay{writeOverlay(plan.Files, "edit", before.files, after.files)}
		if h.Mode == Committed {
			plan.Schema.Commits = append(plan.Schema.Commits, syncCommit(headCommit, baseCommit, "edit", 1))
			c.Setup = []testfixture.Operation{{Commit: headCommit}}
			dirty := map[string]string{
				path.Join(h.App.Path, h.Peer.Namespace+".yaml"): manifesttest.Manifests(
					manifesttest.ConfigMap(h.App.Namespace, h.Peer.Namespace, nil),
				),
				h.Peer.Namespace + ".txt": h.Peer.Role,
			}
			plan.Schema.Overlays = append(plan.Schema.Overlays, writeOverlay(plan.Files, "untracked", nil, dirty))
			c.Setup = append(c.Setup, testfixture.Operation{Overlay: "untracked"})
		} else {
			c.Setup = append(c.Setup, testfixture.Operation{Overlay: "edit"})
		}
	}
	want := h.report(tb, &before, &after)
	h.probes(tb, &run, &want)
	return plan, run.want, false
}

func (h *historySelection) probes(tb testing.TB, run *cliRun, want *CLIProperty) {
	tb.Helper()
	cmd := &run.command
	commit := comparisonInput{flag: baseFlag + "=@@commit:base@@"}
	if h.WithoutGit {
		c := &run.plan.Schema.Case
		c.Setup = append(c.Setup, testfixture.Operation{NoGit: repository})
		cmd.Entry, cmd.Target = "", imagesTarget
		reason := fmt.Sprintf(
			"flate error: input path %q is not inside a git working tree; provide a base input or a base revision with a git checkout\n",
			repoToken,
		)
		run.invoke(
			cmd.diff(comparisonInput{}, ""),
			&CLIProperty{Code: 1, Stdout: new(""), Stderr: reason + persistenceNotice()},
		)
		return
	}
	if h.Mode == Committed {
		cmd.Scope = cliScope{Name: h.App.Name, Namespace: h.App.Namespace}
		run.invoke(cmd.diff(commit, diffVerb), want)
		return
	}
	if h.Edit == EditInput && h.Suspended == 0 {
		inventory := []map[string]any{h.App.inventory(h.Source)}
		run.invoke(cmd.get(), &CLIProperty{Stdout: new(cliModelYAML(tb, inventory)), Stderr: persistenceNotice()})
		head := cmd.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb)
		if h.Source != manifest.BootstrapSourceID {
			head.Invoke.Argv = append(
				head.Invoke.Argv,
				"--allow-missing-kinds",
				manifest.KindSecret+","+manifest.KindConfigMap,
			)
		}
		run.invoke(head, want)
	}
	cmd.root, cmd.Target, cmd.cache = ".", allTarget, h.Peer.Name
	locations := []string{""}
	repeats := 1
	if h.Source != manifest.BootstrapSourceID && h.Edit == EditInput && h.Suspended == 0 {
		dir := "." + h.App.Name
		locations = append(locations, "./"+dir, path.Join(repoToken, dir+"-other"))
		repeats = 3
	}
	for _, location := range locations {
		if location != "" {
			cmd.cache, cmd.cachePath = "", location
		}
		for range repeats {
			run.invoke(cmd.diff(commit, diffVerb), want)
		}
	}
}
