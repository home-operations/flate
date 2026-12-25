package harness

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/home-operations/flate/internal/cli"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	diffVerb   = "diff"
	buildVerb  = "build"
	allTarget  = "all"
	imagesVerb = "images"
	baseSide   = "base"
	headSide   = "head"
)

type referenceKey struct {
	args, environment, directory, inputs, responses string
}

type diffInvocation struct {
	fixture     *testfixture.Fixture
	step        *testfixture.Step
	config      cli.RunConfig
	cutoff      time.Time
	references  map[referenceKey]Result
	responses   string
	inputs      [2]string
	refCache    string
	original    []string
	flagEnd     int
	full        []string
	renderFlags []string
	paths       [2]string
	cache       string
	output      string
	ownerKind   string
	images      bool
	removed     bool
	attrs       []string
	fields      []string
	inputErr    error
	rejection   Result
	name        string
	kind        string
	namespace   string
}

func (c *Case) prepareInvocation(
	t *testing.T, step *testfixture.Step, inputs invocationInputs, replay bool,
) ([]string, *diffInvocation) {
	t.Helper()
	args := inputs.args
	isDiff := args[0] == diffVerb
	if !isDiff && !replay {
		return args, nil
	}
	config := cli.RunConfig{GitTransports: c.transport.probeGit}
	cmd := parseInvocation(t, args, config)
	flagEnd := len(args)
	if cmd != nil {
		if dash := cmd.ArgsLenAtDash(); dash >= 0 {
			// The parser returns every argument after the separator verbatim.
			flagEnd -= 1 + len(cmd.Flags().Args()) - dash
		}
		if replay && cmd.Flags().Lookup("concurrency") != nil {
			args = slices.Insert(slices.Clone(args), flagEnd, "--concurrency=8")
			flagEnd++
		}
	}
	if !isDiff {
		return args, nil
	}
	comparison := &diffInvocation{
		fixture: c.fixture, step: step, config: config,
		original: args, flagEnd: flagEnd, cutoff: c.cutoff, rejection: c.rejections[step.ID],
	}
	if cmd == nil {
		comparison.inputErr = errors.New("command did not reach execution")
		return args, comparison
	}

	var baseDir string
	if c.references != nil {
		baseDir = filepath.Join(c.probeRoot, "base")
	}
	comparison.resolveInputs(t, cmd, baseDir)
	if comparison.inputs != ([2]string{}) {
		comparison.responses = manifest.Fingerprint(*c.transport.responses.Load())
		if comparison.responses != "" {
			comparison.references = c.references
		}
	}
	if comparison.inputErr == nil {
		comparison.prepareCommands(t, cmd, cmd.Flags().Args())
	}
	return args, comparison
}

func parseInvocation(t *testing.T, args []string, config cli.RunConfig) *cobra.Command {
	t.Helper()
	restore := restoreLogging()
	defer restore()
	root := cli.New("dev", config)
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs(args)
	cmd, _, err := root.Find(args)
	if err != nil || cmd.RunE == nil {
		return nil
	}
	var called bool
	cmd.RunE = func(_ *cobra.Command, _ []string) error {
		called = true
		return nil
	}
	if err := root.ExecuteContext(t.Context()); err != nil || !called {
		return nil
	}
	return cmd
}

func (d *diffInvocation) resolveInputs(t *testing.T, cmd *cobra.Command, baseDir string) {
	t.Helper()
	fs := cmd.Flags()
	path, _ := fs.GetString("path")
	orig, _ := fs.GetString("path-orig")
	revision, _ := fs.GetString(baseSide)
	d.output, _ = fs.GetString("output")
	cache, _ := fs.GetString("cache-dir")
	grants := fs.Changed("source-root")
	externalPaths := grants || fs.Changed("supply") ||
		fs.Changed("registry-config") || d.step.Invoke.ProbeSourceRoot != ""
	unsupportedEnv := !referenceEnv(d.fixture.Plan.Env) || !referenceEnv(d.step.Invoke.Env)
	if externalPaths || unsupportedEnv {
		baseDir = ""
	}
	snapshot, err := d.fixture.DiffSnapshots(t, &testfixture.DiffInput{
		Entry:         path,
		Original:      orig,
		Revision:      revision,
		Implicit:      d.step.Invoke.ImplicitBase,
		SiblingGrants: grants,
		BaseDir:       baseDir,
		Cache:         cache,
	})
	d.paths, d.inputs, d.inputErr = snapshot.Paths, snapshot.Inputs, err
	// A missing explicit directory fails admission. A historical deletion is a valid empty side.
	if orig != "" && d.inputErr == nil && d.rejection.Code == 1 {
		if _, statErr := os.Stat(orig); errors.Is(statErr, os.ErrNotExist) {
			d.inputErr = statErr
		}
	}
	if d.inputErr == nil {
		d.cache = testfixture.CopyCache(t, cache, "")
		if baseDir != "" && d.cache != "" {
			d.refCache = filepath.Join(filepath.Dir(baseDir), "cache")
		}
	}
}

func referenceEnv(env map[string]string) bool {
	_, noColor := env["NO_COLOR"]
	return len(env) == 0 || len(env) == 1 && noColor
}

func (d *diffInvocation) prepareCommands(t *testing.T, cmd *cobra.Command, positional []string) {
	t.Helper()
	fs := cmd.Flags()
	d.images = cmd.Name() == imagesVerb
	if len(positional) == 0 && !d.step.Invoke.ProbeNamespaceIndependent {
		d.namespace, _ = fs.GetString("namespace")
	}
	switch {
	case d.images:
		d.full = []string{"get", imagesVerb}
		d.removed, _ = fs.GetBool("include-removed")
	case cmd.Name() == "hr" && len(positional) == 0:
		d.full = []string{buildVerb, allTarget}
		d.ownerKind = manifest.KindHelmRelease
	case cmd.Name() == "ks" && len(positional) == 0 && len(d.step.Invoke.ProbeUnlabelled) != 0:
		d.full = []string{buildVerb, allTarget}
		d.ownerKind = manifest.KindKustomization
	case cmd.Name() == diffVerb:
		d.full = []string{buildVerb}
	default:
		d.full = append([]string{buildVerb, cmd.Name()}, positional...)
	}
	fs.Visit(func(flag *pflag.Flag) {
		switch flag.Name {
		case "path", "path-orig", baseSide, "output", "cache-dir", "strip-attr", "strip-field", "include-removed":
			return
		}
		switch flag.Value.Type() {
		case "stringArray":
			values, flagErr := fs.GetStringArray(flag.Name)
			assert.NoError(t, flagErr)
			for _, value := range values {
				d.renderFlags = append(d.renderFlags, "--"+flag.Name+"="+value)
			}
		case "stringSlice":
			value := strings.TrimSuffix(strings.TrimPrefix(flag.Value.String(), "["), "]")
			d.renderFlags = append(d.renderFlags, "--"+flag.Name+"="+value)
		default:
			d.renderFlags = append(d.renderFlags, "--"+flag.Name+"="+flag.Value.String())
		}
	})
	d.full = append(d.full, d.renderFlags...)
	if len(positional) != 0 {
		d.name = positional[0]
		switch cmd.Name() {
		case "ks":
			d.kind = manifest.KindKustomization
		case "hr":
			d.kind = manifest.KindHelmRelease
		}
	}
	d.attrs, _ = fs.GetStringArray("strip-attr")
	d.fields, _ = fs.GetStringArray("strip-field")
}

func (d *diffInvocation) compare(t *testing.T, original Result) error {
	t.Helper()

	if d.inputErr != nil {
		if d.matchesFailure(original) && emptyRejectedDiff(original.Stdout) {
			return nil
		}
		return fmt.Errorf("diff input could not be prepared (exit %d): %w\n%s",
			original.Code, d.inputErr, original.Stderr)
	}

	report := original
	if d.output != "json" {
		args := slices.Insert(slices.Clone(d.original), d.flagEnd,
			"--output=json", "--cache-dir="+testfixture.CopyCache(t, d.cache, ""))
		report = guardedCLI(t, args, d.config, d.cutoff)
	}
	snapshots := d.renderSnapshots(t)
	if d.step.Invoke.RejectionBuilds != [2]testfixture.BuildReport{} {
		return d.compareRejection(t, original, report, &snapshots.full)
	}
	if snapshots.absent[0] && snapshots.absent[1] && emptyRejectedDiff(report.Stdout) && d.matchesFailure(original) {
		return nil
	}
	var exitErr error
	if report.Code != original.Code {
		exitErr = fmt.Errorf("JSON diff exited %d, declared diff exited %d:\n%s",
			report.Code, original.Code, report.Stderr)
	}
	if d.images {
		return errors.Join(exitErr, d.compareImages(t, &snapshots.full, report, original.Stderr))
	}
	err := d.compareManifestDiff(t, &snapshots.full, report, original.Stderr)
	if err != nil {
		err = fmt.Errorf("diff comparison (%s -> %s): %w", d.paths[0], d.paths[1], err)
	}
	return errors.Join(exitErr, err)
}

type renderedSnapshots struct {
	full   [2]Result
	absent [2]bool
}

func (d *diffInvocation) renderSnapshots(t *testing.T) renderedSnapshots {
	t.Helper()
	var snapshots renderedSnapshots
	for side, path := range d.paths {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			snapshots.absent[side] = true
		} else {
			snapshots.full[side] = d.render(t, d.full, path, d.inputs[side])
			snapshots.absent[side] = missingNamedProducer(snapshots.full[side], d.kind, d.name)
		}
		if snapshots.absent[side] {
			snapshots.full[side] = Result{Stdout: "[]"}
		}
	}
	return snapshots
}

func (d *diffInvocation) compareManifestDiff(t *testing.T, full *[2]Result, report Result, stderr string) error {
	t.Helper()
	renders, reports, err := manifestSnapshots(full, report, d.step.Invoke.ProbeExits)
	if err != nil {
		return err
	}

	if slices.ContainsFunc(reports, func(group changeGroup) bool { return group.Cluster != "" }) {
		if labelErr := labelSingletons(renders[:], d.step.Invoke.ProbeClusters); labelErr != nil {
			return labelErr
		}
	}
	if d.ownerKind != "" {
		for _, groups := range renders {
			for i := range groups {
				groups[i].Payload = slices.DeleteFunc(groups[i].Payload, func(doc document) bool {
					// Applied entry declarations and post-render hooks have no producer labels.
					return renderedOwner(doc).Kind != d.ownerKind &&
						!slices.Contains(d.step.Invoke.ProbeUnlabelled, manifest.DocIdentity(doc))
				})
			}
		}
	}
	excludeOutOfScope(t, renders, d.step.Invoke.OutOfScope)
	retainLastShadowedDocument(stderr, renders)
	suppressed, err := d.suppressionEvidence(t, stderr, renders)
	if err != nil {
		return err
	}
	evidence := diffEvidence{
		suppressed: suppressed,
		moves:      d.producerEvidence(t, renders),
		generators: d.generatorWitness(t),
	}
	d.excludeBlockedProducers(t, &blockedSelection{stderr, full, renders, evidence.suppressed})
	return compareInventories(renders, reports, d, evidence)
}

func (d *diffInvocation) render(t *testing.T, command []string, path, inputs string) Result {
	t.Helper()
	args := append(slices.Clone(command), "--path="+path, "--path-orig=", "--base=", "--output=json")
	if d.step.Invoke.ProbeNamespaceIndependent {
		args = append(args, "--namespace=")
	}
	if root := d.step.Invoke.ProbeSourceRoot; root != "" {
		name, relative, ok := strings.Cut(root, "=")
		if !ok || name == "" || relative == "" {
			t.Fatalf("invalid full probe source root %q", root)
		}
		args = append(args, "--source-root="+name+"="+filepath.Join(path, relative))
	}
	if d.references == nil || inputs == "" {
		cache := testfixture.CopyCache(t, d.cache, "")
		return guardedCLI(t, append(args, "--cache-dir="+cache), d.config, d.cutoff)
	}
	args = append(args, "--cache-dir="+d.refCache)
	directory, err := os.Getwd()
	assert.NoError(t, err)
	environment := os.Environ()
	slices.Sort(environment)
	key := referenceKey{
		args: strings.Join(args, "\x00"), environment: strings.Join(environment, "\x00"),
		directory: directory, inputs: inputs, responses: d.responses,
	}
	if result, ok := d.references[key]; ok {
		return result
	}
	testfixture.CopyCache(t, d.cache, d.refCache)
	result := guardedCLI(t, args, d.config, d.cutoff)
	if result.Code == 0 {
		d.references[key] = result
	}
	return result
}

func (d *diffInvocation) matchesFailure(result Result) bool {
	return result.Code == 1 && *d.step.Invoke.Code == 1 && d.rejection.Code == result.Code &&
		d.rejection.Stdout == result.Stdout &&
		d.rejection.Stderr == result.Stderr
}

func emptyRejectedDiff(stdout string) bool {
	if strings.TrimSpace(stdout) == "" {
		return true
	}
	groups, err := reportedGroups(stdout)
	if err != nil || len(groups) > 1 {
		return false
	}
	if len(groups) == 0 {
		return true
	}
	group := &groups[0]
	return group.Cluster == "" && len(group.Changes) == 0 && len(group.Suppressed) == 0
}

func missingNamedProducer(result Result, kind, name string) bool {
	if name == "" || kind == "" || result.Code != 1 || strings.TrimSpace(result.Stdout) != "" {
		return false
	}
	expected := fmt.Sprintf("flate error: no %s named %q in --path", kind, name)
	for line := range strings.Lines(result.Stderr) {
		if strings.TrimSpace(line) == expected {
			return true
		}
	}
	return false
}

func (d *diffInvocation) compareRejection(t *testing.T, original, report Result, builds *[2]Result) error {
	t.Helper()
	inv := d.step.Invoke
	if !d.matchesFailure(original) || !d.matchesFailure(report) || report.Stdout != "" {
		return fmt.Errorf(
			"expected identical rejection in declared and JSON comparisons, got exit %d and %q: %s",
			report.Code,
			report.Stdout,
			report.Stderr,
		)
	}
	if inv.ProbeExits == [2]int{1, 1} && (d.name == "" || d.kind == "") {
		return errors.New("a rejection with both builds failing must select a named owner")
	}
	for side, full := range builds {
		want := inv.RejectionBuilds[side]
		if want == (testfixture.BuildReport{}) || full.Code != inv.ProbeExits[side] ||
			full.Stderr != want.Stderr || full.Stdout != want.Stdout {
			return fmt.Errorf(
				"snapshot %d: expected exit %d and streams %q, got exit %d, stdout %q and stderr %q",
				side,
				inv.ProbeExits[side],
				want,
				full.Code,
				full.Stdout,
				full.Stderr,
			)
		}
	}
	return nil
}
