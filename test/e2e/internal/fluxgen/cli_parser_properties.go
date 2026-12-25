package fluxgen

import (
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/spf13/pflag"

	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const outsideCheckout = "input path %q is not inside a git working tree; provide a base input or a base revision with a git checkout"

const (
	unknownLogLevel uint64 = iota
	unknownCommand
	aggregateSelector
	unknownSelector
	unknownMissingKind
	emptySupply
	missingPath
	filePath
	emptyPath
	conflictingBaselines
	noCheckout
	parserFaultCount
)

// CLILayouts covers each rejection in a pair of binding and command contexts.
const CLILayouts = 2 * parserFaultCount

type rejectedCommand struct {
	args       []string
	env        map[string]string
	diagnostic string
	warnings   string
}

func (r *rejectedCommand) bind(flag, value string, environment bool) {
	if environment {
		r.env = map[string]string{optionKey(flag): value}
	} else {
		r.args = append(r.args, "--"+flag, value)
	}
}

func (c *cliChoice) syntaxRejection(seed uint64) rejectedCommand {
	const (
		unknownSubcommand uint64 = iota
		extraProducerName
		testOutputFlag
		forms
	)
	variant := seed / forms
	bad := "unrecognized-" + strconv.FormatUint(seed, 36)
	verbs := [...]string{buildVerb, getVerb, testVerb, diffVerb}
	verb := verbs[variant%uint64(len(verbs))]
	var r rejectedCommand
	switch seed % forms {
	case unknownSubcommand:
		r.args = []string{verb, bad}
		r.diagnostic = fmt.Sprintf("unknown command %q for %q", bad, "flate "+verb)
	case extraProducerName:
		targets := [...]string{c.Target, "hr"}
		r.args = []string{verb, targets[variant&1], c.Missing.Name, bad}
		r.diagnostic = "accepts at most 1 arg(s), received 2"
	case testOutputFlag:
		targets := [...]string{"", allTarget, c.Target, "hr"}
		r.args = []string{testVerb}
		if target := targets[variant%uint64(len(targets))]; target != "" {
			r.args = append(r.args, target)
		}
		r.args = append(r.args, pathFlag, path.Join(repoToken, c.Entry, bad), "-o", jsonFormat)
		r.diagnostic = "unknown shorthand flag: 'o' in -o"
	}
	return r
}

func (c *cliChoice) inputRejection(plan *testfixture.Generated, seed uint64) rejectedCommand {
	fault := seed % parserFaultCount
	env := seed/parserFaultCount&1 != 0
	bad := "unrecognized-" + strconv.FormatUint(seed, 36)
	entry := path.Join(repoToken, c.Entry)
	var r rejectedCommand
	switch fault {
	case unknownLogLevel:
		r.args = []string{buildVerb, c.Target}
		r.bind("log-level", bad, env)
		r.diagnostic = fmt.Sprintf("invalid --log-level %q: must be one of debug, info, warn, error", bad)
	case unknownCommand:
		if env {
			bad = "list"
		}
		r.args = []string{bad}
		r.diagnostic = fmt.Sprintf("unknown command %q for %q", bad, "flate")
		if env {
			r.diagnostic += "\n\nDid you mean this?\n\t" + testVerb + "\n"
		}
	case aggregateSelector:
		r.args = []string{getVerb, allTarget, "-l", cliRoleLabel + "=" + bad}
		r.diagnostic = "unknown shorthand flag: 'l' in -l"
	case unknownSelector:
		r.args = []string{getVerb, c.Target}
		r.bind("selector", bad, true)
		r.diagnostic = fmt.Sprintf("invalid FLATE_SELECTOR %q: %s must be formatted as key=value", bad, bad)
	case unknownMissingKind:
		r.args = []string{buildVerb, c.Target, pathFlag, entry}
		r.bind("allow-missing-kinds", bad, env)
		r.diagnostic = fmt.Sprintf("--allow-missing-kinds: unsupported kind %q", bad)
	case emptySupply:
		r.args = []string{buildVerb, c.Target}
		r.bind("supply", strings.Join([]string{entry, "", path.Join(entry, bad)}, string(os.PathListSeparator)), true)
		r.diagnostic = "FLATE_SUPPLY path 2 is empty"
	case missingPath, filePath:
		dir, message := path.Join(entry, bad), "does not exist"
		if fault == filePath {
			dir, message = path.Join(entry, kustFile), "is not a directory"
		}
		r.args = []string{buildVerb, c.Target, pathFlag, dir}
		r.diagnostic = fmt.Sprintf("--path %q %s", dir, message)
	case emptyPath:
		r.args = []string{buildVerb, c.Target, pathFlag, ""}
		r.diagnostic = "path is required"
	case conflictingBaselines:
		r.args = []string{diffVerb, allTarget, baseFlag, plumbing.HEAD.String(), "-P", entry}
		r.diagnostic = "--path-orig and --base are mutually exclusive"
	case noCheckout:
		plan.Files[path.Join(inputsDir, kustFile)] = kustResources(nil)
		r.args = []string{diffVerb, c.Target, pathFlag, inputsToken}
		r.diagnostic = fmt.Sprintf(outsideCheckout, inputsToken)
	}
	return r
}

func (r *cliRun) rejectInputs(seed uint64) {
	choices := &r.command
	r.reject(
		choices.missing(seed),
		choices.syntaxRejection(seed),
		choices.inputRejection(r.plan, seed),
		choices.rejectedOutput(seed),
		choices.invalidBinding(seed),
	)
	if seed%CLILayouts != noCheckout {
		return
	}
	missing := path.Join(inputsToken, choices.Missing.Name)
	r.reject(
		rejectedCommand{
			args:       []string{diffVerb, allTarget, pathFlag, inputsToken, baseFlag, plumbing.HEAD.String()},
			diagnostic: fmt.Sprintf(outsideCheckout, inputsToken),
		},
		rejectedCommand{
			args:       []string{diffVerb, allTarget, pathFlag, missing, baseFlag, plumbing.HEAD.String()},
			diagnostic: fmt.Sprintf(outsideCheckout, missing),
		},
		rejectedCommand{
			args: []string{diffVerb, allTarget, pathFlag, inputsToken, "--path-orig", missing},
			diagnostic: fmt.Sprintf(
				"input path %q: admit directory %[1]q: stat %[1]s: no such file or directory",
				missing,
			),
		},
	)
}

func (c *cliChoice) rejectedOutput(seed uint64) rejectedCommand {
	const inventory = "table, yaml, json, name"
	commands := [...]struct{ verb, target, formats string }{
		{buildVerb, c.Target, "yaml, json"},
		{getVerb, allTarget, inventory},
		{getVerb, imagesTarget, inventory},
		{diffVerb, allTarget, "human, github, diff, html, brief, gitlab, gitea, json"},
		{diffVerb, imagesTarget, "name, yaml, json"},
	}
	command := commands[seed%uint64(len(commands))]
	value := "unrecognized-" + strconv.FormatUint(seed, 36)
	if command.verb == buildVerb {
		value = cliNameKey
	}
	if command.verb == getVerb {
		value = diffVerb
	}
	r := rejectedCommand{args: []string{command.verb, command.target}}
	if seed/uint64(len(commands))&1 != 0 {
		r.bind("output", value, true)
		r.diagnostic = fmt.Sprintf("invalid FLATE_OUTPUT %q: must be one of: %s", value, command.formats)
	} else {
		r.args = append(r.args, "-o", value)
		r.diagnostic = fmt.Sprintf(
			"invalid argument %q for \"-o, --output\" flag: must be one of: %s",
			value,
			command.formats,
		)
	}
	return r
}

func (c *cliChoice) missing(seed uint64) rejectedCommand {
	cmd := *c
	verbs := [...]string{testVerb, buildVerb, getVerb, diffVerb}
	verb := verbs[seed%uint64(len(verbs))]
	kind := manifest.KindKustomization
	if seed/uint64(len(verbs))&1 != 0 {
		cmd.Target = "hr"
		kind = manifest.KindHelmRelease
	}
	r := rejectedCommand{
		args:       cmd.step(verb, c.Missing).Invoke.Argv,
		diagnostic: fmt.Sprintf("no %s named %q in --path", kind, c.Missing.Name),
	}
	if verb == diffVerb {
		r.args = append(r.args, baseFlag, plumbing.HEAD.String())
		r.diagnostic += " or --path-orig"
		r.warnings = warningNotice(unchangedWarnings()...)
	}
	return r
}

func (r *cliRun) usage(seed uint64) {
	const label = "usage"
	verbs := [...]string{buildVerb, getVerb, testVerb, diffVerb}
	targets := [...]string{"", allTarget, r.command.Target, "hr"}
	versions := [...]string{"--version", "-v"}
	extra := [...][]string{{getVerb, imagesTarget}, {diffVerb, imagesTarget}, {cacheVerb}, {cacheVerb, "gc"}}
	groups := uint64(len(verbs) * len(targets))
	forms := groups + uint64(len(extra))
	choice := seed % (forms + uint64(len(versions)))
	inv := new(testfixture.Invocation)
	var want CLIProperty
	if choice >= forms {
		if choice == forms {
			root := &testfixture.Invocation{Argv: []string{"--help"}}
			r.invoke(testfixture.Step{ID: label, Invoke: root}, &CLIProperty{Help: []string{}})
		}
		inv.Argv = []string{versions[choice-forms]}
		r.invoke(testfixture.Step{ID: label, Invoke: inv}, &CLIProperty{Stdout: new("flate version dev\n")})
		return
	}
	if choice >= groups {
		want.Help = extra[choice-groups]
	} else {
		want.Help = []string{verbs[choice%uint64(len(verbs))]}
		if target := targets[choice/uint64(len(verbs))]; target != "" {
			want.Help = append(want.Help, target)
		}
	}
	if want.Help[0] == diffVerb {
		inv.Argv = append([]string{"help"}, want.Help...)
	} else {
		inv.Argv = append(inv.Argv, want.Help...)
		inv.Argv = append(inv.Argv, "--help")
	}
	r.invoke(testfixture.Step{ID: label, Invoke: inv}, &want)
}

func (r *cliRun) reject(failures ...rejectedCommand) {
	for _, failure := range failures {
		inv := &testfixture.Invocation{
			Argv: failure.args,
			Env:  failure.env,
		}
		r.invoke(
			testfixture.Step{ID: "rejection", Invoke: inv},
			&CLIProperty{
				Code:   1,
				Stdout: new(""),
				Stderr: "flate error: " + failure.diagnostic + "\n" + failure.warnings,
			},
		)
	}
}

func retiredBindings() []string {
	return []string{
		"substitute",
		"no-hooks",
		"show-only",
		"force-generic-provider",
		"is-upgrade",
		"allow-missing-secrets",
		"allow-missing-crds",
		"stream",
		"skip-crds",
		"skip-secrets",
		"only-crds",
		"krmignore",
		"skip-schema-validation",
		"source-retry-attempts",
		"source-retry-min-wait",
		"source-retry-max-wait",
		"source-retry-jitter",
		"helm-template-cache-mb",
		"helm-render-cache-mb",
		"kustomize-render-cache-mb",
	}
}

func retiredOptions(verb string) []string {
	// Profiling is still controlled by its environment variables.
	names := append(retiredBindings(), "profile", "profile-out")
	if verb != buildVerb {
		names = append(names, onlyKindsFlag)
	}
	return names
}

func (r *cliRun) retiredFlags(seed uint64) {
	for _, verb := range [...]string{buildVerb, getVerb, testVerb, diffVerb} {
		for i, name := range retiredOptions(verb) {
			if uint64(i)%CLILayouts != seed%CLILayouts {
				continue
			}
			option := "--" + name
			r.reject(rejectedCommand{args: []string{verb, allTarget, option}, diagnostic: "unknown flag: " + option})
		}
	}
	if seed%CLILayouts == 0 {
		r.reject(
			rejectedCommand{
				args:       []string{buildVerb, allTarget, "-s", r.command.Entry},
				diagnostic: "unknown shorthand flag: 's' in -s",
			},
		)
	}
}

// ValidateHelp checks group structure and omissions independently of Cobra's usage template.
func (p *CLIProperty) ValidateHelp(output string) error {
	if len(p.Help) <= 1 && !strings.Contains(output, "\nAvailable Commands:\n") {
		return fmt.Errorf("missing command list for flate %s", strings.Join(p.Help, " "))
	}
	if len(p.Help) == 0 {
		return nil
	}
	if len(p.Help) > 1 && p.Help[1] == allTarget {
		for _, flag := range []string{supplyFlag, "--allow-missing-kinds", strictSubstitutions} {
			if !strings.Contains(output, flag) || !strings.Contains(output, optionKey(flag)) {
				return fmt.Errorf("help for %v must pair %s and %s", p.Help, flag, optionKey(flag))
			}
		}
	}
	for _, name := range retiredOptions(p.Help[0]) {
		if strings.Contains(output, "--"+name) || strings.Contains(output, optionKey(name)) {
			return fmt.Errorf("help for %v advertises removed option %q", p.Help, name)
		}
	}
	return nil
}

func (c *cliChoice) invalidBinding(seed uint64) rejectedCommand {
	names := [...]string{
		"allow-missing-kinds",
		"concurrency",
		"disable-chart-digest-tracking",
		"enable-dns",
		"git-depth",
		"no-progress",
		onlyKindsFlag,
		"restrict-egress",
		skipKindsFlag,
		"strict-substitutions",
		"include-removed",
		"dry-run",
		cacheAgeFlag,
	}
	name := names[seed%uint64(len(names))]
	bad := "invalid-" + strconv.FormatUint(seed, 36)
	var flags pflag.FlagSet
	switch name {
	case "allow-missing-kinds", onlyKindsFlag, skipKindsFlag:
		flags.StringSlice(name, nil, "")
		bad += ",\""
	case "concurrency", "git-depth":
		flags.Int(name, 0, "")
	case cacheAgeFlag:
		flags.Duration(name, 0, "")
	default:
		flags.Bool(name, false, "")
	}
	r := rejectedCommand{args: []string{buildVerb, c.Target}}
	switch name {
	case "include-removed":
		r.args = []string{diffVerb, imagesTarget}
	case "dry-run", cacheAgeFlag:
		step, _ := (cacheSweep{Directory: cacheToken, Binding: fromArgument}).command()
		r.args = step.Invoke.Argv
	}
	r.bind(name, bad, true)
	reason := flags.Lookup(name).Value.Set(bad)
	r.diagnostic = fmt.Sprintf("invalid %s %q: %v", optionKey(name), bad, reason)
	return r
}
