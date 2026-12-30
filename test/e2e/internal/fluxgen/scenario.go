package fluxgen

import (
	"encoding/json"
	"fmt"
	"path"
	"testing"

	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	repository         = "repo"
	baseline           = "baseline"
	baselineToken      = "@@baseline@@"
	baseCommit         = "base"
	headCommit         = "head"
	fixtureEmail       = "fixture@example.test"
	fixtureAuthor      = "fixture"
	fixtureDisplayName = "Fixture"
	fixtureEpoch       = "2000-01-01T00:00:00Z"
	remoteName         = git.DefaultRemoteName
	buildVerb          = "build"
	diffVerb           = "diff"
	yamlFormat         = "yaml"
	concurrencyFlag    = "--concurrency"
	baseFlag           = "--base"
	cacheDirFlag       = "--cache-dir"
	cacheToken         = "@@cache@@"
	inputsDir          = "inputs"
	inputsToken        = "@@inputs@@"
	supplyFlag         = "--supply"
	pathFlag           = "--path"
	noProgressFlag     = "--no-progress"
	flagTrue           = "true"
	testVerb           = "test"
	appName            = "app"
	getVerb            = "get"
	allTarget          = "all"
	imagesTarget       = "images"
	jsonFormat         = "json"
	repoToken          = "@@repo@@"
	sideOrig           = "orig"
	sideCurrent        = "current"
	origSnapshot       = sideOrig + " snapshot: "
	currentSnapshot    = sideCurrent + " snapshot: "
	sideBoth           = "both"
	schemaObject       = "object"
)

// Write keeps raw files outside the serialized choices.
func (s *Spec) Write(tb testing.TB) *testfixture.Generated {
	tb.Helper()
	plan := s.preparePlan(tb)
	choices, err := json.Marshal(s)
	if err != nil {
		tb.Fatal(err)
	}
	schema := &plan.Schema
	schema.Source = testfixture.Provenance{Seed: new(s.Seed), Choices: choices}
	comparison := writeComparison(plan, s.Mode, s.Entry, s.Files)
	schema.Case = testfixture.Case{
		Steps: s.steps(comparison),
	}
	if s.Mode == Dirty {
		schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
	}
	s.supplyInputs(plan)
	return plan
}

func (s *Spec) preparePlan(tb testing.TB) *testfixture.Generated {
	tb.Helper()
	plan := generatedRepository(s.Seed, repositorySource(s.Seed))
	for _, p := range s.Placements {
		if p.Chart != nil {
			p.Chart.serve(tb, plan, s.Owners[p.Subject].Namespace)
		}
	}
	return plan
}

func (s *Spec) supplyInputs(plan *testfixture.Generated) {
	var args []string
	for _, p := range s.Placements {
		if p.Chart != nil && p.Chart.Digest != "" {
			args = append(args, "--registry-config", syncRegistryConfig)
		}
		if p.Chart != nil && p.Chart.Source.Kind == manifest.KindExternalArtifact {
			// The generated archive's digest belongs to the cache, outside the fixture's model.
			args = append(args, "--disable-chart-digest-tracking")
		}
		if p.Providers == nil || !p.Providers.Supplied {
			continue
		}
		plan.Schema.Inputs = inputsDir
		inputFile := p.Providers.Secondary + ".yaml"
		plan.Files[path.Join(inputsDir, inputFile)] = manifesttest.Manifests(
			p.Providers.secondaryProvider(s.Owners[p.Subject].Namespace),
		)
		args = append(args, supplyFlag, "@@inputs@@/"+inputFile)
	}
	for _, step := range plan.Schema.Case.Steps {
		if step.Invoke != nil {
			step.Invoke.Argv = append(step.Invoke.Argv, args...)
		}
	}
}

type comparisonInput struct {
	flag         string
	implicitBase string
	prepare      *testfixture.Operation
	restore      *testfixture.Operation
}

func writeComparison(
	plan *testfixture.Generated, mode Mode, entry string, tree func(Side) map[string]string,
) comparisonInput {
	files, schema := plan.Files, &plan.Schema
	base, head := tree(Base), tree(Head)
	if mode == Directories {
		comparison := directoryComparison(plan, entry, base, head)
		schema.Overlays = append(schema.Overlays, writeOverlay(files, "restore", head, base))
		comparison.restore = &testfixture.Operation{Overlay: "restore"}
		return comparison
	}
	copyFiles(files, repository, base)
	schema.Overlays = append(schema.Overlays, writeOverlay(files, "edit", base, head))
	first := syncCommit(baseCommit, "", "", 0)
	first.Refs = append(first.Refs, plumbing.NewRemoteReferenceName(remoteName, plumbing.Main.Short()).String())
	schema.Commits = append(schema.Commits, first)
	restore := &testfixture.Operation{Commit: baseCommit}
	if mode == Dirty {
		return comparisonInput{
			implicitBase: baseCommit,
			prepare:      &testfixture.Operation{Overlay: "edit"},
			restore:      restore,
		}
	}
	schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, "edit", 1))
	return comparisonInput{
		flag: "--base=@@commit:base@@", prepare: &testfixture.Operation{Commit: headCommit}, restore: restore,
	}
}

func directoryComparison(plan *testfixture.Generated, entry string, base, head map[string]string) comparisonInput {
	plan.Schema.Repositories = append(plan.Schema.Repositories,
		testfixture.Repository{Name: baseline, Directory: baseline, Remotes: plan.Schema.Repositories[0].Remotes})
	copyFiles(plan.Files, baseline, base)
	copyFiles(plan.Files, repository, head)
	return comparisonInput{flag: "--path-orig=" + baselineToken + "/" + entry}
}

func fixtureRepository(source manifest.NamedResource) testfixture.Repository {
	return testfixture.Repository{
		Name:      repository,
		Directory: repository,
		Remotes:   []testfixture.Remote{{Name: remoteName, URL: localGitRepository(source).Spec.URL}},
	}
}

func copyFiles(dst map[string]string, dir string, src map[string]string) {
	for name, body := range src {
		dst[path.Join(dir, name)] = body
	}
}

func writeOverlay(files map[string]string, name string, from, to map[string]string) testfixture.Overlay {
	overlay := testfixture.Overlay{Name: name}
	for _, p := range changedFiles(from, to) {
		if body, exists := to[p]; exists {
			overlay.Directory = "overlays/" + name
			files[path.Join(overlay.Directory, repository, p)] = body
		} else {
			overlay.Operations = append(overlay.Operations, testfixture.Operation{Delete: path.Join(repository, p)})
		}
	}
	return overlay
}

func (s *Spec) steps(input comparisonInput) []testfixture.Step {
	all := cliChoice{Target: allTarget, Entry: s.Entry, Format: jsonFormat, cachePath: cacheToken}
	compare := func(id string, cmd *cliChoice, exits Exits, reset bool) testfixture.Step {
		step := cmd.diff(input, cmd.Format)
		step.ID = id
		*step.Invoke.Code = exits.Diff
		step.Invoke.ProbeExits = exits.ProbeExits
		step.Invoke.Cache.Reset = reset
		return step
	}

	var steps []testfixture.Step
	if input.prepare != nil {
		steps = append(steps, testfixture.Step{ID: "prepare-head", Edit: input.prepare})
	}
	build, test := all.build(), all.step(testVerb, all.Scope)
	*build.Invoke.Code, *test.Invoke.Code = s.Exits.ProbeExits[1], s.Exits.ProbeExits[1]
	images := all
	images.Target = imagesTarget
	removed := compare(imagesTarget, &images, s.Exits, false)
	removed.Invoke.Argv = append(removed.Invoke.Argv, "--include-removed")
	steps = append(steps, build, test, compare(diffVerb, &all, s.Exits, true), removed)
	if len(s.Placements) != 0 && s.Placements[0].Providers != nil {
		consumer := s.Owners[s.Placements[0].Subject]
		command := cliChoice{
			Entry:  s.Entry,
			Target: "ks",
			Scope:  cliScope{Name: consumer.Name},
			Format: s.Placements[0].Providers.Format,
			Only:   cliListOption{Argument: new("ConfigMap")},
		}
		selected := command.build()
		selected.ID = s.Placements[0].Providers.Consumer
		steps = append(steps, selected)
	}
	if s.Tier == Pair {
		owner := &s.Owners[s.Edit.Owner]
		scoped := all
		scoped.Target = "ks"
		scoped.Scope = cliScope{Name: owner.Name, Namespace: owner.Namespace}
		steps = append(steps, compare("scoped", &scoped, s.scopedExits(s.Edit.Owner), false))
	}
	return append(steps,
		testfixture.Step{ID: "restore-base", Edit: input.restore},
		compare("noop", &all, Exits{}, true),
	)
}

func (s *Spec) scopedExits(owner int) Exits {
	if s.Edit.MissingInput {
		placement := s.Placements[0]
		if owner == placement.Subject || owner == placement.Peer {
			return s.Exits
		}
	}
	return Exits{}
}

func syncCommit(name, parent, overlay string, minute int) testfixture.Commit {
	c := testfixture.Commit{
		Repository: repository, Name: name, Author: fixtureDisplayName, Email: fixtureEmail, Overlay: overlay,
		Time: fmt.Sprintf("2000-01-01T00:%02d:00Z", minute),
	}
	if parent == "" {
		c.Refs = []string{plumbing.Main.String()}
	} else {
		c.Parents = []string{parent}
	}
	return c
}

func syncCase(steps ...testfixture.Step) testfixture.Case {
	return testfixture.Case{
		Setup: []testfixture.Operation{{Commit: baseCommit}},
		Steps: steps,
	}
}

func overlayStep(id, overlay string) testfixture.Step {
	return testfixture.Step{ID: id, Edit: &testfixture.Operation{Overlay: overlay}}
}

func generatedRepository(seed uint64, source manifest.NamedResource) *testfixture.Generated {
	plan := &testfixture.Generated{Files: make(map[string]string)}
	plan.Schema.Source.Seed = new(seed)
	plan.Schema.Repositories = []testfixture.Repository{fixtureRepository(source)}
	return plan
}

func generatedCheckout(seed uint64, source manifest.NamedResource) *testfixture.Generated {
	plan := generatedRepository(seed, source)
	plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	return plan
}
