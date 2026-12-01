package fluxgen

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

const (
	// CaseName identifies the single case in each generated scenario.
	CaseName   = "generated"
	repository = "repo"
	baseline   = "baseline"
	baseCommit = "base"
	headCommit = "head"
)

// Write materializes the shared fixture schema and its input files.
func (s *Spec) Write(tb testing.TB) string {
	tb.Helper()
	choices, err := json.Marshal(s)
	if err != nil {
		tb.Fatal(err)
	}
	files := make(map[string]string)
	schema := testfixture.Schema{
		Source:       testfixture.Provenance{Seed: &s.Seed, Choices: choices},
		Repositories: []testfixture.Repository{fixtureRepository(repository)},
	}
	comparison := s.writeHistory(files, &schema)
	schema.Cases = []testfixture.Case{{
		Name: CaseName, Description: fmt.Sprintf("Replay the generated layout for seed %d.", s.Seed),
		Cache: testfixture.ReplayCache{Repeat: "reset"},
		Steps: s.steps(comparison),
	}}
	if s.Mode == Dirty {
		schema.Cases[0].Setup = []testfixture.Operation{{Commit: baseCommit}}
	}
	data, err := json.Marshal(schema)
	if err != nil {
		tb.Fatal(err)
	}
	files["scenario.json"] = string(data) + "\n"
	return testutil.WriteTree(tb, files)
}

type comparisonInput struct {
	flag         string
	implicitBase string
	prepare      *testfixture.Operation
	restore      *testfixture.Operation
}

func (s *Spec) writeHistory(
	files map[string]string, schema *testfixture.Schema,
) comparisonInput {
	base, head := s.Files(Base), s.Files(Head)
	if s.Mode == Directories {
		schema.Repositories = append(schema.Repositories, fixtureRepository(baseline))
		copyFiles(files, baseline, base)
		copyFiles(files, repository, head)
		schema.Overlays = []testfixture.Overlay{writeOverlay(files, "restore", head, base)}
		return comparisonInput{
			flag:    "--path-orig=@@baseline@@/" + s.Entry,
			restore: &testfixture.Operation{Overlay: "restore"},
		}
	}
	copyFiles(files, repository, base)
	schema.Overlays = []testfixture.Overlay{writeOverlay(files, "edit", base, head)}
	schema.Commits = []testfixture.Commit{{
		Repository: repository, Name: baseCommit, Author: "Fixture", Email: "fixture@example.test",
		Time: "2025-01-01T00:00:00Z", Refs: []string{"refs/heads/main", "refs/remotes/origin/main"},
	}}
	restore := &testfixture.Operation{Commit: baseCommit}
	if s.Mode == Dirty {
		return comparisonInput{
			implicitBase: baseCommit,
			prepare:      &testfixture.Operation{Overlay: "edit"},
			restore:      restore,
		}
	}
	schema.Commits = append(schema.Commits, testfixture.Commit{
		Repository: repository, Name: headCommit, Author: "Fixture", Email: "fixture@example.test",
		Time: "2025-01-01T00:01:00Z", Parents: []string{baseCommit}, Overlay: "edit",
	})
	return comparisonInput{
		flag: "--base=@@commit:base@@", prepare: &testfixture.Operation{Commit: headCommit}, restore: restore,
	}
}

func fixtureRepository(name string) testfixture.Repository {
	return testfixture.Repository{
		Name: name, Directory: name, Remotes: []testfixture.Remote{{Name: "origin", URL: sourceURL}},
	}
}

func copyFiles(dst map[string]string, dir string, src map[string]string) {
	for name, body := range src {
		dst[path.Join(dir, name)] = body
	}
}

func writeOverlay(files map[string]string, name string, from, to map[string]string) testfixture.Overlay {
	overlay := testfixture.Overlay{Name: name}
	for p, body := range to {
		if original, exists := from[p]; !exists || original != body {
			overlay.Directory = "overlays/" + name
			files[path.Join(overlay.Directory, repository, p)] = body
		}
	}
	for _, p := range slices.Sorted(maps.Keys(from)) {
		if _, exists := to[p]; !exists {
			overlay.Operations = append(overlay.Operations, testfixture.Operation{Delete: path.Join(repository, p)})
		}
	}
	return overlay
}

func (s *Spec) steps(input comparisonInput) []testfixture.Step {
	invoke := func(id string, code int, argv ...string) testfixture.Step {
		argv = append(argv, "--path=@@repo@@/"+s.Entry, "--no-progress", "--concurrency=2", "--cache-dir=@@cache@@")
		return testfixture.Step{ID: id, Invoke: &testfixture.Invocation{
			Argv: argv, Expect: testfixture.Expectation{Code: &code},
		}}
	}
	headExit := s.Exits.ProbeExits[1]
	var steps []testfixture.Step
	if input.prepare != nil {
		steps = append(steps, testfixture.Step{ID: "prepare-head", Edit: input.prepare})
	}
	steps = append(steps,
		invoke("build", headExit, "build", "all", "-o", "json"),
		invoke("test", headExit, "test", "all"),
		invoke("diff", s.Exits.Diff, "diff", "all", "-o", "json"),
		invoke("images", s.Exits.Diff, "diff", "images", "--include-removed", "-o", "json"),
		testfixture.Step{ID: "restore-base", Edit: input.restore},
		invoke("noop", 0, "diff", "all", "-o", "json"),
	)
	for _, step := range steps {
		if step.Invoke == nil || step.Invoke.Argv[0] != "diff" {
			continue
		}
		step.Invoke.ImplicitBase = input.implicitBase
		if input.flag != "" {
			step.Invoke.Argv = append(step.Invoke.Argv, input.flag)
		}
		if step.ID != "noop" {
			step.Invoke.ProbeExits = s.Exits.ProbeExits
		}
	}
	return steps
}
