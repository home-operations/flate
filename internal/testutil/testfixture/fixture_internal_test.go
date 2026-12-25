package testfixture

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/transport"
	filetransport "github.com/go-git/go-git/v6/plumbing/transport/file"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func fixtureSource() *Generated {
	s := Schema{
		Source: Provenance{Seed: new(uint64), Choices: json.RawMessage("{}")},
		Repositories: []Repository{
			{Name: "repo", Directory: "repo", Remotes: []Remote{{Name: "origin", URL: "https://fixture.invalid/repo"}}},
			{Name: "baseline", Directory: "baseline"},
		},
		Inputs: "inputs",
		Commits: []Commit{
			{
				Repository: "repo",
				Name:       "base",
				Author:     "fixture",
				Email:      "fixture@example.test",
				Time:       "2000-01-01T00:00:00Z",
				Refs:       []string{"refs/heads/base"},
			},
			{
				Repository: "repo",
				Name:       "head",
				Overlay:    "after",
				Parents:    []string{"base"},
				Author:     "fixture",
				Email:      "fixture@example.test",
				Time:       "2000-01-02T00:00:00Z",
			},
			{
				Repository: "baseline",
				Name:       "baseline",
				Author:     "fixture",
				Email:      "fixture@example.test",
				Time:       "2000-01-01T00:00:00Z",
			},
		},
		Overlays: []Overlay{{Name: "after", Directory: "overlays/after"}},
		Case: Case{
			Setup: []Operation{{Commit: "base"}},
			Steps: []Step{
				{ID: "edit", Edit: &Operation{Overlay: "after"}},
				{
					ID: "invoke",
					Invoke: &Invocation{
						Argv: []string{"build"},
						Code: new(0),
					},
				},
			},
		},
	}
	return &Generated{Schema: s, Files: map[string]string{
		"repo/value":                "before",
		"baseline/value":            "independent",
		"inputs/supplied":           "input",
		"overlays/after/repo/value": "after",
	}}
}

func TestFixture_SequenceReplay(t *testing.T) {
	t.Parallel()
	scenario := PrepareGenerated(t, fixtureSource())
	f := scenario.Materialize(t)
	other := scenario.Materialize(t)
	assert.FatalIf(t, f.prepared == nil || f.prepared != other.prepared, "cases must share one prepared history tree")
	root, inputs := f.Repo, f.Inputs
	hashes := f.Resolve(t, "@@commit:base@@ @@commit:head@@", "")
	f.Edit(t, f.Plan.Steps[0])
	for range 2 {
		f.StartReplay(t)
		data, err := os.ReadFile(filepath.Join(f.Repo, "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(data), "before")
		f.Edit(t, f.Plan.Steps[0])
		otherValue, err := os.ReadFile(filepath.Join(other.Repo, "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(otherValue), "before")
		for range 2 {
			data, err = os.ReadFile(filepath.Join(f.Repo, "value"))
			assert.NoError(t, err)
			assert.Equal(t, string(data), "after")
		}
		assert.Equal(t, f.Repo, root)
		assert.Equal(t, f.Inputs, inputs)
		assert.Equal(t, f.Resolve(t, "@@commit:base@@ @@commit:head@@", ""), hashes)
		after := filepath.Join(f.dir, "overlays", "after", "repo", "value")
		assert.Equal(t, f.origins[filepath.Join(root, "value")], after)
		assert.Equal(t, other.origins[filepath.Join(other.Repo, "value")], filepath.Join(f.dir, "repo", "value"))
		data, err = os.ReadFile(filepath.Join(f.root, "baseline", "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(data), "independent")
		repo, err := git.PlainOpen(f.Repo)
		assert.NoError(t, err)
		head, err := repo.Head()
		assert.NoError(t, err)
		assert.Equal(t, head.Hash().String(), f.Resolve(t, "@@commit:base@@", ""))
		remote, err := repo.Remote("origin")
		assert.NoError(t, err)
		assert.Equal(t, remote.Config().URLs[0], "https://fixture.invalid/repo")
	}
	other.Edit(t, other.Plan.Steps[0])
	other.Restore(t)
	body, err := os.ReadFile(filepath.Join(other.Repo, "value"))
	assert.NoError(t, err)
	assert.Equal(t, string(body), "before")
	assert.Equal(t, other.Resolve(t, "@@commit:base@@ @@commit:head@@", ""), hashes)
	assert.Equal(t, f.Resolve(t, "${VAR} {{ .Values.value }}", ""), "${VAR} {{ .Values.value }}")
}

func TestFixture_CommitTokens(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{"inherited", false},
		{"replaced", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := fixtureSource()
			s := &plan.Schema
			plan.Files["repo/token"] = "parent: SENTINEL"
			plan.Files["baseline/token"] = "BASELINE"
			if tc.replace {
				plan.Files["overlays/after/repo/token"] = "child: SENTINEL"
			}
			s.Tokens = []Token{
				{File: "repo/token", Sentinel: "SENTINEL", Value: "@@repo@@"},
				{File: "baseline/token", Sentinel: "BASELINE", Value: "independent"},
			}

			scenario := PrepareGenerated(t, plan)
			for _, f := range []*Fixture{scenario.Materialize(t), scenario.Materialize(t)} {
				prefix := "parent: "
				if tc.replace {
					prefix = "child: "
				}
				for range 2 {
					f.StartReplay(t)
					for _, proof := range []struct{ name, want string }{
						{"base", "parent: " + f.Repo},
						{"head", prefix + f.Repo},
						{"baseline", "independent"},
					} {
						c := f.namedCommit(proof.name)
						obj, commitErr := f.repositories[c.Repository].CommitObject(f.commits[proof.name])
						assert.NoError(t, commitErr)
						file, fileErr := obj.File("token")
						assert.NoError(t, fileErr)
						got, readErr := file.Contents()
						assert.NoError(t, readErr)
						assert.Equal(t, got, proof.want)
					}
				}
			}
		})
	}
}

func TestFixture_CaseLocalRemote(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	s := &plan.Schema
	s.Repositories[0].Remotes[0].URL = "file://@@baseline@@"

	scenario := PrepareGenerated(t, plan)
	cases := []*Fixture{scenario.Materialize(t), scenario.Materialize(t)}
	for i, f := range cases {
		for range 2 {
			f.StartReplay(t)
			want := "file://" + filepath.Join(f.root, "baseline")
			remote, err := f.repositories["repo"].Remote("origin")
			assert.NoError(t, err)
			assert.Diff(t, remote.Config().URLs, []string{want})
			endpoint, err := transport.ParseURL(want)
			assert.NoError(t, err)
			got, err := f.Load(endpoint)
			assert.NoError(t, err)
			assert.Equal(t, got.(borrowedStorage).Storer == f.repositories["repo"].Storer, true)
			_, err = cases[1-i].Load(endpoint)
			assert.Equal(t, errors.Is(err, transport.ErrRepositoryNotFound), true)
		}
	}
}

func TestFixture_CacheOwnership(t *testing.T) {
	t.Parallel()
	for _, repeat := range []string{"reset", "reuse"} {
		t.Run(repeat, func(t *testing.T) {
			t.Parallel()
			plan := fixtureSource()
			plan.Schema.Case.ReuseCache = repeat == "reuse"
			standalone := Scenario{schema: &plan.Schema, dir: testutil.WriteTree(t, plan.Files)}
			f := standalone.Materialize(t)
			shareable := len(f.schema.Commits) > 0 && f.schema.canShareHistory()
			assert.FatalIf(t, !shareable, "fixture history must be shareable")
			assert.FatalIf(t, f.prepared != nil, "standalone fixture allocated a prepared history tree")
			inv := f.Plan.Steps[1].Invoke
			repository := f.repositories["repo"]
			cache := f.Cache(t, inv)
			testutil.WriteFile(t, cache, "marker", "preparation")
			testutil.WriteFile(t, f.Home, "marker", "preparation")
			f.StartReplay(t)
			assert.Equal(t, f.repositories["repo"] == repository, true)
			for _, dir := range []string{cache, f.Home} {
				_, err := os.Stat(filepath.Join(dir, "marker"))
				assert.Equal(t, os.IsNotExist(err), true)
			}
			assert.Equal(t, f.Cache(t, inv), cache)
			testutil.WriteFile(t, cache, "marker", "warm")
			testutil.WriteFile(t, f.Home, "marker", "os cache")
			isolated := *inv
			isolated.Cache = cacheSelection{Name: "cold", Reset: true}
			cold := f.Cache(t, &isolated)
			testutil.WriteFile(t, cold, "marker", "cold")
			assert.Equal(t, f.Cache(t, inv), cache)
			f.Cache(t, &isolated)
			_, err := os.Stat(filepath.Join(cold, "marker"))
			assert.Equal(t, os.IsNotExist(err), true)
			_, err = os.Stat(filepath.Join(cache, "marker"))
			assert.NoError(t, err)
			f.StartReplay(t)
			assert.Equal(t, f.repositories["repo"] == repository, false)
			for _, dir := range []string{cache, f.Home} {
				_, err := os.Stat(filepath.Join(dir, "marker"))
				assert.Equal(t, os.IsNotExist(err), repeat == "reset")
			}
		})
	}
}

func TestFixture_GitFaultsAndFileOperations(t *testing.T) {
	t.Parallel()
	scenario := PrepareGenerated(t, fixtureSource())
	f := scenario.Materialize(t)
	other := scenario.Materialize(t)
	f.apply(t, &Operation{Rename: &Rename{From: "repo/value", To: "repo/renamed"}})
	f.apply(t, &Operation{Chmod: &Mode{Path: "repo/renamed", Mode: 0o755}})
	info, err := os.Stat(filepath.Join(f.Repo, "renamed"))
	assert.NoError(t, err)
	assert.Equal(t, info.Mode().Perm(), os.FileMode(0o755))
	wt, err := f.repositories["repo"].Worktree()
	assert.NoError(t, err)
	assert.NoError(t, wt.AddWithOptions(&git.AddOptions{All: true}))
	otherIndex, err := other.repositories["repo"].Storer.Index()
	assert.NoError(t, err)
	_, err = otherIndex.Entry("value")
	assert.NoError(t, err)
	_, err = otherIndex.Entry("renamed")
	assert.Equal(t, err != nil, true)
	f.apply(t, &Operation{Delete: "repo/renamed"})
	_, err = os.Stat(filepath.Join(f.Repo, "renamed"))
	assert.Equal(t, os.IsNotExist(err), true)
	f.apply(t, &Operation{Shallow: "head"})
	shallow, err := f.repositories["repo"].Storer.Shallow()
	assert.NoError(t, err)
	assert.Diff(t, shallow, []plumbing.Hash{f.commits["head"]})
	f.apply(t, &Operation{Ref: &Reference{Repository: "repo", Name: "refs/heads/custom", Commit: "head"}})
	ref, err := f.repositories["repo"].Reference("refs/heads/custom", true)
	assert.NoError(t, err)
	assert.Equal(t, ref.Hash(), f.commits["head"])
	f.apply(t, &Operation{MissingBlob: &Blob{Commit: "head", Path: "value"}})
	commit, err := f.repositories["repo"].CommitObject(f.commits["head"])
	assert.NoError(t, err)
	tree, err := commit.Tree()
	assert.NoError(t, err)
	entry, err := tree.FindEntry("value")
	assert.NoError(t, err)
	_, err = f.repositories["repo"].BlobObject(entry.Hash)
	assert.Equal(t, errors.Is(err, plumbing.ErrObjectNotFound), true)
	_, err = other.repositories["repo"].BlobObject(entry.Hash)
	assert.NoError(t, err)
	_, err = other.repositories["repo"].Reference("refs/heads/custom", true)
	assert.Equal(t, errors.Is(err, plumbing.ErrReferenceNotFound), true)
	otherShallow, err := other.repositories["repo"].Storer.Shallow()
	assert.NoError(t, err)
	assert.Equal(t, len(otherShallow), 0)
	f.Restore(t)
	_, err = f.repositories["repo"].BlobObject(entry.Hash)
	assert.NoError(t, err)
	_, err = f.repositories["repo"].Reference("refs/heads/custom", true)
	assert.Equal(t, errors.Is(err, plumbing.ErrReferenceNotFound), true)
	shallow, err = f.repositories["repo"].Storer.Shallow()
	assert.NoError(t, err)
	assert.Equal(t, len(shallow), 0)
	_, err = f.repositories["baseline"].CommitObject(f.commits["head"])
	assert.Equal(t, err != nil, true)

	t.Run("commit permissions", func(t *testing.T) {
		t.Parallel()
		plan := fixtureSource()
		s := &plan.Schema
		s.Overlays[0].Operations = []Operation{{Chmod: &Mode{Path: "repo/value", Mode: 0o640}}}
		s.Case.Setup = nil

		scenario := PrepareGenerated(t, plan)
		assert.Equal(t, scenario.prepared == nil, true)
		f := scenario.Materialize(t)
		other := scenario.Materialize(t)
		for range 2 {
			f.StartReplay(t)
			for _, fixture := range []*Fixture{f, other} {
				info, err := os.Stat(filepath.Join(fixture.Repo, "value"))
				assert.NoError(t, err)
				assert.Equal(t, info.Mode().Perm(), os.FileMode(0o640))
			}
			f.Edit(t, Step{Edit: &Operation{Chmod: &Mode{Path: "repo/value", Mode: 0o600}}})
		}
	})
}

func TestScenario_RejectsInvalidDeclarations(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"unknown seed", "invalid choices", "unknown overlay", "unknown edit commit", "overlay and commit", "escape",
		"duplicate id", "both operations", "missing exit code",
		"submodule escape",
		"submodule commit", "submodule overlay",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := fixtureSource()
			s := &plan.Schema
			var diagnostic string
			inv := s.Case.Steps[1].Invoke
			switch name {
			case "unknown seed":
				s.Source.Seed = nil
			case "invalid choices":
				s.Source.Choices = nil
			case "unknown overlay":
				s.Case.Steps[0].Edit.Overlay = "missing"
			case "unknown edit commit":
				s.Case.Steps[0].Edit = &Operation{Commit: "missing"}
				diagnostic = "edit edit: unknown commit \"missing\""
			case "overlay and commit":
				s.Case.Steps[0].Edit.Commit = "head"
				diagnostic = "edit edit: setup operation requires exactly one action"
			case "escape":
				s.Case.Setup = []Operation{{Delete: "../outside"}}
			case "duplicate id":
				s.Case.Steps[1].ID = "edit"
			case "both operations":
				s.Case.Steps[1].Edit = &Operation{Overlay: "after"}
			case "missing exit code":
				inv.Code = nil
				diagnostic = "invocation requires argv and an exit code"
			case "submodule escape":
				s.Case.Setup = []Operation{{Submodule: &Blob{Commit: "base", Path: "../module"}}}
			case "submodule commit":
				s.Case.Setup = []Operation{{Submodule: &Blob{Commit: "missing", Path: "module"}}}
			case "submodule overlay":
				s.Overlays[0].Operations = []Operation{{Submodule: &Blob{Commit: "base", Path: "module"}}}
			}
			err := plan.validate()
			if err == nil {
				t.Fatal("invalid scenario accepted")
			}
			if diagnostic != "" {
				assert.Equal(t, err.Error(), diagnostic)
			}
		})
	}
}

func TestPrepareGenerated_Invocations(t *testing.T) {
	t.Parallel()
	argv, exit := []string{"build"}, new(int)
	for _, tc := range []struct {
		name       string
		argv       []string
		code       *int
		diagnostic string
	}{
		{"success", argv, exit, ""},
		{"failure", argv, new(1), ""},
		{"missing argv", nil, exit, "invocation requires argv and an exit code"},
		{"missing exit code", argv, nil, "invocation requires argv and an exit code"},
		{"invalid exit code", argv, new(2), "invalid invocation exit 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateInvocation(&Invocation{Argv: tc.argv, Code: tc.code})
			if tc.diagnostic == "" {
				assert.NoError(t, err)
				return
			}
			assert.FatalIf(t, err == nil, "invalid invocation accepted")
			assert.Equal(t, err.Error(), tc.diagnostic)
		})
	}
}

func TestPrepareGenerated_InputBoundary(t *testing.T) {
	t.Parallel()
	for _, file := range []string{".", "../escape", "repo/../injected", "/repo/absolute", "repo\\injected"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()
			plan := Generated{
				Schema: Schema{
					Source:       Provenance{Seed: new(uint64), Choices: json.RawMessage(`{}`)},
					Repositories: []Repository{{Name: "repo"}},
				},
				Files: map[string]string{file: "input"},
			}
			err := plan.validate()
			assert.FatalIf(t, err == nil, "accepted generated path %s", file)
		})
	}
}

func TestCopyTree_RejectsSymlink(t *testing.T) {
	t.Parallel()
	source, target := t.TempDir(), t.TempDir()
	assert.NoError(t, os.Symlink(t.TempDir(), filepath.Join(source, "escape")))
	if err := copyTree(source, target, make(map[string]string)); err == nil {
		t.Fatal("symlink accepted")
	}
}

func TestFixture_DeclaredGitStores(t *testing.T) {
	t.Parallel()
	f := PrepareGenerated(t, fixtureSource()).Materialize(t)
	endpoint, err := transport.ParseURL("https://fixture.invalid/repo")
	assert.NoError(t, err)
	for range 2 {
		storage, loadErr := f.Load(endpoint)
		assert.NoError(t, loadErr)
		borrowed, ok := storage.(borrowedStorage)
		assert.Equal(t, ok, true)
		assert.Equal(t, borrowed.Storer == f.repositories["repo"].Storer, true)
		_, closes := storage.(io.Closer)
		assert.Equal(t, closes, false)
		assert.Equal(t, borrowed.Storer == f.repositories["baseline"].Storer, false)
		session, sessionErr := filetransport.NewTransport(filetransport.Options{Loader: f}).
			Handshake(t.Context(), &transport.Request{URL: endpoint, Command: transport.UploadPackService})
		assert.NoError(t, sessionErr)
		refs, refsErr := session.GetRemoteRefs(t.Context(), nil)
		assert.NoError(t, refsErr)
		assert.Equal(t, len(refs.References) > 0, true)
		assert.NoError(t, session.Close())
		f.Restore(t)
	}
	endpoint, err = transport.ParseURL("https://undeclared.invalid/repo")
	assert.NoError(t, err)
	_, err = f.Load(endpoint)
	assert.Equal(t, errors.Is(err, transport.ErrRepositoryNotFound), true)
}

func TestFixture_SymlinkReplay(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"../value", "missing.yaml"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			plan := fixtureSource()
			s := &plan.Schema
			s.Overlays[0].Operations = []Operation{{Symlink: &Symlink{Path: "repo/nested/link", Target: target}}}
			committed := *plan
			committed.Schema.Case.Setup = nil
			scenario := PrepareGenerated(t, &committed)
			assert.Equal(t, scenario.prepared != nil, true)
			first := scenario.Materialize(t)
			second := scenario.Materialize(t)
			for range 2 {
				first.StartReplay(t)
				for _, fixture := range []*Fixture{first, second} {
					got, err := os.Readlink(filepath.Join(fixture.Repo, "nested", "link"))
					assert.NoError(t, err)
					assert.Equal(t, got, target)
				}
				first.Edit(t, Step{Edit: &Operation{Delete: "repo/nested/link"}})
				_, err := os.Lstat(filepath.Join(first.Repo, "nested", "link"))
				assert.Equal(t, os.IsNotExist(err), true)
				got, err := os.Readlink(filepath.Join(second.Repo, "nested", "link"))
				assert.NoError(t, err)
				assert.Equal(t, got, target)
			}
			f := PrepareGenerated(t, plan).Materialize(t)
			for range 2 {
				f.Restore(t)
				_, err := os.Lstat(filepath.Join(f.Repo, "nested", "link"))
				assert.Equal(t, os.IsNotExist(err), true)
				f.Edit(t, f.Plan.Steps[0])
				got, err := os.Readlink(filepath.Join(f.Repo, "nested", "link"))
				assert.NoError(t, err)
				assert.Equal(t, got, target)
				body, err := os.ReadFile(filepath.Join(f.Repo, "nested", "link"))
				if target == "missing.yaml" {
					assert.Equal(t, os.IsNotExist(err), true)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, string(body), "after")
				}
			}
		})
	}
}

func TestScenario_SymlinkBoundary(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		link  Symlink
		valid bool
	}{
		{"dangling", Symlink{Path: "repo/link", Target: "missing"}, true},
		{"parent", Symlink{Path: "repo/nested/link", Target: "../value"}, true},
		{"absolute", Symlink{Path: "repo/link", Target: "/tmp/outside"}, false},
		{"escape", Symlink{Path: "repo/link", Target: "../../outside"}, false},
		{"git", Symlink{Path: "repo/link", Target: ".git/HEAD"}, false},
		{"link escape", Symlink{Path: "../link", Target: "repo/value"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateOperation(&Operation{Symlink: &tc.link}, nil, nil, map[string]bool{"repo": true})
			assert.Equal(t, err == nil, tc.valid)
		})
	}
}

func TestFixture_EmptyRepositoryReplay(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	s := &plan.Schema
	s.Repositories[0].Directory = ""

	f := PrepareGenerated(t, plan).Materialize(t)
	for range 2 {
		f.Restore(t)
		_, err := os.Stat(filepath.Join(f.Repo, "value"))
		assert.Equal(t, os.IsNotExist(err), true)
		f.Edit(t, f.Plan.Steps[0])
		body, err := os.ReadFile(filepath.Join(f.Repo, "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(body), "after")
	}
}

func TestFixture_SourceOriginsReplay(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	f := PrepareGenerated(t, plan).Materialize(t)
	dir := f.dir
	value := filepath.Join(f.Repo, "value")
	for range 2 {
		f.Restore(t)
		assert.Equal(t, f.origins[value], filepath.Join(dir, "repo", "value"))
		f.Edit(t, f.Plan.Steps[0])
		after := filepath.Join(dir, "overlays", "after", "repo", "value")
		assert.Equal(t, f.origins[value], after)
		f.apply(t, &Operation{Rename: &Rename{From: "repo/value", To: "repo/moved"}})
		assert.Equal(t, f.origins[filepath.Join(f.Repo, "moved")], after)
		_, exists := f.origins[value]
		assert.Equal(t, exists, false)
		f.apply(t, &Operation{Delete: "repo/moved"})
		_, exists = f.origins[filepath.Join(f.Repo, "moved")]
		assert.Equal(t, exists, false)
		f.checkout(t, "head")
		assert.Equal(t, f.origins[value], after)
		f.checkout(t, "base")
		assert.Equal(t, f.origins[value], filepath.Join(dir, "repo", "value"))
		f.apply(t, &Operation{Symlink: &Symlink{Path: "repo/link", Target: "missing"}})
		assert.Equal(t, f.origins[filepath.Join(f.Repo, "link")], filepath.Join(dir, "repo", "link"))
	}
}

func TestFixture_NoGitReplay(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	s := &plan.Schema
	s.Case.Setup = append(s.Case.Setup, Operation{NoGit: "repo"})

	f := PrepareGenerated(t, plan).Materialize(t)
	for range 2 {
		f.Restore(t)
		_, err := git.PlainOpenWithOptions(f.Repo, &git.PlainOpenOptions{DetectDotGit: true})
		assert.Equal(t, errors.Is(err, git.ErrRepositoryNotExists), true)
		body, err := os.ReadFile(filepath.Join(f.Repo, "value"))
		assert.NoError(t, err)
		assert.Equal(t, string(body), "before")
	}
}

func TestScenario_TransportOverrides(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		response Response
		valid    bool
	}{
		{"success", Response{Host: "fixture.invalid", Method: "GET", Path: "/index.yaml", Status: 200, Body: "inputs/index.yaml"}, true},
		{"reset", Response{Host: "fixture.invalid", Method: "GET", Path: "/index.yaml", Error: "connection-reset"}, true},
		{"unknown error", Response{Host: "fixture.invalid", Method: "GET", Path: "/index.yaml", Error: "unknown"}, false},
		{"mixed result", Response{Host: "fixture.invalid", Method: "GET", Path: "/index.yaml", Error: "connection-reset", Status: 200, Body: "inputs/index.yaml"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := fixtureSource()
			s := &plan.Schema
			s.Case.Steps[1].Invoke.Transport = []Response{tc.response}
			assert.Equal(t, s.validate() == nil, tc.valid)
		})
	}
}

func TestFixture_Submodule(t *testing.T) {
	t.Parallel()
	plan := fixtureSource()
	s := &plan.Schema
	s.Case.Setup = []Operation{
		{Submodule: &Blob{Commit: "base", Path: "module"}},
		{Ref: &Reference{Repository: "repo", Name: "refs/tags/pinned", Commit: "base"}},
	}

	f := PrepareGenerated(t, plan).Materialize(t)
	pinned := f.commits["base"]
	for range 2 {
		commit, commitErr := f.repositories["repo"].CommitObject(f.commits["base"])
		assert.NoError(t, commitErr)
		tree, treeErr := commit.Tree()
		assert.NoError(t, treeErr)
		entry, entryErr := tree.FindEntry("module")
		assert.NoError(t, entryErr)
		assert.Equal(t, entry.Mode, filemode.Submodule)
		original, originalErr := f.repositories["repo"].CommitObject(entry.Hash)
		assert.NoError(t, originalErr)
		file, fileErr := original.File("value")
		assert.NoError(t, fileErr)
		contents, readErr := file.Contents()
		assert.NoError(t, readErr)
		assert.Equal(t, contents, "before")
		ref, refErr := f.repositories["repo"].Reference("refs/tags/pinned", true)
		assert.NoError(t, refErr)
		assert.Equal(t, ref.Hash(), pinned)
		head, headErr := f.repositories["repo"].Head()
		assert.NoError(t, headErr)
		assert.Equal(t, head.Hash(), f.commits["head"])
		f.Restore(t)
		assert.Equal(t, f.commits["base"], pinned)
	}
}
