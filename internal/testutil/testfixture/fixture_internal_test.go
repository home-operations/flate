package testfixture

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/transport"
	filetransport "github.com/go-git/go-git/v6/plumbing/transport/file"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestFixture_PersistenceExpectationTokens(t *testing.T) {
	t.Parallel()
	reason := sourcecache.RenderPersistenceDisabledReason()
	t.Logf("render persistence: backing=disk disabled reason=%q", reason)
	for _, tc := range []struct{ name, input, enabled, disabled string }{
		{"count", "warnings (<PERSISTENCE:2|3>)", "warnings (2)", "warnings (3)"},
		{"notice", "before<PERSISTENCE:|\nnotice: <PERSISTENCE_REASON>\n>after", "beforeafter", "before\nnotice: " + reason + "\nafter"},
		{"enabled only", "<PERSISTENCE:cached\n|>", "cached\n", ""},
		{"adjacent", "<PERSISTENCE:1|2><PERSISTENCE:3|4>", "13", "24"},
		{"unknown", "<UNKNOWN>", "<UNKNOWN>", "<UNKNOWN>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want := tc.enabled
			if reason != "" {
				want = tc.disabled
			}
			assert.Equal(t, new(Fixture).Resolve(t, tc.input, ""), want)
		})
	}
}

func fixtureSource(t *testing.T, repeat string) string {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "repo/value", "before")
	testutil.WriteFile(t, dir, "baseline/value", "independent")
	testutil.WriteFile(t, dir, "inputs/supplied", "input")
	testutil.WriteFile(t, dir, "overlays/after/repo/value", "after")
	testutil.WriteFile(t, dir, "expect/empty.stdout", "")
	testutil.WriteFile(t, dir, "expect/empty.stderr", "")
	zero := 0
	s := Schema{
		Source: Provenance{
			Repository: "authored",
			Revision:   strings.Repeat("0", 40),
			Paths:      []string{"value"},
			Reductions: "Fixture engine witness.",
		},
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
		Cases: []Case{
			{
				Name:        "sequence",
				Description: "Engine sequence",
				Setup:       []Operation{{Commit: "base"}},
				Cache:       ReplayCache{Repeat: repeat},
				Steps: []Step{
					{ID: "edit", Edit: &Operation{Overlay: "after"}},
					{
						ID: "invoke",
						Invoke: &Invocation{
							Argv: []string{"build"},
							Expect: Expectation{
								Stdout: "expect/empty.stdout",
								Stderr: "expect/empty.stderr",
								Code:   &zero,
							},
						},
					},
				},
			},
		},
	}
	data, err := json.Marshal(s)
	assert.NoError(t, err)
	testutil.WriteFile(t, dir, "scenario.json", string(data))
	return dir
}

func TestFixture_SequenceReplay(t *testing.T) {
	t.Parallel()
	scenario := prepare(t, fixtureSource(t, "reset"), authored)
	f := scenario.Materialize(t, "sequence")
	other := scenario.Materialize(t, "sequence")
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
			dir := fixtureSource(t, "reset")
			s, err := load(dir, authored)
			assert.NoError(t, err)
			testutil.WriteFile(t, dir, "repo/token", "parent: SENTINEL")
			testutil.WriteFile(t, dir, "baseline/token", "BASELINE")
			if tc.replace {
				testutil.WriteFile(t, dir, "overlays/after/repo/token", "child: SENTINEL")
			}
			s.Tokens = []token{
				{File: "repo/token", Sentinel: "SENTINEL", Value: "@@repo@@"},
				{File: "baseline/token", Sentinel: "BASELINE", Value: "independent"},
			}
			data, err := json.Marshal(s)
			assert.NoError(t, err)
			testutil.WriteFile(t, dir, "scenario.json", string(data))
			scenario := prepare(t, dir, authored)
			for _, f := range []*Fixture{scenario.Materialize(t, "sequence"), scenario.Materialize(t, "sequence")} {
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
	dir := fixtureSource(t, "reset")
	s, err := load(dir, authored)
	assert.NoError(t, err)
	s.Repositories[0].Remotes[0].URL = "file://@@baseline@@"
	data, err := json.Marshal(s)
	assert.NoError(t, err)
	testutil.WriteFile(t, dir, "scenario.json", string(data))

	scenario := prepare(t, dir, authored)
	cases := []*Fixture{scenario.Materialize(t, "sequence"), scenario.Materialize(t, "sequence")}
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
			f := materialize(t, fixtureSource(t, repeat), "sequence")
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
	scenario := prepare(t, fixtureSource(t, "reset"), authored)
	f := scenario.Materialize(t, "sequence")
	other := scenario.Materialize(t, "sequence")
	f.apply(t, &Operation{Rename: &rename{From: "repo/value", To: "repo/renamed"}})
	f.apply(t, &Operation{Chmod: &mode{Path: "repo/renamed", Mode: 0o755}})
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
	f.apply(t, &Operation{Ref: &reference{Repository: "repo", Name: "refs/heads/custom", Commit: "head"}})
	ref, err := f.repositories["repo"].Reference("refs/heads/custom", true)
	assert.NoError(t, err)
	assert.Equal(t, ref.Hash(), f.commits["head"])
	f.apply(t, &Operation{MissingBlob: &blob{Commit: "head", Path: "value"}})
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
		dir := fixtureSource(t, "reset")
		s, err := load(dir, authored)
		assert.NoError(t, err)
		s.Overlays[0].Operations = []Operation{{Chmod: &mode{Path: "repo/value", Mode: 0o640}}}
		s.Cases[0].Setup = nil
		data, err := json.Marshal(s)
		assert.NoError(t, err)
		testutil.WriteFile(t, dir, "scenario.json", string(data))
		scenario := prepare(t, dir, authored)
		assert.Equal(t, scenario.prepared == nil, true)
		f := scenario.Materialize(t, "sequence")
		other := scenario.Materialize(t, "sequence")
		for range 2 {
			f.StartReplay(t)
			for _, fixture := range []*Fixture{f, other} {
				info, err := os.Stat(filepath.Join(fixture.Repo, "value"))
				assert.NoError(t, err)
				assert.Equal(t, info.Mode().Perm(), os.FileMode(0o640))
			}
			f.Edit(t, Step{Edit: &Operation{Chmod: &mode{Path: "repo/value", Mode: 0o600}}})
		}
	})
}

func TestScenario_RejectsInvalidDeclarations(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"unknown field", "unknown overlay", "unknown edit commit", "overlay and commit", "escape",
		"duplicate id", "both operations", "missing exit code", "missing stdout", "missing stderr",
		"generated provenance in authored mode", "cache policy", "submodule escape",
		"submodule commit", "submodule overlay", "registry overlay missing sentinel", "registry chart escape",
		"registry missing files", "registry missing sentinel", "registry source escape",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := fixtureSource(t, "reset")
			path := filepath.Join(dir, "scenario.json")
			data, err := os.ReadFile(path)
			assert.NoError(t, err)
			var s Schema
			assert.NoError(t, json.Unmarshal(data, &s))
			var diagnostic string
			inv := s.Cases[0].Steps[1].Invoke
			switch name {
			case "unknown field":
				data = []byte(strings.Replace(string(data), `"source":`, `"unknown":true,"source":`, 1))
			case "unknown overlay":
				s.Cases[0].Steps[0].Edit.Overlay = "missing"
			case "unknown edit commit":
				s.Cases[0].Steps[0].Edit = &Operation{Commit: "missing"}
				diagnostic = "edit edit: unknown commit \"missing\""
			case "overlay and commit":
				s.Cases[0].Steps[0].Edit.Commit = "head"
				diagnostic = "edit edit: setup operation requires exactly one action"
			case "escape":
				s.Cases[0].Setup = []Operation{{Delete: "../outside"}}
			case "duplicate id":
				s.Cases[0].Steps[1].ID = "edit"
			case "both operations":
				s.Cases[0].Steps[1].Edit = &Operation{Overlay: "after"}
			case "missing exit code":
				inv.Expect.Code = nil
				diagnostic = "invocation requires argv and an exit code"
			case "missing stdout":
				inv.Expect.Stdout = ""
				diagnostic = "authored invocation requires stdout and stderr expectations"
			case "missing stderr":
				inv.Expect.Stderr = ""
				diagnostic = "authored invocation requires stdout and stderr expectations"
			case "generated provenance in authored mode":
				s.Source = Provenance{Seed: new(uint64), Choices: json.RawMessage(`{"tier":0}`)}
				inv.Expect = Expectation{Code: inv.Expect.Code}
				diagnostic = "scenario requires pinned source provenance"
			case "submodule escape":
				s.Cases[0].Setup = []Operation{{Submodule: &blob{Commit: "base", Path: "../module"}}}
			case "submodule commit":
				s.Cases[0].Setup = []Operation{{Submodule: &blob{Commit: "missing", Path: "module"}}}
			case "submodule overlay":
				s.Overlays[0].Operations = []Operation{{Submodule: &blob{Commit: "base", Path: "module"}}}
			case "cache policy":
				s.Cases[0].Cache.Repeat = ""
			case "registry overlay missing sentinel":
				s.Overlays[0].Operations = []Operation{{Registry: &registry{
					Chart: "charts/reach", Files: []string{"repo/value"},
				}}}
				diagnostic = "registry requires a local chart, source files and a sentinel"
			case "registry chart escape", "registry missing files",
				"registry missing sentinel", "registry source escape":
				declaration := &registry{Chart: "charts/reach", Files: []string{"repo/value"}, Sentinel: "before"}
				s.Cases[0].Setup = []Operation{{Registry: declaration}}
				diagnostic = "registry requires a local chart, source files and a sentinel"
				switch name {
				case "registry chart escape":
					declaration.Chart = "../outside"
				case "registry missing files":
					declaration.Files = nil
				case "registry missing sentinel":
					declaration.Sentinel = ""
				case "registry source escape":
					declaration.Files = []string{"../outside"}
					diagnostic = "operation path escapes fixture"
				}
			}
			if name != "unknown field" {
				data, err = json.Marshal(s)
				assert.NoError(t, err)
			}
			assert.NoError(t, os.WriteFile(path, data, 0o600))
			_, err = load(dir, authored)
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
		expect     Expectation
		diagnostic string
	}{
		{name: "exit code only", argv: argv, expect: Expectation{Code: exit}},
		{
			name: "missing argv", expect: Expectation{Code: exit},
			diagnostic: "invocation requires argv and an exit code",
		},
		{
			name: "missing exit code", argv: argv,
			diagnostic: "invocation requires argv and an exit code",
		},
		{
			name: "stdout", argv: argv, expect: Expectation{Code: exit, Stdout: "expect/empty.stdout"},
			diagnostic: "generated invocation permits no stream expectations",
		},
		{
			name: "stderr", argv: argv, expect: Expectation{Code: exit, Stderr: "expect/empty.stderr"},
			diagnostic: "generated invocation permits no stream expectations",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := fixtureSource(t, "reset")
			data, err := os.ReadFile(filepath.Join(dir, "scenario.json"))
			assert.NoError(t, err)
			s := Schema{mode: generated}
			assert.NoError(t, json.Unmarshal(data, &s))
			s.Source = Provenance{Seed: new(uint64), Choices: json.RawMessage(`{"tier":0}`)}
			s.Cases[0].Steps[1].Invoke.Argv = tc.argv
			s.Cases[0].Steps[1].Invoke.Expect = tc.expect
			data, err = json.Marshal(s)
			assert.NoError(t, err)
			testutil.WriteFile(t, dir, "scenario.json", string(data))

			if tc.diagnostic != "" {
				_, err := load(dir, generated)
				assert.FatalIf(t, err == nil, "invalid generated scenario accepted")
				assert.Equal(t, err.Error(), tc.diagnostic)
				return
			}

			assert.Equal(t, strings.Contains(string(data), `"stdout":`), false)
			assert.Equal(t, strings.Contains(string(data), `"stderr":`), false)
			assert.NoError(t, s.validate(dir))
			fixture := PrepareGenerated(t, dir).Materialize(t, "sequence")
			assert.Equal(t, fixture.Generated(), true)
			assert.Equal(t, *fixture.Plan.Steps[1].Invoke.Expect.Code, 0)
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
	f := materialize(t, fixtureSource(t, "reset"), "sequence")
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
			dir := fixtureSource(t, "reset")
			s, err := load(dir, authored)
			assert.NoError(t, err)
			s.Overlays[0].Operations = []Operation{{Symlink: &symlink{Path: "repo/nested/link", Target: target}}}
			committed := s.Cases[0]
			committed.Name = "committed-link"
			committed.Setup = nil
			s.Cases = append(s.Cases, committed)
			data, err := json.Marshal(s)
			assert.NoError(t, err)
			testutil.WriteFile(t, dir, "scenario.json", string(data))
			scenario := prepare(t, dir, authored)
			assert.Equal(t, scenario.prepared != nil, true)
			first := scenario.Materialize(t, committed.Name)
			second := scenario.Materialize(t, committed.Name)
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
			f := scenario.Materialize(t, "sequence")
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
		link  symlink
		valid bool
	}{
		{"dangling", symlink{Path: "repo/link", Target: "missing"}, true},
		{"parent", symlink{Path: "repo/nested/link", Target: "../value"}, true},
		{"absolute", symlink{Path: "repo/link", Target: "/tmp/outside"}, false},
		{"escape", symlink{Path: "repo/link", Target: "../../outside"}, false},
		{"git", symlink{Path: "repo/link", Target: ".git/HEAD"}, false},
		{"link escape", symlink{Path: "../link", Target: "repo/value"}, false},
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
	dir := fixtureSource(t, "reset")
	s, err := load(dir, authored)
	assert.NoError(t, err)
	s.Repositories[0].Directory = ""
	data, err := json.Marshal(s)
	assert.NoError(t, err)
	testutil.WriteFile(t, dir, "scenario.json", string(data))
	f := materialize(t, dir, "sequence")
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
	dir := fixtureSource(t, "reset")
	f := materialize(t, dir, "sequence")
	value := filepath.Join(f.Repo, "value")
	for range 2 {
		f.Restore(t)
		assert.Equal(t, f.origins[value], filepath.Join(dir, "repo", "value"))
		f.Edit(t, f.Plan.Steps[0])
		after := filepath.Join(dir, "overlays", "after", "repo", "value")
		assert.Equal(t, f.origins[value], after)
		f.apply(t, &Operation{Rename: &rename{From: "repo/value", To: "repo/moved"}})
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
		f.apply(t, &Operation{Symlink: &symlink{Path: "repo/link", Target: "missing"}})
		assert.Equal(t, f.origins[filepath.Join(f.Repo, "link")], filepath.Join(dir, "repo", "link"))
	}
}

func TestFixture_NoGitReplay(t *testing.T) {
	t.Parallel()
	dir := fixtureSource(t, "reset")
	s, err := load(dir, authored)
	assert.NoError(t, err)
	s.Cases[0].Setup = append(s.Cases[0].Setup, Operation{NoGit: "repo"})
	data, err := json.Marshal(s)
	assert.NoError(t, err)
	testutil.WriteFile(t, dir, "scenario.json", string(data))
	f := materialize(t, dir, "sequence")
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
			dir := fixtureSource(t, "reset")
			s, err := load(dir, authored)
			assert.NoError(t, err)
			s.Cases[0].Steps[1].Invoke.Transport = []Response{tc.response}
			assert.Equal(t, s.validate(dir) == nil, tc.valid)
		})
	}
}

func TestFixture_Submodule(t *testing.T) {
	t.Parallel()
	dir := fixtureSource(t, "reset")
	s, err := load(dir, authored)
	assert.NoError(t, err)
	s.Cases[0].Setup = []Operation{
		{Submodule: &blob{Commit: "base", Path: "module"}},
		{Ref: &reference{Repository: "repo", Name: "refs/tags/pinned", Commit: "base"}},
	}
	data, err := json.Marshal(s)
	assert.NoError(t, err)
	testutil.WriteFile(t, dir, "scenario.json", string(data))
	f := materialize(t, dir, "sequence")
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
