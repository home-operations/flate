package testfixture

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil"
)

const (
	inputsDirectory = "inputs"
	gitDirectory    = git.GitDirName
)

// Fixture isolates materialized state from the immutable scenario.
type Fixture struct {
	Plan               Case
	Repo               string
	Inputs             string
	Home               string
	Responses          []Response
	root               string
	dir                string
	schema             *Schema
	commits            map[string]plumbing.Hash
	repositories       map[string]*git.Repository
	remoteRepositories map[string]string
	origins            map[string]string
	commitOrigins      map[string]map[string]string
	prepared           *Fixture
	referenceSnapshot  referenceSnapshot
	firstReady         bool
	runs               int
}

// Scenario owns prepared input for the lifetime of its enclosing test.
type Scenario struct {
	dir      string
	schema   *Schema
	prepared *Fixture
}

// PrepareGenerated stages validated inputs once, outside every writable replay tree.
func PrepareGenerated(tb testing.TB, plan *Generated) *Scenario {
	tb.Helper()
	must(tb, plan.validate())
	s := &Scenario{dir: testutil.WriteTree(tb, plan.Files), schema: &plan.Schema}
	if len(s.schema.Commits) > 0 && s.schema.canShareHistory() {
		s.prepared = s.newFixture(tb)
		s.prepared.build(tb)
	}
	return s
}

func (s *Schema) canShareHistory() bool {
	pathDependent := func(value string) bool {
		return strings.Contains(value, "@@repo@@") || strings.Contains(value, "@@baseline@@") ||
			strings.Contains(value, "@@inputs@@")
	}
	for _, r := range s.Repositories {
		if slices.ContainsFunc(r.Remotes, func(r Remote) bool { return pathDependent(r.URL) }) {
			return false
		}
	}
	if slices.ContainsFunc(s.Tokens, func(t Token) bool { return pathDependent(t.Value) }) {
		return false
	}
	for _, o := range s.Overlays {
		// Chmod can prevent copying.
		if slices.ContainsFunc(o.Operations, func(op Operation) bool {
			return op.CacheFailure != nil || op.Chmod != nil
		}) && slices.ContainsFunc(s.Commits, func(c Commit) bool { return c.Overlay == o.Name }) {
			return false
		}
	}
	return true
}

// Materialize gives each replay isolated writable state.
func (s *Scenario) Materialize(tb testing.TB) *Fixture {
	tb.Helper()
	f := s.newFixture(tb)
	f.Plan = s.schema.Case
	f.prepared = s.prepared
	f.firstReady = true
	f.restore(tb)
	return f
}

func (s *Scenario) newFixture(tb testing.TB) *Fixture {
	tb.Helper()
	root, err := filepath.EvalSymlinks(tb.TempDir())
	must(tb, err)
	return &Fixture{
		root:      root,
		dir:       s.dir,
		schema:    s.schema,
		Repo:      filepath.Join(root, "repo"),
		Inputs:    filepath.Join(root, inputsDirectory),
		Home:      filepath.Join(root, "home"),
		Responses: s.schema.Transport,
	}
}

// StartReplay uses the initial preparation if no edit or replay consumed it.
func (f *Fixture) StartReplay(tb testing.TB) {
	tb.Helper()
	if !f.firstReady {
		f.Restore(tb)
		return
	}
	f.beginReplay(tb)
}

// Restore preserves caches only when the case explicitly requests reuse.
func (f *Fixture) Restore(tb testing.TB) {
	tb.Helper()
	f.beginReplay(tb)
	f.restore(tb)
}

// RepeatableReferences reports whether a replay starts from the same fixture inputs.
func (f *Fixture) RepeatableReferences() bool {
	if f.Plan.ReuseCache {
		return false
	}
	primesFailure := func(op Operation) bool { return op.CacheFailure != nil }
	return !slices.ContainsFunc(f.Plan.Setup, primesFailure) &&
		!slices.ContainsFunc(f.schema.Overlays, func(o Overlay) bool {
			return slices.ContainsFunc(o.Operations, primesFailure)
		})
}

func (f *Fixture) beginReplay(tb testing.TB) {
	tb.Helper()
	f.firstReady = false
	if f.runs == 0 || !f.Plan.ReuseCache {
		for _, p := range []string{"caches", "home"} {
			must(tb, os.RemoveAll(filepath.Join(f.root, p)))
		}
	}
	must(tb, os.MkdirAll(f.Home, 0o700))
	f.runs++
}

func (f *Fixture) restore(tb testing.TB) {
	tb.Helper()
	if f.prepared == nil {
		f.build(tb)
	} else {
		f.copyPrepared(tb)
	}
	for i := range f.Plan.Setup {
		f.apply(tb, &f.Plan.Setup[i])
	}
	for _, repo := range f.schema.Repositories {
		if repo.Linked {
			root := filepath.Join(f.root, repo.Name)
			common := testutil.TempDir(tb)
			must(tb, os.Rename(filepath.Join(root, gitDirectory), filepath.Join(common, gitDirectory)))
			testutil.WriteLinkedWorktree(tb, root, common)
		}
	}
}

func (f *Fixture) copyPrepared(tb testing.TB) {
	tb.Helper()
	template := f.prepared
	f.origins = rebaseOrigins(template.origins, template.root, f.root)
	f.commitOrigins = make(map[string]map[string]string, len(template.commitOrigins))
	for name, origins := range template.commitOrigins {
		f.commitOrigins[name] = rebaseOrigins(origins, template.root, f.root)
	}
	f.commits = maps.Clone(template.commits)
	f.remoteRepositories = template.remoteRepositories
	f.repositories = make(map[string]*git.Repository, len(f.schema.Repositories))
	for _, r := range f.schema.Repositories {
		target := filepath.Join(f.root, r.Name)
		must(tb, os.RemoveAll(target))
		must(tb, copyTree(filepath.Join(template.root, r.Name), target, nil))
		repo, err := git.PlainOpen(target)
		must(tb, err)
		f.repositories[r.Name] = repo
	}
	must(tb, os.RemoveAll(f.Inputs))
	must(tb, copyTree(template.Inputs, f.Inputs, nil))
}

func rebaseOrigins(origins map[string]string, from, to string) map[string]string {
	result := make(map[string]string, len(origins))
	for path, source := range origins {
		result[to+strings.TrimPrefix(path, from)] = source
	}
	return result
}

func (f *Fixture) build(tb testing.TB) {
	tb.Helper()
	f.origins = make(map[string]string)
	f.commitOrigins = make(map[string]map[string]string)
	f.commits = make(map[string]plumbing.Hash)
	f.remoteRepositories = make(map[string]string)
	f.repositories = make(map[string]*git.Repository)
	for _, r := range f.schema.Repositories {
		target := filepath.Join(f.root, r.Name)
		must(tb, os.RemoveAll(target))
		f.copyRepository(tb, r, target)
		repo, err := git.PlainInit(target, false)
		must(tb, err)
		cfg, err := repo.Config()
		must(tb, err)
		cfg.Commit.GpgSign = config.OptBoolFalse
		must(tb, repo.SetConfig(cfg))
		f.repositories[r.Name] = repo
		for _, remote := range r.Remotes {
			url := f.Resolve(tb, remote.URL, "")
			_, err := repo.CreateRemote(&config.RemoteConfig{Name: remote.Name, URLs: []string{url}})
			must(tb, err)
			if _, exists := f.remoteRepositories[url]; !exists {
				f.remoteRepositories[url] = r.Name
			}
		}
	}
	must(tb, os.RemoveAll(f.Inputs))
	must(tb, os.MkdirAll(f.Inputs, 0o700))
	if f.schema.Inputs != "" {
		must(tb, copyTree(filepath.Join(f.dir, f.schema.Inputs), f.Inputs, f.origins))
	}
	for i := range f.schema.Commits {
		f.createCommit(tb, &f.schema.Commits[i])
	}
}

// Edit permits only the operation declared by an edit step.
func (f *Fixture) Edit(tb testing.TB, step Step) {
	tb.Helper()
	if step.Edit == nil {
		tb.Fatal("step is not an edit")
	}
	f.firstReady = false
	f.apply(tb, step.Edit)
}

// CachePath must not reset or create caches while resolving expectations.
func (f *Fixture) CachePath(name string) string {
	return filepath.Join(f.root, "caches", name)
}

// Cache resets only the cache selected by the invocation.
func (f *Fixture) Cache(tb testing.TB, inv *Invocation) string {
	tb.Helper()
	name := inv.Cache.Name
	if name == "" {
		name = "default"
	}
	target := f.CachePath(name)
	if inv.Cache.Reset {
		must(tb, os.RemoveAll(target))
	}
	must(tb, os.MkdirAll(target, 0o700))
	return target
}

// Resolve rejects commit tokens that the scenario does not declare.
func (f *Fixture) Resolve(tb testing.TB, value, cache string) string {
	tb.Helper()
	value = strings.NewReplacer("@@repo@@", f.Repo, "@@baseline@@", filepath.Join(f.root, "baseline"), "@@inputs@@", f.Inputs, "@@cache@@", cache).
		Replace(value)
	for strings.Contains(value, "@@commit:") {
		start := strings.Index(value, "@@commit:")
		end := strings.Index(value[start+len("@@commit:"):], "@@")
		if end < 0 {
			tb.Fatal("unterminated commit token")
		}
		end += start + len("@@commit:")
		name := value[start+len("@@commit:") : end]
		hash, ok := f.commits[name]
		if !ok {
			tb.Fatalf("unknown commit token %q", name)
		}
		value = value[:start] + hash.String() + value[end+2:]
	}
	return value
}

// Read resolves the body of a synthetic transport response outside the mutable checkout.
func (f *Fixture) Read(tb testing.TB, path, cache string) string {
	tb.Helper()
	if !local(path) || !fs.ValidPath(path) {
		tb.Fatal("fixture read escapes scenario")
	}
	body, err := os.ReadFile(filepath.Join(f.dir, path))
	must(tb, err)
	return f.Resolve(tb, string(body), cache)
}

func (f *Fixture) copyRepository(tb testing.TB, r Repository, target string) {
	tb.Helper()
	f.forgetOrigins(target)
	if r.Directory == "" {
		must(tb, os.MkdirAll(target, 0o700))
		return
	}
	must(tb, copyTree(filepath.Join(f.dir, r.Directory), target, f.origins))
}

func copyTree(source, target string, origins map[string]string) error {
	err := filepath.WalkDir(source, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("walk fixture: %w", err)
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return fmt.Errorf("fixture path: %w", err)
		}
		dest := filepath.Join(target, rel)
		if d.Type()&os.ModeSymlink != 0 {
			return copyFixtureLink(path, dest, origins == nil)
		}
		info, err := d.Info()
		if err != nil {
			return fmt.Errorf("fixture mode: %w", err)
		}
		if d.IsDir() {
			if origins != nil {
				return os.MkdirAll(dest, 0o700)
			}
			return os.MkdirAll(dest, info.Mode().Perm())
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read fixture: %w", err)
		}
		if err := os.WriteFile(dest, data, info.Mode().Perm()); err != nil {
			return fmt.Errorf("write fixture: %w", err)
		}
		if origins != nil {
			origins[dest] = path
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("copy fixture: %w", err)
	}
	return nil
}

func copyFixtureLink(source, target string, prepared bool) error {
	// Copy only links that the fixture created from validated operations.
	if !prepared {
		return fmt.Errorf("fixture symlink %s is forbidden", source)
	}
	link, err := os.Readlink(source)
	if err != nil {
		return fmt.Errorf("read fixture symlink: %w", err)
	}
	if err := os.Symlink(link, target); err != nil {
		return fmt.Errorf("write fixture symlink: %w", err)
	}
	return nil
}

func must(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

func (f *Fixture) forgetOrigins(path string) {
	for current := range f.origins {
		if current == path || strings.HasPrefix(current, path+string(filepath.Separator)) {
			delete(f.origins, current)
		}
	}
}

func (f *Fixture) repositoryOrigins(name string) map[string]string {
	origins := make(map[string]string)
	prefix := filepath.Join(f.root, name) + string(filepath.Separator)
	for path, source := range f.origins {
		if strings.HasPrefix(path, prefix) {
			origins[path] = source
		}
	}
	return origins
}

func (f *Fixture) useCommitOrigins(repository, name string) {
	f.forgetOrigins(filepath.Join(f.root, repository))
	maps.Copy(f.origins, f.commitOrigins[name])
}
