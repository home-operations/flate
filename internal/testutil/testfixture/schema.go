// Package testfixture owns scenario validation and isolated repositories and caches.
package testfixture

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/pkg/manifest"
)

// Generated describes one immutable input tree and its replayable operations.
type Generated struct {
	Schema Schema
	Files  map[string]string
}

// Schema binds one replay sequence to its repositories and generated inputs.
type Schema struct {
	Source       Provenance
	Repositories []Repository
	Commits      []Commit
	Overlays     []Overlay
	Inputs       string
	Tokens       []Token
	Transport    []Response
	Case         Case
}

// Provenance preserves the seed and resolved choices required for replay.
type Provenance struct {
	Seed    *uint64
	Choices json.RawMessage
}

// Repository declares a distinct Git tree inside the replay root.
type Repository struct {
	Name      string
	Directory string
	Remotes   []Remote
	Linked    bool
}

// Remote declares the URL that a fixture repository can serve during replay.
type Remote struct {
	Name string
	URL  string
}

// Commit pins metadata so a replay can recreate the same revision.
type Commit struct {
	Repository string
	Name       string
	Overlay    string
	Author     string
	Email      string
	Time       string
	Parents    []string
	Refs       []string
	Branch     plumbing.ReferenceName
}

// Overlay can replace files and remove paths from a fixture tree.
type Overlay struct {
	Name       string
	Directory  string
	Operations []Operation
}

// Token resolves a sentinel in changed source bytes before the commit is indexed.
type Token struct {
	File     string
	Sentinel string
	Value    string
}

// Operation requires exactly one action.
type Operation struct {
	Overlay      string
	Commit       string
	Delete       string
	Rename       *Rename
	Chmod        *Mode
	Symlink      *Symlink
	CacheFailure *CacheFailure
	Shallow      string
	MissingBlob  *Blob
	Ref          *Reference
	NoGit        string
	Submodule    *Blob
}

func (op *Operation) overlayEligible() bool {
	remaining := *op
	remaining.Delete = ""
	remaining.Rename = nil
	remaining.Chmod = nil
	remaining.Symlink = nil
	remaining.CacheFailure = nil
	return remaining == (Operation{})
}

// Rename preserves bytes and file metadata across a move.
type Rename struct {
	From string
	To   string
}

// CacheFailure seeds a terminal chart acquisition failure for replay.
type CacheFailure struct {
	Cache      string
	Repository string
	Chart      string
	Version    string
	Attempts   int
}

// Symlink targets must stay within the fixture root, which can span repositories.
type Symlink struct {
	Path   string
	Target string
}

// Mode keeps a zero permission mask distinct from an absent chmod operation.
type Mode struct {
	Path string
	Mode uint32
}

// Blob identifies a path in a named commit for missing-object and gitlink operations.
type Blob struct {
	Commit string
	Path   string
}

// Reference points a named Git ref at a fixture commit during setup.
type Reference struct {
	Repository string
	Name       string
	Commit     string
}

// Case orders edits and CLI invocations over the same checkout.
type Case struct {
	Setup         []Operation
	Directory     string
	Env           map[string]string
	ReuseCache    bool
	Steps         []Step
	ProducerMoves []ProducerMove
}

// ProducerMove identifies the fixture declarations that own a moved object.
type ProducerMove struct {
	Suppressed bool
	Steps      []string
	Cluster    string
	APIVersion string
	Kind       string
	Namespace  string
	Name       string
	From       Producer
	To         Producer
}

// Producer identifies a named declaration or an entry with no Flux owner.
type Producer struct {
	manifest.NamedResource

	Path string
}

// Step permits exactly one edit or invocation.
type Step struct {
	ID     string
	Edit   *Operation
	Invoke *Invocation
}

// Invocation requires an exit code and an independent verification policy.
type Invocation struct {
	ProbeUnlabelled           []manifest.NamedResource
	ProbeGeneratorPath        string
	ProbeExits                [2]int
	RejectionBuilds           [2]BuildReport
	ProbeClusters             [2]string
	ProbeNamespaceIndependent bool
	ProbeSourceRoot           string
	OutOfScope                []OutOfScopeDocument
	ImplicitBase              string
	Argv                      []string
	Transport                 []Response
	Env                       map[string]string
	Cache                     cacheSelection
	Code                      *int
}

// BuildReport pins the complete standalone streams for a pair rejected before a diff report exists.
type BuildReport struct {
	Stdout, Stderr string
}

const baseSnapshot = "base"

// OutOfScopeDocument names a full-build document outside the diff's paired scope.
type OutOfScopeDocument struct {
	Side       string
	Cluster    string
	APIVersion string
	Kind       string
	Namespace  string
	Name       string
	Reason     string
	Ownerless  bool
}

type cacheSelection struct {
	Name  string
	Reset bool
}

// Response limits fixture transport to a declared host, method, and path.
type Response struct {
	Host    string
	Method  string
	Path    string
	Status  int
	Error   string
	Headers map[string]string
	Body    string
}

func local(path string) bool {
	return filepath.IsLocal(path) && !strings.Contains(path, "\\")
}

func (g *Generated) validate() error {
	source := &g.Schema.Source
	if source.Seed == nil || !json.Valid(source.Choices) {
		return fmt.Errorf("generated scenario requires seed and resolved choices")
	}
	for _, name := range slices.Sorted(maps.Keys(g.Files)) {
		if !local(name) || !fs.ValidPath(name) || name == "." {
			return fmt.Errorf("invalid generated input path %q", name)
		}
	}
	return g.Schema.validate()
}

func (s *Schema) validate() error {
	if s.Inputs != "" && !local(s.Inputs) {
		return fmt.Errorf("inputs path escapes scenario")
	}
	repos, err := s.validateRepositories()
	if err != nil {
		return err
	}
	overlays, err := s.validateOverlays()
	if err != nil {
		return err
	}
	commitRepos, err := s.validateCommits(repos, overlays)
	if err != nil {
		return err
	}
	if overlayErr := s.validateOverlayOperations(overlays, commitRepos, repos); overlayErr != nil {
		return overlayErr
	}
	if err := s.Case.validate(overlays, commitRepos, repos); err != nil {
		return err
	}
	if err := validateResponses(s.Transport); err != nil {
		return err
	}
	for _, token := range s.Tokens {
		if !treePath(token.File, repos) || token.Sentinel == "" || token.Value == "" {
			return fmt.Errorf("invalid source token %q", token.File)
		}
	}
	return nil
}

func (s *Schema) validateRepositories() (map[string]bool, error) {
	repos := map[string]bool{}
	for _, r := range s.Repositories {
		reserved := r.Name == inputsDirectory || r.Name == "home" || r.Name == "caches" || r.Name == gitDirectory
		if !local(r.Name) || r.Name == "." || strings.ContainsAny(r.Name, "/\\") || reserved {
			return nil, fmt.Errorf("invalid repository name %q", r.Name)
		}
		if (r.Directory != "" && !local(r.Directory)) || repos[r.Name] {
			return nil, fmt.Errorf("invalid repository %q", r.Name)
		}
		repos[r.Name] = true
	}
	if !repos["repo"] {
		return nil, fmt.Errorf("scenario requires repo")
	}
	return repos, nil
}

func (s *Schema) validateOverlays() (map[string]bool, error) {
	overlays := map[string]bool{"base": true}
	for _, o := range s.Overlays {
		if o.Name == "" || overlays[o.Name] || (o.Directory != "" && !local(o.Directory)) {
			return nil, fmt.Errorf("invalid overlay %q", o.Name)
		}
		overlays[o.Name] = true
	}
	return overlays, nil
}

func (s *Schema) validateCommits(repos, overlays map[string]bool) (map[string]string, error) {
	commitRepos := map[string]string{}
	for i := range s.Commits {
		c := &s.Commits[i]
		if err := validateCommit(c, repos, overlays, commitRepos); err != nil {
			return nil, err
		}
		commitRepos[c.Name] = c.Repository
	}
	return commitRepos, nil
}

func validateCommit(c *Commit, repos, overlays map[string]bool, commitRepos map[string]string) error {
	if c.Name == "" || commitRepos[c.Name] != "" || !repos[c.Repository] || c.Author == "" || c.Email == "" ||
		c.Time == "" {
		return fmt.Errorf("invalid commit %q", c.Name)
	}
	if c.Overlay != "" && !overlays[c.Overlay] {
		return fmt.Errorf("unknown commit overlay %q", c.Overlay)
	}
	if _, err := time.Parse(time.RFC3339, c.Time); err != nil {
		return fmt.Errorf("commit time: %w", err)
	}
	for _, p := range c.Parents {
		if commitRepos[p] == "" || commitRepos[p] != c.Repository {
			return fmt.Errorf("unknown parent %q", p)
		}
	}
	for _, ref := range c.Refs {
		if err := plumbing.ReferenceName(ref).Validate(); err != nil {
			return fmt.Errorf("commit reference: %w", err)
		}
	}
	return nil
}

func (s *Schema) validateOverlayOperations(
	overlays map[string]bool,
	commitRepos map[string]string,
	repos map[string]bool,
) error {
	for _, o := range s.Overlays {
		for i := range o.Operations {
			op := &o.Operations[i]
			if !op.overlayEligible() {
				return fmt.Errorf("overlay operations require delete, rename, chmod, symlink or cacheFailure")
			}
			if err := validateOperation(op, overlays, commitRepos, repos); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Case) validate(overlays map[string]bool, commits map[string]string, repos map[string]bool) error {
	for i := range c.Setup {
		if err := validateOperation(&c.Setup[i], overlays, commits, repos); err != nil {
			return err
		}
	}
	ids := map[string]bool{}
	if len(c.Steps) == 0 {
		return fmt.Errorf("replay requires at least one step")
	}
	for _, step := range c.Steps {
		if step.ID == "" || ids[step.ID] || (step.Edit == nil) == (step.Invoke == nil) {
			return fmt.Errorf("invalid or duplicate step %q", step.ID)
		}
		ids[step.ID] = true
		if step.Edit != nil {
			if *step.Edit != (Operation{Overlay: step.Edit.Overlay, Commit: step.Edit.Commit}) {
				return fmt.Errorf("edit %s permits only overlay or commit", step.ID)
			}
			if err := validateOperation(step.Edit, overlays, commits, repos); err != nil {
				return fmt.Errorf("edit %s: %w", step.ID, err)
			}
		} else if err := validateInvocation(step.Invoke); err != nil {
			return err
		}
	}
	return nil
}

func validateProbeEvidence(inv *Invocation) error {
	for _, code := range inv.ProbeExits {
		if code != 0 && code != 1 {
			return fmt.Errorf("invalid probe exit %d", code)
		}
	}
	for _, doc := range inv.OutOfScope {
		if doc.Side != baseSnapshot && doc.Side != "head" {
			return fmt.Errorf("invalid out-of-scope side %q", doc.Side)
		}
		if doc.APIVersion == "" || doc.Kind == "" || doc.Name == "" || doc.Reason == "" {
			return fmt.Errorf("invalid out-of-scope document %s/%s", doc.Kind, doc.Name)
		}
	}

	return nil
}

func validateInvocation(inv *Invocation) error {
	if err := validateProbeEvidence(inv); err != nil {
		return err
	}

	if err := validateResponses(inv.Transport); err != nil {
		return err
	}
	if len(inv.Argv) == 0 || inv.Code == nil {
		return fmt.Errorf("invocation requires argv and an exit code")
	}
	if code := *inv.Code; code != 0 && code != 1 {
		return fmt.Errorf("invalid invocation exit %d", code)
	}
	if inv.Cache.Name != "" && !local(inv.Cache.Name) {
		return fmt.Errorf("invalid cache name %q", inv.Cache.Name)
	}
	return nil
}

func validateOperation(
	op *Operation,
	overlays map[string]bool,
	commits map[string]string,
	repos map[string]bool,
) error {
	if err := validateOperationAction(op); err != nil {
		return err
	}
	if op.NoGit != "" && !repos[op.NoGit] {
		return fmt.Errorf("unknown repository %q", op.NoGit)
	}
	if op.Overlay != "" && !overlays[op.Overlay] {
		return fmt.Errorf("unknown overlay %q", op.Overlay)
	}
	for _, name := range []string{op.Commit, op.Shallow} {
		if name != "" && commits[name] == "" {
			return fmt.Errorf("unknown commit %q", name)
		}
	}
	if err := validateOperationPaths(op, commits, repos); err != nil {
		return err
	}
	if op.Ref != nil {
		if !repos[op.Ref.Repository] || commits[op.Ref.Commit] != op.Ref.Repository {
			return fmt.Errorf("reference requires a commit in its repository")
		}
		if err := plumbing.ReferenceName(op.Ref.Name).Validate(); err != nil {
			return fmt.Errorf("setup reference: %w", err)
		}
	}
	return nil
}

func validateOperationAction(op *Operation) error {
	count := 0
	for _, set := range []bool{op.Overlay != "", op.Commit != "", op.Delete != "", op.Rename != nil, op.Chmod != nil, op.Symlink != nil, op.CacheFailure != nil, op.Shallow != "", op.MissingBlob != nil, op.Ref != nil, op.NoGit != "", op.Submodule != nil} {
		if set {
			count++
		}
	}
	if count != 1 {
		return fmt.Errorf("setup operation requires exactly one action")
	}
	if failure := op.CacheFailure; failure != nil {
		if !local(failure.Cache) || failure.Repository == "" || failure.Chart == "" || failure.Version == "" ||
			failure.Attempts < 1 ||
			failure.Attempts > 12 {
			return fmt.Errorf("invalid cache failure operation")
		}
	}
	return nil
}

func validateOperationPaths(op *Operation, commits map[string]string, repos map[string]bool) error {
	paths := []string{op.Delete}
	if op.Symlink != nil {
		link := op.Symlink
		if link.Target == "" || filepath.IsAbs(link.Target) || strings.Contains(link.Target, "\\") ||
			!treePath(filepath.Join(filepath.Dir(link.Path), link.Target), repos) {
			return fmt.Errorf("symlink target escapes fixture")
		}
		paths = append(paths, link.Path)
	}
	if op.Rename != nil {
		paths = append(paths, op.Rename.From, op.Rename.To)
	}
	if op.Chmod != nil {
		paths = append(paths, op.Chmod.Path)
	}
	if op.MissingBlob != nil {
		if !local(op.MissingBlob.Path) || commits[op.MissingBlob.Commit] == "" {
			return fmt.Errorf("unknown blob commit")
		}
	}
	if op.Submodule != nil {
		if strings.Contains(op.Submodule.Path, "/") ||
			!treePath(commits[op.Submodule.Commit]+"/"+op.Submodule.Path, repos) {
			return fmt.Errorf("submodule requires a root path and a known commit")
		}
	}
	if slices.ContainsFunc(paths, func(p string) bool { return p != "" && !treePath(p, repos) }) {
		return fmt.Errorf("operation path escapes fixture")
	}
	return nil
}

func treePath(path string, repos map[string]bool) bool {
	if !local(path) {
		return false
	}
	root, _, ok := strings.Cut(filepath.ToSlash(filepath.Clean(path)), "/")
	return ok && (repos[root] || root == inputsDirectory) && !strings.Contains(path, gitDirectory)
}

func validateResponses(responses []Response) error {
	for _, r := range responses {
		if r.Host == "" || r.Method == "" || !strings.HasPrefix(r.Path, "/") {
			return fmt.Errorf("invalid transport response")
		}
		if r.Error != "" {
			if r.Error != "connection-reset" || r.Status != 0 || r.Body != "" || len(r.Headers) != 0 {
				return fmt.Errorf("invalid transport error %q", r.Error)
			}
		} else if r.Status < 100 || r.Status > 599 || !local(r.Body) {
			return fmt.Errorf("invalid transport response status or body")
		}
	}
	return nil
}
