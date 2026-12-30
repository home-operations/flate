package fluxgen

import (
	"path"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func publishGit(
	plan *testfixture.Generated,
	git *sourcev1.GitRepository,
	ref plumbing.ReferenceName,
	link *testfixture.Symlink,
) {
	s := &plan.Schema
	s.Repositories = append(s.Repositories, testfixture.Repository{
		Name: git.Name, Directory: git.Name, Remotes: []testfixture.Remote{{Name: remoteName, URL: git.Spec.URL}},
	})
	commit := syncCommit(ref.Short(), "", "", 0)
	commit.Repository = git.Name
	commit.Refs = []string{ref.String()}
	if link != nil {
		commit.Overlay = git.Name
		s.Overlays = append(
			s.Overlays,
			testfixture.Overlay{Name: git.Name, Operations: []testfixture.Operation{{Symlink: link}}},
		)
	}
	s.Commits = append(s.Commits, commit)
}

type sourceRun struct {
	cliRun

	app, peer      Owner
	source, remote manifest.NamedResource
	git            *sourcev1.GitRepository
	value          string
}

func newSourceRun(seed uint64, kind string) *sourceRun {
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	app, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	root := repositorySource(seed)
	root.Namespace = app.Namespace
	remote := root
	remote.Name, remote.Kind = peer.Name, kind
	var git *sourcev1.GitRepository
	if kind == sourcev1.GitRepositoryKind {
		git = gitRepository(remote, gitURL(remote, "git"), &sourcev1.GitRepositoryRef{Branch: app.Name})
	}
	command := cliChoice{Entry: c.Graph.Entry, Target: allTarget, Format: c.Format}
	run := newCLIRun(generatedRepository(seed, root), []any{app, peer, remote}, &command)
	return &sourceRun{cliRun: run, app: app, peer: peer, source: root, remote: remote, git: git, value: c.Graph.Value}
}

// GenerateSparseEntry adds or removes a nested owner on a second remote branch.
func GenerateSparseEntry(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, string) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	app, child := r.app, r.peer
	child.Path = path.Join(app.Path, child.Name)
	git := r.git
	git.Spec.SparseCheckout = []string{"./" + app.Path}
	publishGit(r.plan, git, plumbing.NewBranchReferenceName(git.Spec.Reference.Branch), nil)
	stable, added := app.Name+".yaml", child.Name+".yaml"
	copyFiles(r.plan.Files, git.Name, map[string]string{
		path.Join(app.Path, kustFile): manifesttest.Resources(stable),
		path.Join(app.Path, stable):   manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, app.Name, nil)),
		r.source.Name + ".txt":        r.value,
	})
	s := &r.plan.Schema
	payload := manifesttest.ConfigMap(child.Namespace, child.Name, map[string]string{providerValue: r.value})
	r.remoteRevision(child.Name, map[string]string{
		path.Join(app.Path, kustFile):   manifesttest.Resources(stable, added),
		path.Join(app.Path, added):      manifesttest.YAML(fluxKustomization(&child, r.remote)),
		path.Join(child.Path, kustFile): manifesttest.Resources(added),
		path.Join(child.Path, added):    manifesttest.YAML(payload),
	})
	root := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
	tree := func(branch string) map[string]string {
		git.Spec.Reference.Branch = branch
		return map[string]string{
			path.Join(root.Path, root.Name+".yaml"): manifesttest.Manifests(
				localGitRepository(r.source),
				fluxKustomization(&root, r.source),
			),
			path.Join(root.Path, git.Name+".yaml"): manifesttest.Manifests(git, fluxKustomization(&app, r.remote)),
		}
	}
	before, after := tree(app.Name), tree(child.Name)
	payload.Labels = ownerLabels(child.identity())
	old, current := map[string]any(nil), modeledObject(payload)
	if seed&1 != 0 {
		before, after = after, before
		old, current = current, old
	}
	comparison := directoryComparison(r.plan, root.Path, before, after)
	delta := testutil.UnifiedResource(tb, child.Path, old, current)
	for _, target := range []string{allTarget, ""} {
		r.command.Target = target
		step := r.command.diff(comparison, diffVerb)
		step.Invoke.Argv = append(step.Invoke.Argv, "--"+skipKindsFlag, r.remote.Kind+","+manifest.KindKustomization)
		r.invoke(step, &CLIProperty{Stdout: &delta})
	}
	s.Source.Choices = manifesttest.JSON([]any{app, child, git, seed & 1}).Raw
	return r.plan, r.want, git.Spec.URL
}

func (r *sourceRun) remoteRevision(branch string, files map[string]string) {
	second := syncCommit(branch, r.app.Name, branch, 1)
	second.Repository = r.git.Name
	second.Refs = []string{plumbing.NewBranchReferenceName(branch).String()}
	s := &r.plan.Schema
	s.Commits = append(s.Commits, second)
	dir := path.Join("overlays", second.Overlay)
	s.Overlays = append(s.Overlays, testfixture.Overlay{Name: second.Overlay, Directory: dir})

	copyFiles(r.plan.Files, path.Join(dir, r.git.Name), files)
}
