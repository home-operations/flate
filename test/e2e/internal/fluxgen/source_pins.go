package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateCheckoutPin changes the selected revision independently of the index and working tree.
func GenerateCheckoutPin(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	const (
		tag = iota
		semver
		commit
		tip
		unbound
		submodule
		switched
		exported
		modes
	)
	mode := seed % modes
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	git := localGitRepository(r.source)
	initial, latest := fmt.Sprintf("v1.0.%d", seed), fmt.Sprintf("v2.0.%d", seed)
	s := &r.plan.Schema
	consumer := fluxKustomization(&r.app, r.source)
	data := r.peer.Name + ".yaml"
	file, entry := path.Join(r.app.Path, data), path.Join(r.command.Entry, r.source.Name+".yaml")
	current := manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, map[string]string{providerValue: initial})
	original := r.app.ownedDocument(tb, current)
	files := map[string]string{
		file:                            manifesttest.YAML(current),
		path.Join(r.app.Path, kustFile): manifesttest.Resources(data),
	}
	current.Data[providerValue] = latest
	selected := original
	hash := "@@commit:" + baseCommit + "@@"
	git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: initial}
	switch mode {
	case semver:
		git.Spec.Reference = &sourcev1.GitRepositoryRef{SemVer: "<" + latest}
	case commit:
		git.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: hash}
		s.Tokens = []testfixture.Token{{File: path.Join(repository, entry), Sentinel: hash, Value: hash}}
	case switched, tip:
		if mode == tip {
			git.Spec.Reference.Tag = latest
		}
		selected = r.app.ownedDocument(tb, current)
	case unbound:
		git.Spec.Reference = nil
		dirty := current.DeepCopy()
		dirty.Data[providerValue] = r.value
		selected = r.app.ownedDocument(tb, dirty)
	}
	next := maps.Clone(files)
	next[file], next[entry] = manifesttest.YAML(current), manifesttest.Manifests(git, consumer)
	r.tagHistory(files, next, initial, latest)
	current.Data[providerValue] = r.value
	r.edit(file, manifesttest.YAML(current))
	if mode == switched {
		git.Spec.Reference.Tag = latest
		r.edit(entry, manifesttest.Manifests(git, consumer))
	}
	want := &CLIProperty{Documents: []map[string]any{selected}}
	if mode == submodule {
		r.submodule(git, want)
	} else {
		r.build(nil, "", want)
		if mode == tag || mode == switched || mode == exported {
			step := r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb)
			r.invoke(step, &CLIProperty{Stdout: new(testutil.UnifiedResource(tb, r.app.Path, original, selected))})
		}
		if mode == exported {
			s.Inputs = inputsDir
			copyFiles(r.plan.Files, inputsDir, map[string]string{entry: next[entry]})
			r.command.root = inputsToken
			build := r.build(nil, "", want)
			build.Argv = append(build.Argv, "--git-depth", "0")
		}
	}
	s.Source.Choices = manifesttest.JSON([]any{consumer, git, mode}).Raw
	return r.plan, r.want, mode == exported
}

func (r *sourceRun) tagHistory(files, next map[string]string, initial, latest string) {
	copyFiles(r.plan.Files, repository, files)
	s := &r.plan.Schema
	s.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, headCommit, files, next)}
	s.Commits = []testfixture.Commit{
		syncCommit(baseCommit, "", "", 0),
		syncCommit(headCommit, baseCommit, headCommit, 1),
	}
	s.Commits[0].Refs = []string{plumbing.NewTagReferenceName(initial).String()}
	s.Commits[1].Refs = []string{plumbing.Main.String(), plumbing.NewTagReferenceName(latest).String()}
	s.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
}

func (r *sourceRun) submodule(git *sourcev1.GitRepository, want *CLIProperty) {
	c := &r.plan.Schema.Case
	ref := git.Spec.Reference.Tag
	c.Setup = append(
		c.Setup,
		testfixture.Operation{Submodule: &testfixture.Blob{Commit: baseCommit, Path: r.peer.Name}},
		testfixture.Operation{
			Ref: &testfixture.Reference{
				Repository: repository,
				Name:       plumbing.NewTagReferenceName(ref).String(),
				Commit:     baseCommit,
			},
		},
	)
	want.Stderr = fmt.Sprintf(
		"\n  ⚠ warnings (1)\n    [%s] %s %s: skipping submodule (×2)\n      %s, @@commit:%s@@, %s, tag:%s\n",
		manifest.WarnSkippedSubmodule,
		r.source.Kind,
		r.source.NamespacedName(),
		r.peer.Name,
		baseCommit,
		git.Spec.URL,
		ref,
	)
	r.build(nil, "", want)
	report := fmt.Sprintf(
		"\n  ✓  %s  %s\n  ✓  %s  %s\n\n  ✓ 2 passed   <DUR>\n",
		r.app.identity().Kind,
		r.app.identity().NamespacedName(),
		r.source.Kind,
		r.source.NamespacedName(),
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report, Stderr: want.Stderr})
}
