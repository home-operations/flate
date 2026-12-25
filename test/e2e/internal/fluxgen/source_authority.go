package fluxgen

import (
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSourceAuthority contrasts local credential bypass with aliases and unresolved peer tags.
func GenerateSourceAuthority(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		credentials = iota
		aliases
		unavailable
		submodule
		modes
	)
	mode := seed % modes
	c := generateComposition(seed)
	root := repositorySource(seed)
	edge := c.Graph.Placements[0]
	names := []string{c.Graph.Owners[edge.Subject].Name, c.Graph.Owners[edge.Peer].Name}
	slices.Sort(names)
	repo := fixtureRepository(root)
	if mode == credentials {
		names = names[:1]
		repo.Remotes[0].URL = sshAddress(tb, repo.Remotes[0].URL)
	}
	choices, err := json.Marshal(names)
	assert.NoError(tb, err)
	plan := &testfixture.Generated{Files: make(map[string]string)}
	plan.Schema.Source = testfixture.Provenance{Seed: new(seed), Choices: choices}
	plan.Schema.Repositories = []testfixture.Repository{repo}
	plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	sources := make([]manifest.NamedResource, 0, len(names))
	docs := make([]map[string]any, 0, len(names))
	for _, name := range names {
		source := root
		source.Name = name
		sources = append(sources, source)
		git := gitRepository(source, repo.Remotes[0].URL, nil)
		if mode == unavailable {
			git.Spec.Provider = sourcev1.GitProviderGitHub
			git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: root.Name}
			git.Spec.SecretRef = &meta.LocalObjectReference{Name: root.Name}
		}
		owner := Owner{Name: name, Namespace: root.Namespace, Path: name}
		consumer := fluxKustomization(&owner, source)
		declaration := path.Join(c.Graph.Entry, name+".yaml")
		plan.Files[path.Join(repository, declaration)] = manifesttest.Manifests(git, consumer)
		if mode == credentials {
			git.Spec.SecretRef = &meta.LocalObjectReference{Name: name}
			git.Spec.Verification = &sourcev1.GitRepositoryVerification{
				Mode:      sourcev1.ModeGitHEAD,
				SecretRef: meta.LocalObjectReference{Name: root.Name},
			}
			plan.Schema.Overlays = append(
				plan.Schema.Overlays,
				writeOverlay(
					plan.Files,
					source.Name,
					nil,
					map[string]string{declaration: manifesttest.Manifests(git, consumer)},
				),
			)
		}
		data := map[string]string{providerValue: c.Graph.Value}
		plan.Files[path.Join(repository, name, name+".yaml")] = manifesttest.YAML(
			manifesttest.ConfigMap(source.Namespace, name, data),
		)
		docs = append(docs, configMapModel(owner.identity(), name, data))
	}
	if mode == aliases || mode == unavailable {
		return plan, c.sourceReports(plan, sources, docs, mode == unavailable)
	}
	return plan, c.sourceChanges(tb, plan, sources, docs[0])
}

func aliasMessage(sources []manifest.NamedResource, snapshot, directory string) string {
	return fmt.Sprintf(
		"[%s] %saliased multiple bootstrap sources to the working tree; cross-repo refs render against the wrong tree\n      %s, %s, %s",
		manifest.WarnBootstrapAliases,
		snapshot,
		sources[0],
		sources[1],
		directory,
	)
}

func (c *composition) sourceReports(
	plan *testfixture.Generated,
	sources []manifest.NamedResource,
	docs []map[string]any,
	unavailable bool,
) []CLIProperty {
	root := repositorySource(c.Graph.Seed)
	var warning, refs, roster, names strings.Builder
	var rows []string
	for _, source := range sources {
		fmt.Fprintf(&names, "%s/%s\n", manifest.KindKustomization, source.Name)
		if unavailable {
			reason := "secret " + root.NamespacedName() + " not found"
			rows = append(
				rows,
				fmt.Sprintf(
					"[%s] %s %s: %s",
					manifest.WarnSourceCredentialsUnavailable,
					source.Kind,
					source.NamespacedName(),
					reason,
				),
			)
			refs.WriteString(missingTag(source, root.Name))
			fmt.Fprintf(
				&roster,
				"\n  ‒  Kustomization  %s  source %s skipped: %s",
				source.NamespacedName(),
				source,
				reason,
			)
		} else {
			fmt.Fprintf(&roster, "\n  ✓  Kustomization  %s", source.NamespacedName())
		}
	}
	for _, source := range sources {
		if unavailable {
			fmt.Fprintf(
				&roster,
				"\n  ‒  GitRepository  %s  secret %s not found",
				source.NamespacedName(),
				root.NamespacedName(),
			)
		} else {
			fmt.Fprintf(&roster, "\n  ✓  GitRepository  %s", source.NamespacedName())
		}
	}
	total := len(sources) + len(docs)
	if unavailable {
		fmt.Fprintf(&roster, "\n\n  ✓ 0 passed · %d skipped   <DUR>\n", total)
		fmt.Fprintf(
			&warning,
			"\n  ⚠ warnings (%d)\n    %s%s\n",
			total,
			strings.Join(rows, "\n    "),
			refs.String(),
		)
		docs = nil
	} else {
		fmt.Fprintf(&roster, "\n\n  ✓ %d passed   <DUR>\n", total)
		warning.WriteString("\n  ⚠ warnings (1)\n    " + aliasMessage(sources, "", repoToken) + "\n")
	}
	command := cliChoice{Entry: c.Graph.Entry, Target: allTarget, Format: yamlFormat}
	scenario := syncCase(
		command.build(),
		command.step(testVerb, cliScope{}),
		command.step(getVerb, cliScope{}),
	)
	for _, step := range scenario.Steps {
		if unavailable {
			step.Invoke.Argv = append(
				step.Invoke.Argv,
				"--allow-missing-kinds",
				manifest.KindSecret+","+manifest.KindConfigMap,
			)
		}
		if step.ID == getVerb {
			step.Invoke.Argv = append(step.Invoke.Argv, "--output", "name")
		}
	}
	plan.Schema.Case = scenario
	return []CLIProperty{
		{Step: buildVerb, Format: yamlFormat, Documents: docs, Stderr: warning.String()},
		{Step: testVerb, Stdout: new(roster.String()), Stderr: warning.String()},
		{Step: getVerb, Stdout: new(names.String()), Stderr: warning.String()},
	}
}

func (c *composition) sourceChanges(
	tb testing.TB,
	plan *testfixture.Generated,
	sources []manifest.NamedResource,
	before map[string]any,
) []CLIProperty {
	tb.Helper()
	source := sources[0]
	original := repositorySource(c.Graph.Seed)
	file := path.Join(source.Name, source.Name+".yaml")
	data := map[string]string{providerValue: original.Name}
	head := manifesttest.ConfigMap(source.Namespace, source.Name, data)
	plan.Schema.Overlays = append(
		plan.Schema.Overlays,
		writeOverlay(plan.Files, headCommit, nil, map[string]string{file: manifesttest.YAML(head)}),
	)
	head.Labels = ownerLabels(
		manifest.NamedResource{Group: manifest.FluxKustomizeDomain, Name: source.Name, Namespace: source.Namespace},
	)
	after := modeledObject(head)
	delta := testutil.UnifiedResource(tb, source.Name, before, after)
	scenario := syncCase()
	scenario.Setup = append(scenario.Setup, testfixture.Operation{Overlay: headCommit})
	command := cliChoice{Entry: c.Graph.Entry, Target: allTarget, Format: yamlFormat}
	var model []CLIProperty
	if len(sources) > 1 {
		tag := plumbing.NewTagReferenceName(original.Name)
		scenario.Setup = append(
			scenario.Setup,
			testfixture.Operation{Submodule: &testfixture.Blob{Commit: baseCommit, Path: original.Name}},
			testfixture.Operation{
				Ref: &testfixture.Reference{Repository: repository, Name: tag.String(), Commit: baseCommit},
			},
		)
		step := command.step(diffVerb, cliScope{})
		step.Invoke.Argv = append(step.Invoke.Argv, baseFlag, tag.Short(), "-o", diffVerb)
		scenario.Steps = append(scenario.Steps, step)
		commit := "@@commit:" + baseCommit + "@@"
		warning := fmt.Sprintf(
			"\n  ⚠ warnings (3)\n    %s\n    [%s] orig snapshot: %s %s: skipping submodule\n      %s, %s\n    %s\n",
			aliasMessage(sources, origSnapshot, path.Join(repoToken, ".flate-base", commit)),
			manifest.WarnSkippedSubmodule,
			source.Kind,
			manifest.BootstrapSourceID.NamespacedName(),
			original.Name,
			commit,
			aliasMessage(sources, currentSnapshot, repoToken),
		)
		model = append(model, CLIProperty{Step: step.ID, Stdout: &delta, Stderr: warning})
	} else {
		c.cache = cacheToken
		for _, id := range []string{source.Name, original.Name} {
			if id == original.Name {
				scenario.Steps = append(scenario.Steps, overlayStep(source.Name, source.Name))
			}
			build := c.invoke(buildVerb+"-"+id, repoToken, buildVerb, allTarget)
			compare := *c
			compare.Format = diffVerb
			diff := compare.invoke(
				diffVerb+"-"+id,
				repoToken,
				diffVerb,
				allTarget,
				baseFlag,
				"@@commit:"+baseCommit+"@@",
			)
			scenario.Steps = append(scenario.Steps, build, diff)
			model = append(
				model,
				CLIProperty{
					Step:      build.ID,
					Format:    c.Format,
					Documents: []map[string]any{after},
					Stderr:    persistenceNotice(),
				},
				CLIProperty{Step: diff.ID, Stdout: &delta, Stderr: persistenceNotice()},
			)
		}
	}
	plan.Schema.Case = scenario
	return model
}

func missingTag(source manifest.NamedResource, tag string) string {
	return fmt.Sprintf(
		"\n    [%s] %s %s: declared source ref cannot be satisfied locally; using normal source fetch\n      tag:%s, ref unavailable in this tree's repository or checkout options require fetching",
		manifest.WarnSourceRefUnavailable,
		source.Kind,
		source.NamespacedName(),
		tag,
	)
}

func sshAddress(tb testing.TB, origin string) string {
	tb.Helper()
	address, err := url.Parse(origin)
	assert.NoError(tb, err)
	address.Scheme, address.User = "ssh", url.User("git")
	return address.String()
}
