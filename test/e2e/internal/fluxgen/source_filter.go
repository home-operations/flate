package fluxgen

import (
	"path"
	"strconv"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSourceFilter checks the same package from a tagged peer or the bootstrapped working tree.
func GenerateSourceFilter(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		_ = iota
		explicit
		excluded
		checkout
		variants
	)
	mode := seed % variants
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	owner := c.Graph.Owners[edge.Subject]
	source := repositorySource(seed)
	owner.Namespace = source.Namespace
	plan := generatedCheckout(seed, source)
	source.Name = c.Graph.Owners[edge.Peer].Name
	version := "1.0." + strconv.FormatUint(seed, 10)
	chart := ChartOrigin{Source: source, Name: owner.Name, Versions: []string{version}}
	file := path.Join(owner.Path, owner.Name+".yaml")
	drop := path.Join(owner.Path, source.Name+".yaml")
	declaration := path.Join(repository, c.Graph.Entry, source.Name+".yaml")
	selected := manifesttest.ConfigMap(source.Namespace, owner.Name, map[string]string{providerValue: c.Graph.Value})
	rejected := manifesttest.ConfigMap(source.Namespace, source.Name, selected.Data)
	var step testfixture.Step
	var documents []map[string]any
	if mode == checkout {
		chart.Source.Kind = sourcev1.OCIRepositoryKind
		root := Owner{Name: source.Name, Namespace: source.Namespace, Path: c.Graph.Entry}
		oci := chart.ociRepository()
		oci.Spec.Ignore = new("/" + drop)
		plan.Files[declaration] = manifesttest.Manifests(
			oci,
			fluxKustomization(&root, chart.Source),
			fluxKustomization(&owner, chart.Source),
		)
		plan.Files[path.Join(repository, file)] = manifesttest.YAML(selected)
		plan.Files[path.Join(repository, drop)] = manifesttest.YAML(rejected)
		step = c.invoke(buildVerb, repoToken, buildVerb, allTarget, "--only-kinds", manifest.KindConfigMap)
		documents = append(documents, configMapModel(owner.identity(), owner.Name, selected.Data))
	} else {
		consumer := fluxKustomization(&owner, source)
		if mode != explicit {
			consumer.Spec.Path = ""
		}
		tag := "v" + version
		git := gitRepository(source, gitURL(source, "git"), &sourcev1.GitRepositoryRef{Tag: tag})
		publishGit(plan, git, plumbing.NewTagReferenceName(tag), nil)
		crd := owner.customDefinition()
		plan.Files[path.Join(source.Name, file)] = manifesttest.YAML(crd)
		plan.Files[path.Join(source.Name, drop)] = manifesttest.YAML(rejected)
		ignore := "/*\n"
		if mode != excluded {
			ignore += "!" + file + "\n"
			documents = append(documents, owner.ownedDocument(tb, crd))
		}
		git.Spec.Ignore = &ignore
		plan.Files[declaration] = manifesttest.Manifests(git, consumer)
		step = c.invoke(buildVerb, repoToken, buildVerb, "ks", owner.Name, "--git-depth", "0", "--skip-kinds", "")
	}
	plan.Schema.Case = syncCase(step)
	choices := manifesttest.JSON([]any{mode, owner, chart.Source}).Raw
	plan.Schema.Source.Choices = choices
	r := cliRun{plan: plan, command: cliChoice{Entry: c.Graph.Entry, Target: allTarget}}
	r.want = []CLIProperty{{Step: step.ID, Format: c.Format, Documents: documents}}
	if mode == explicit {
		want := &CLIProperty{Stdout: passedTests(owner.identity(), source)}
		r.invoke(r.command.step(testVerb, cliScope{}), want)
		r.command.cache = repository
		r.cached(r.command.step(testVerb, cliScope{}), want)
	}
	return plan, r.want
}
