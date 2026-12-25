package fluxgen

import (
	"cmp"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateReleaseScope compares a direct HelmRelease with one selected through an artifact path pattern.
func GenerateReleaseScope(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	graph := ArtifactValues(seed)
	edge := graph.Placements[0]
	owner, direct := graph.Owners[edge.Subject], graph.Owners[edge.Peer]
	direct.Namespace = owner.Namespace
	source := repositorySource(seed)
	entry := source.Name
	chartDir := path.Join(chartutil.ChartsDir, source.Name)
	owner.Path = path.Join(entry, owner.Namespace, owner.Name, direct.Name)
	generated := testutil.HelmRelease(owner.Name, owner.Namespace, chartDir, source)
	sibling := testutil.HelmRelease(direct.Name, direct.Namespace, chartDir, source)
	edited := generated.DeepCopy()
	edited.Spec.TargetNamespace = direct.Name
	if seed&1 != 0 {
		edited.Spec.ReleaseName = source.Name
	}
	const gitPackage = 2
	var files map[string]string
	var parents []map[string]any
	if seed&gitPackage == 0 {
		files = releasePackages(&owner, source, generated, sibling)
	} else {
		owner.Path = path.Join(owner.Namespace, owner.Name, source.Name)
		direct.Path = path.Join(direct.Namespace, direct.Name, source.Name)
		files = make(map[string]string)
		parents = releaseOwners(files, source, []Owner{owner, direct}, []*helmv2.HelmRelease{generated, sibling})
	}
	chart := valueChart(source.Name, owner.Namespace, "1.0."+strconv.FormatUint(seed, 10), false)
	chart.Templates[0].Data = []byte(
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"{{ .Release.Namespace }}",
				"{{ .Release.Name }}",
				map[string]string{providerValue: graph.Value},
			),
		),
	)
	writeChart(files, chartDir, chart)
	plan := graph.releaseFixture(tb, &owner, files, []*helmv2.HelmRelease{generated, edited, sibling})
	roster := releaseRoster(tb, generated, []string{owner.Name, direct.Name})
	publisher := manifest.NamedResource{Group: helmv2.GroupVersion.Group, Name: owner.Name, Namespace: owner.Namespace}
	cm := func(ns, name string) []map[string]any {
		doc := manifesttest.ConfigMap(ns, name, map[string]string{providerValue: graph.Value})
		doc.Labels = ownerLabels(publisher)
		return []map[string]any{modeledObject(doc)}
	}
	target := edited.Spec.TargetNamespace
	release := cmp.Or(edited.Spec.ReleaseName, target+"-"+owner.Name)
	origin := ChartOrigin{Source: source, Name: path.Base(chartDir), Versions: []string{chart.Metadata.Version}}
	doc := origin.inventory(&owner)
	doc["targetNamespace"], doc["releaseName"] = target, release
	generated.Labels, edited.Labels = ownerLabels(owner.identity()), ownerLabels(owner.identity())
	before := append(cm(owner.Namespace, owner.Name), modeledObject(generated))
	after := append(cm(target, release), modeledObject(edited))
	category := releaseSteps(&owner, entry)
	plan.Schema.Case = category
	models := []CLIProperty{
		roster[getVerb],
		{Step: buildVerb, Format: yamlFormat, Documents: before[:1]},
		roster[testVerb],
		{Step: "projection", Format: yamlFormat, Documents: []map[string]any{doc}},
		{Step: "target", Format: yamlFormat, Documents: after[:1]},
		{Step: manifest.KindConfigMap, Format: yamlFormat, Documents: after[:1]},
		{Step: manifest.KindHelmRelease, Format: yamlFormat, Documents: after[:1]},
		{Step: "forward", Before: before, Documents: after},
		{Step: "reverse", Before: after, Documents: before},
	}
	if parents != nil {
		sibling.Labels = ownerLabels(direct.identity())
		peer := manifest.NamedResource{Group: helmv2.GroupVersion.Group, Name: direct.Name, Namespace: direct.Namespace}
		common := append(
			slices.Clone(parents),
			modeledObject(sibling),
			configMapModel(peer, direct.Name, map[string]string{providerValue: graph.Value}),
		)
		models = releaseBuilds(
			&plan.Schema.Case,
			entry,
			models,
			[3][]map[string]any{append(before, common...), append(after, common...), append(after, parents...)},
		)
	}
	return plan, models
}

func releaseBuilds(
	c *testfixture.Case,
	entry string,
	models []CLIProperty,
	snapshots [3][]map[string]any,
) []CLIProperty {
	choice := cliChoice{Entry: entry, Target: allTarget, Format: yamlFormat}
	for i, id := range []string{"base", "head", "selected"} {
		step := choice.build()
		step.ID = id
		model := CLIProperty{Step: id, Format: yamlFormat, Documents: snapshots[i]}
		if i == 0 {
			c.Steps = slices.Insert(c.Steps, 0, step)
			models = slices.Insert(models, 0, model)
			continue
		}
		if id == "selected" {
			step.Invoke.Argv = append(step.Invoke.Argv, baseFlag, "HEAD")
		}
		c.Steps = append(c.Steps, step)
		models = append(models, model)
	}
	return models
}

func releaseSteps(owner *Owner, entry string) testfixture.Case {
	hr := cliChoice{
		Entry:  entry,
		Target: "hr",
		Scope:  cliScope{Name: owner.Name, Namespace: owner.Namespace},
		Format: yamlFormat,
	}
	listed := hr.step(getVerb, cliScope{})
	named := hr.build()
	inventory := hr.get()
	inventory.ID = "projection"
	full := hr.build()
	full.ID = "target"
	changed := func(id, target string) testfixture.Step {
		choice := cliChoice{Entry: entry, Target: target, Format: yamlFormat}
		step := choice.build()
		step.ID = id
		step.Invoke.Argv = append(step.Invoke.Argv, baseFlag, "HEAD", "--only-kinds", manifest.KindConfigMap)
		return step
	}
	compare := composition{Graph: Spec{Entry: entry}, Format: jsonFormat}
	forward := compare.invoke("forward", repoToken, diffVerb, allTarget, "--path-orig", path.Join(baselineToken, entry))
	reverse := compare.invoke("reverse", baselineToken, diffVerb, allTarget, "--path-orig", path.Join(repoToken, entry))
	return syncCase(
		listed,
		named,
		hr.step(testVerb, cliScope{}),
		overlayStep(owner.Name, owner.Name),
		inventory,
		full,
		changed(manifest.KindConfigMap, allTarget),
		changed(manifest.KindHelmRelease, hr.Target),
		forward,
		reverse,
	)
}

func releaseRoster(
	tb testing.TB,
	release *helmv2.HelmRelease,
	names []string,
) map[string]CLIProperty {
	tb.Helper()
	const gutter = 4
	namespace := release.Namespace
	source := release.Spec.Chart.Spec.SourceRef
	chartDir := release.Spec.Chart.Spec.Chart
	slices.Sort(names)
	var rows, roster strings.Builder
	table := tabwriter.NewWriter(&rows, 0, 0, gutter, ' ', 0)
	fmt.Fprintln(table, "NAMESPACE\tNAME\tCHART\tVERSION\tSOURCE")
	for _, name := range names {
		fmt.Fprintf(
			table,
			"%s\t%s\t%s-%s/%s\t*\t%s\n",
			namespace,
			name,
			source.Namespace,
			source.Name,
			chartDir,
			source.Name,
		)
		fmt.Fprintf(&roster, "\n  ✓  HelmRelease  %s/%s", namespace, name)
	}
	assert.NoError(tb, table.Flush())
	fmt.Fprintf(&roster, "\n\n  ✓ %d passed   <DUR>\n", len(names))
	return map[string]CLIProperty{
		getVerb:  {Step: getVerb, Stdout: new(rows.String())},
		testVerb: {Step: testVerb, Stdout: new(roster.String())},
	}
}

func releaseOwners(
	files map[string]string,
	source manifest.NamedResource,
	owners []Owner,
	releases []*helmv2.HelmRelease,
) []map[string]any {
	root := Owner{Name: source.Name, Namespace: source.Namespace, Path: owners[0].Namespace}
	files[path.Join(source.Name, source.Name+".yaml")] = manifesttest.Manifests(
		localGitRepository(source),
		fluxKustomization(&root, source),
	)
	docs := make([]map[string]any, 0, len(owners))
	resources := make([]string, 0, len(owners))
	for i, owner := range owners {
		ks := fluxKustomization(&owner, source)
		ks.Spec.TargetNamespace = owner.Namespace
		file := owner.Name + ".yaml"
		resources = append(resources, path.Join(owner.Name, file))
		files[path.Join(root.Path, owner.Name, file)] = manifesttest.YAML(ks)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(owner.Path, file)] = manifesttest.YAML(releases[i])
		ks.Labels = ownerLabels(root.identity())
		docs = append(docs, modeledObject(ks))
	}
	files[path.Join(root.Path, kustFile)] = manifesttest.Resources(resources...)
	return docs
}

func releasePackages(
	owner *Owner,
	source manifest.NamedResource,
	generated, sibling *helmv2.HelmRelease,
) map[string]string {
	entry := source.Name
	tenant := path.Join(entry, owner.Namespace)
	pattern := path.Join(entry, tenantCapture, "{release}")
	generator := artifactGenerator(source, source, pattern+"/**")
	generator.Spec.PathPattern = "@" + source.Name + "/" + pattern
	out := &generator.Spec.OutputArtifacts[0]
	out.Name, out.Namespace, out.OriginRevision = "{release}", tenantCapture, "@"+source.Name
	app := fluxKustomization(owner, artifactSource(owner))
	app.Spec.TargetNamespace = owner.Namespace
	declaration := path.Join(owner.Name, owner.Name+".yaml")
	direct := sibling.Name + ".yaml"
	return map[string]string{
		path.Join(entry, source.Namespace, kustFile):            manifesttest.Resources(source.Name + ".yaml"),
		path.Join(entry, source.Namespace, source.Name+".yaml"): manifesttest.YAML(generator),
		path.Join(tenant, kustFile):                             manifesttest.Resources(declaration, direct),
		path.Join(tenant, direct):                               manifesttest.YAML(sibling),
		path.Join(tenant, declaration):                          manifesttest.YAML(app),
		path.Join(owner.Path, owner.Name+".yaml"):               manifesttest.YAML(generated),
	}
}

func (s *Spec) releaseFixture(
	tb testing.TB,
	owner *Owner,
	files map[string]string,
	releases []*helmv2.HelmRelease,
) *testfixture.Generated {
	tb.Helper()
	seed := s.Seed
	source := repositorySource(seed)
	choices := manifesttest.JSON(releases).Raw
	plan := generatedCheckout(seed, source)
	plan.Schema.Source.Choices = choices
	plan.Schema.Repositories = append(plan.Schema.Repositories, testfixture.Repository{
		Name: baseline, Directory: baseline, Remotes: plan.Schema.Repositories[0].Remotes,
	})
	copyFiles(plan.Files, baseline, files)
	copyFiles(plan.Files, repository, files)
	modified := path.Join(owner.Path, owner.Name+".yaml")
	plan.Schema.Overlays = []testfixture.Overlay{
		writeOverlay(
			plan.Files,
			owner.Name,
			map[string]string{modified: files[modified]},
			map[string]string{modified: manifesttest.YAML(releases[1])},
		),
	}

	return plan
}
