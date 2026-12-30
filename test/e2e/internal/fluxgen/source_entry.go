package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSourceEntry distinguishes source-root ownership from accidental checkout fallback by a chart source.
func GenerateSourceEntry(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	owner, child := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source := repositorySource(seed)
	plan := generatedCheckout(seed, source)
	kinds := [...]string{
		sourcev1.GitRepositoryKind,
		sourcev1.GitRepositoryKind,
		sourcev1.OCIRepositoryKind,
		sourcev1.HelmRepositoryKind,
		sourcev1.BucketKind,
	}
	mode := seed % uint64(len(kinds))
	source.Kind = kinds[mode]
	if source.Kind != sourcev1.GitRepositoryKind {
		source.Name = child.Name
		return plan, c.unresolvedEntry(plan, &owner, source)
	}
	owner.Namespace, owner.Path = source.Namespace, ""
	parent := fluxKustomization(&owner, source)
	if mode != 0 {
		parent.Spec.Path = ""
	}
	parent.Spec.TargetNamespace = child.Namespace
	parent.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: c.Graph.Value}}
	nested := fluxKustomization(&child, source)
	config := manifesttest.ConfigMap("", owner.Name, map[string]string{providerValue: "${" + providerValue + "}"})
	payload := manifesttest.ConfigMap("", child.Name, nil)
	file, declaration := owner.Name+".yaml", child.Name+".yaml"
	copyFiles(plan.Files, repository, map[string]string{
		path.Join(c.Graph.Entry, file):     manifesttest.YAML(parent),
		kustFile:                           manifesttest.Resources(file, declaration),
		file:                               manifesttest.YAML(config),
		declaration:                        manifesttest.YAML(nested),
		path.Join(child.Path, kustFile):    manifesttest.Resources(declaration),
		path.Join(child.Path, declaration): manifesttest.YAML(payload),
	})
	plan.Schema.Source.Choices = manifesttest.JSON(parent).Raw
	scoped := c.invoke(owner.Name, repoToken, buildVerb, "ks", owner.Name)
	all := c.invoke(allTarget, repoToken, buildVerb, allTarget)
	plan.Schema.Case = syncCase(scoped, all)
	config.Namespace, config.Labels = child.Namespace, ownerLabels(owner.identity())
	config.Data[providerValue] = c.Graph.Value
	nested.Labels, payload.Labels = config.Labels, ownerLabels(child.identity())
	docs := []map[string]any{modeledObject(config), modeledObject(nested), modeledObject(payload)}
	return plan, []CLIProperty{
		{Step: scoped.ID, Format: c.Format, Documents: docs[:2]},
		{Step: all.ID, Format: c.Format, Documents: docs},
	}
}

func (c *composition) unresolvedEntry(
	plan *testfixture.Generated,
	owner *Owner,
	source manifest.NamedResource,
) []CLIProperty {
	seed := c.Graph.Seed
	owner.Path = source.Name
	plan.Schema.Source.Choices = manifesttest.JSON([]any{source, owner}).Raw
	payload := manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: c.Graph.Value})
	filename := owner.Name + ".yaml"
	files := map[string]string{
		path.Join(owner.Path, kustFile): manifesttest.Resources(filename),
		path.Join(owner.Path, filename): manifesttest.YAML(payload),
	}
	chart := valueChart(source.Name, owner.Namespace, "1.0."+strconv.FormatUint(seed, 10), false)
	chart.Templates[0].Data = []byte(manifesttest.YAML(payload))
	writeChart(files, "", chart)
	directoryComparison(plan, c.Graph.Entry, files, files)
	scenario := syncCase()
	buildResult := CLIProperty{Format: c.Format}
	diffResult := CLIProperty{Stdout: new(string)}
	if source.Kind == sourcev1.BucketKind {
		buildResult.Documents = []map[string]any{configMapModel(owner.identity(), payload.Name, payload.Data)}
	} else {
		release := testutil.HelmReleaseID(owner.Namespace, owner.Name)
		buildResult.Code, buildResult.Stderr = 1, missingSourceDiagnostic(source, release, false)
		diffResult.Code, diffResult.Stderr = 1, missingSourceDiagnostic(source, release, true)
	}
	current := []string{repoToken, baselineToken}
	properties := []CLIProperty{buildResult, buildResult, diffResult}
	models := make([]CLIProperty, 0, len(properties)*len(current))
	for side, dir := range []string{repository, baseline} {
		declaration := path.Join(dir, c.Graph.Entry, filename)
		interval := time.Minute + time.Duration(side)*time.Minute
		if source.Kind == sourcev1.BucketKind {
			ks := fluxKustomization(owner, source)
			ks.Spec.Interval.Duration = interval
			plan.Files[declaration] = manifesttest.YAML(ks)
		} else {
			hr := testutil.HelmRelease(owner.Name, owner.Namespace, "./"+owner.Path, source)
			hr.Spec.Interval.Duration = interval
			plan.Files[declaration] = manifesttest.YAML(hr)
		}
		orig := path.Join(current[1-side], c.Graph.Entry)
		full := c.invoke(dir, current[side], buildVerb, allTarget)
		changed := c.invoke(dir+buildVerb, current[side], buildVerb, allTarget, "--path-orig", orig)
		command := *c
		command.Format = diffVerb
		diff := command.invoke(dir+diffVerb, current[side], diffVerb, allTarget, "--path-orig", orig)
		diff.Invoke.ProbeExits = [2]int{buildResult.Code, buildResult.Code}
		for i, step := range []testfixture.Step{full, changed, diff} {
			properties[i].Step = step.ID
			step.Invoke.Code = new(properties[i].Code)
			scenario.Steps = append(scenario.Steps, step)
		}
		models = append(models, properties...)
	}
	plan.Schema.Case = scenario
	return models
}

func missingSourceDiagnostic(source, consumer manifest.NamedResource, diff bool) string {
	required := consumer.NamespacedName()
	reason := "dependencies failed: " + source.String() + ": dependency not found"
	blocked := 1
	if source.Kind == sourcev1.HelmRepositoryKind {
		// A chart template also creates a HelmChart. The CLI attributes both failures to the release.
		name := consumer.Kind + " " + required
		required = name + ", " + name
		reason = "dependencies failed: " + consumer.String() + ": " + reason
		blocked++
	}
	row := func(prefix string) string { return "\n" + missingInputRow(prefix, source, required) }
	if !diff {
		return row("") + fmt.Sprintf("\n  ✗ 1 failed · %d blocked\n", blocked)
	}
	return row(origSnapshot) + row(currentSnapshot) + fmt.Sprintf(
		"\n  ⚠ warnings (1)\n    [%s] %s %s: 0 objects withheld; diff suppressed (failed on both sides: orig: %s; current: %s)\n\n  ✗ 2 failed · %d blocked\n",
		manifest.WarnDiffSuppressed,
		consumer.Kind,
		consumer.NamespacedName(),
		reason,
		reason,
		blocked+blocked,
	)
}
