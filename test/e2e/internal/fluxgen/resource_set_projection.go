package fluxgen

import (
	"encoding/base64"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"
	"text/tabwriter"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *resourceSetLayout) releases(tb testing.TB, plan *testfixture.Generated) []CLIProperty {
	tb.Helper()
	files := make(map[string]string)
	tenant := l.Tenants[0]
	entry := path.Join(l.Directory, l.Owner.Name+".yaml")
	files[entry] = manifesttest.YAML(fluxKustomization(&l.Owner, l.Source))
	chartDir := path.Join(chartutil.ChartsDir, l.Provider)
	version := fmt.Sprintf("1.0.%d", tenant.Replicas)
	chart := valueChart(l.Provider, l.TargetNamespace, version, false)
	writeChart(files, chartDir, chart)
	release := testutil.HelmRelease(tenant.Name, l.TargetNamespace, chartDir, l.Source)
	value := base64.RawURLEncoding.EncodeToString(l.Payload)
	data := map[string]string{providerValue: value}
	release.Spec.Values = manifesttest.JSON(data)
	id := testutil.HelmReleaseID(release.Namespace, release.Name)
	rendered := configMapModel(id, l.Provider, data)
	command := cliChoice{Entry: l.Directory, Target: allTarget, Format: jsonFormat, cache: l.Owner.Name}
	run := cliRun{plan: plan, command: command}
	if l.Child == nil {
		set := operatorSetObject(l.Set, l.Owner.Namespace)
		set.Spec.Resources = setTemplates(release)
		keep := manifesttest.ConfigMap(l.Owner.Namespace, l.Provider, nil)
		files[path.Join(l.Owner.Path, keep.Name+".yaml")] = manifesttest.YAML(keep)
		after := maps.Clone(files)
		files[path.Join(l.Owner.Path, l.Set+".yaml")] = manifesttest.YAML(set)
		forward := directoryComparison(plan, l.Directory, files, after)
		release.Labels = l.tenantMetadata(l.Set).Labels
		published := modeledObject(release)
		declaration := l.Owner.ownedDocument(tb, set)
		run.command.root = baselineToken
		docs := []map[string]any{l.Owner.ownedDocument(tb, keep), published, declaration, rendered}
		run.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs)})
		named := run.command
		named.Target = "hr"
		named.Scope = cliScope{Name: id.Name, Namespace: id.Namespace}
		run.invoke(named.build(), &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{rendered})})
		l.releaseChanges(tb, &run, forward, []map[string]any{rendered, published, declaration})
		return run.want
	}
	ownerDocs := l.projectChild(tb, files, entry)
	files[path.Join(l.Child.Path, release.Name+".yaml")] = manifesttest.YAML(release)
	copyFiles(plan.Files, repository, files)
	body := cliModelYAML(
		tb,
		[]map[string]any{l.Child.ownedDocument(tb, release)},
	) + cliModelYAML(
		tb,
		[]map[string]any{rendered},
	)
	if l.AtEntry {
		body += cliModelYAML(tb, ownerDocs)
	} else {
		body = cliModelYAML(tb, ownerDocs) + body
	}
	run.command.Format = yamlFormat
	run.build(nil, "", &CLIProperty{Stdout: new(body)})
	run.command.Target = "hr"
	run.command.Scope = cliScope{Name: id.Name, Namespace: id.Namespace}
	run.build(nil, "", &CLIProperty{Stdout: new(cliModelYAML(tb, []map[string]any{rendered}))})
	l.relayRoster(tb, &run, release)
	return run.want
}

func (l *resourceSetLayout) projectChild(tb testing.TB, files map[string]string, entry string) []map[string]any {
	tb.Helper()
	child := fluxKustomization(l.Child, l.Source)
	file := path.Join(l.Owner.Path, l.Set+".yaml")
	if l.Plain {
		files[file] = manifesttest.YAML(child)
		return []map[string]any{l.Owner.ownedDocument(tb, child)}
	}
	set := operatorSetObject(l.Set, l.Owner.Namespace)
	set.Spec.ResourcesTemplate = manifesttest.YAML(child)
	child.Labels = l.tenantMetadata(l.Set).Labels
	if l.AtEntry {
		files[entry] = manifesttest.YAML(set)
		return []map[string]any{modeledObject(child)}
	}
	files[file] = manifesttest.YAML(set)
	return []map[string]any{modeledObject(child), l.Owner.ownedDocument(tb, set)}
}

func (l *resourceSetLayout) relayRoster(tb testing.TB, run *cliRun, release *helmv2.HelmRelease) {
	tb.Helper()
	id := testutil.HelmReleaseID(release.Namespace, release.Name)
	selected := releaseRoster(tb, release, []string{id.Name})
	for _, verb := range []string{getVerb, testVerb} {
		row := selected[verb]
		run.invoke(run.command.step(verb, cliScope{}), &row)
	}
	owners := []*Owner{l.Child}
	if !l.AtEntry {
		owners = append(owners, &l.Owner)
	}
	slices.SortFunc(owners, func(a, b *Owner) int { return a.identity().Compare(b.identity()) })
	const gutter = 4
	var get strings.Builder
	table := tabwriter.NewWriter(&get, 0, 0, gutter, ' ', 0)
	fmt.Fprintln(table, "NAMESPACE\tNAME\tPATH")
	ids := make([]manifest.NamedResource, 0, len(owners)+1)
	for _, owner := range owners {
		fmt.Fprintf(table, "%s\t%s/%s\t./%s\n", owner.Namespace, manifest.KindKustomization, owner.Name, owner.Path)
		ids = append(ids, owner.identity())
	}
	assert.NoError(tb, table.Flush())
	run.command.Target = allTarget
	ids = append(ids, id)
	run.invoke(run.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(ids...)})
	rows := *releaseRoster(tb, release, []string{id.Kind + "/" + id.Name})[getVerb].Stdout
	run.invoke(run.command.step(getVerb, cliScope{}), &CLIProperty{Stdout: new(get.String() + "\n" + rows)})
}

func (l *resourceSetLayout) releaseChanges(tb testing.TB, run *cliRun, forward comparisonInput, docs []map[string]any) {
	tb.Helper()
	reverse := comparisonInput{flag: "--path-orig=" + path.Join(repoToken, l.Directory)}
	for i, route := range []comparisonInput{forward, reverse} {
		run.command.root = []string{repoToken, baselineToken}[i]
		report := diffReport{Suppressed: []diff.Suppression{}}
		for j, doc := range docs {
			resource := manifest.DocIdentity(doc)
			p := diff.Parent{NamedResource: l.Owner.identity(), Path: l.Owner.Path}
			if j == 0 {
				p = diff.Parent{NamedResource: testutil.HelmReleaseID(l.TargetNamespace, l.Tenants[0].Name)}
			}
			delta := diff.Change{
				Parent:     p,
				APIVersion: manifest.DocAPIVersion(doc),
				Kind:       resource.Kind,
				Namespace:  resource.Namespace,
				Name:       resource.Name,
			}
			if i == 0 {
				delta.Status, delta.Old = diff.StatusRemoved, manifesttest.JSON(doc).Raw
			} else {
				delta.Status, delta.New = "added", manifesttest.JSON(doc).Raw
			}
			report.Changes = append(report.Changes, delta)
		}
		run.invoke(run.command.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
	}
}
