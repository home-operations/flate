package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) kindPolicy(tb testing.TB, chart bool) {
	tb.Helper()
	a := &r.app
	source := manifest.BootstrapSourceID
	name := a.Name + ".yaml"
	entry := path.Join(r.command.Entry, name)
	parent := diff.Parent{NamedResource: a.identity(), Path: a.Path}
	cm := manifesttest.ConfigMap(a.Namespace, a.Name, map[string]string{providerValue: r.value})
	crd, secret := a.customDefinition(), a.secret()
	snapshot := func(replicas int32) packageState {
		files := map[string]string{}
		deploy := deployment(a.Workload, a.Namespace, r.value)
		deploy.Spec.Replicas = &replicas
		if chart {
			parent = diff.Parent{NamedResource: testutil.HelmReleaseID(a.Namespace, a.Name)}
			dir := path.Join(chartutil.ChartsDir, r.peer.Name)
			release := testutil.HelmRelease(a.Name, a.Namespace, "./"+dir, source)
			files[entry] = manifesttest.Manifests(release)
			version := fmt.Sprintf("1.0.%d", len(a.Name))
			writeChart(files, dir, manifestChart(r.peer.Name, version, deploy, cm, secret, crd))
		} else {
			files[entry] = manifesttest.Manifests(fluxKustomization(a, source))
			files[path.Join(a.Path, kustFile)] = manifesttest.Resources(name)
			files[path.Join(a.Path, name)] = manifesttest.Manifests(deploy, cm, secret, crd)
		}
		deploy.Labels = ownerLabels(parent.NamedResource)
		return packageState{files: files, resource: modeledObject(deploy)}
	}
	count := int32(1 + *r.plan.Schema.Source.Seed%2)
	before, after := snapshot(count), snapshot(count+1)
	route := directoryComparison(r.plan, r.command.Entry, before.files, after.files)
	reverse := comparisonInput{flag: "--path-orig=" + path.Join(repoToken, r.command.Entry)}
	policy := []string{manifest.KindConfigMap, crd.Kind, manifest.KindSecret}
	for offset := range policy {
		order := slices.Concat(policy[offset:], policy[:offset])
		if offset == len(policy)-1 {
			order = slices.Concat(order, order[:offset])
		}
		cmd := r.command
		cmd.Format = jsonFormat
		cmd.Skip.Argument = new(strings.Join(order, ","))
		output := jsonOutput(tb, []map[string]any{after.resource})
		r.cached(cmd.build(), &CLIProperty{Stdout: output})
		changed := cmd.build()
		changed.Invoke.Argv = append(changed.Invoke.Argv, route.flag)
		r.cached(changed, &CLIProperty{Stdout: output})
		left, right := before.resource, after.resource
		for _, comparison := range []comparisonInput{route, reverse} {
			step := cmd.diff(comparison, jsonFormat)
			cmd.Skip.apply(step.Invoke, skipKindsFlag)
			report := diffReport{
				Changes:    []diff.Change{documentChange(&parent, left, right)},
				Suppressed: []diff.Suppression{},
			}
			r.cached(step, &CLIProperty{Stdout: jsonOutput(tb, report)})
			cmd.root = baselineToken
			left, right = right, left
		}
	}
}

func (r *entryScope) namedKindFilter(tb testing.TB) {
	tb.Helper()
	a, cmd := &r.app, r.command
	owner := fluxKustomization(a, manifest.BootstrapSourceID)
	file := a.Name + ".yaml"
	entry, member, recipe := path.Join(cmd.Entry, file), path.Join(a.Path, file), path.Join(a.Path, kustFile)
	config := manifesttest.ConfigMap(a.Namespace, a.Name, map[string]string{a.Name: r.value})
	files := map[string]string{
		entry:  manifesttest.Manifests(owner),
		member: manifesttest.Manifests(config),
		recipe: manifesttest.Resources(file),
	}
	copyFiles(r.plan.Files, repository, files)
	crd := a.customDefinition()
	cmd.Only.Argument = &crd.Kind
	cmd.Format = jsonFormat
	r.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, []string{})})
	empty := &CLIProperty{Stdout: new("")}
	cmd.Format = yamlFormat
	r.invoke(cmd.build(), empty)
	cmd.Target, cmd.Scope.Name = "ks", a.Name
	r.invoke(cmd.build(), empty)
	owner.Spec.Suspend = true
	r.edit(entry, manifesttest.Manifests(owner))
	r.invoke(cmd.build(), empty)
	r.editFiles(nil, map[string]string{entry: files[entry], recipe: manifesttest.Resources()})
	r.invoke(cmd.build(), empty)

	missing := a.identity()
	missing.Name = r.peer.Name
	owner.Spec.Suspend = false
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: missing.Name}}
	r.editFiles(nil, map[string]string{entry: manifesttest.Manifests(owner), recipe: files[recipe]})
	failure := "\n" + missingInputRow("", missing, a.identity().NamespacedName()) + persistenceNotice() + blockedSummary
	r.invoke(cmd.build(), &CLIProperty{Code: 1, Stdout: new(""), Stderr: failure})

	r.editFiles(nil, map[string]string{entry: files[entry], member: manifesttest.Manifests(config, crd)})
	cmd.Target, cmd.Scope.Name = allTarget, ""
	output := new(documentStream(tb, []map[string]any{a.ownedDocument(tb, crd)}))
	for _, policy := range []cliListOption{{}, {Argument: new("")}, {Argument: &crd.Kind}, {Environment: &crd.Kind}} {
		cmd.Skip = policy
		want := empty
		if cmd.prints(crd.Kind) {
			want = &CLIProperty{Stdout: output}
		}
		r.invoke(cmd.build(), want)
	}
}
