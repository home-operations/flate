package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) invalidVariable(tb testing.TB, owner *kustomizev1.Kustomization, base map[string]string) {
	tb.Helper()
	cmd := &r.command
	cmd.Target, cmd.Format = allTarget, yamlFormat
	delete(base, kustFile)
	head := maps.Clone(base)
	key := r.peer.Name
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: r.value}}
	head[owner.Name+".yaml"] = manifesttest.Manifests(owner)
	route := directoryComparison(r.plan, cmd.Entry, base, head)
	id := r.app.identity()
	reason := "invalid substitute variable " + key
	detail := map[string]bool{"must match": true}
	row := fmt.Sprintf("%s  %s  %s\n", id.Kind, id.NamespacedName(), reason)
	const failed = "\n  ✗ 1 failed\n"
	r.invoke(
		cmd.build(),
		&CLIProperty{Code: 1, Stdout: new(""), Stderr: "\n  ✗  " + row + persistenceNotice() + failed, Debug: detail},
	)
	tests := "\n  ✗  " + row + "\n  ✗ 0 passed · 1 failed   <DUR>\n"
	r.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &tests, Debug: detail})
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: id, Path: r.app.Path},
		Reason: reason,
		Count:  1,
		Side:   sideCurrent,
	}
	want := withheld(tb, "\n  ✗  current snapshot: "+row, failed, note)
	want.Debug, want.Stdout = detail, new("")
	r.invoke(cmd.diff(route, ""), want).ProbeExits = [2]int{0, 1}
}

func (r *entryScope) entryFilter(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &r.command
	cmd.Target = ""
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	repo := localGitRepository(source)
	filtered := repo.DeepCopy()
	filtered.Spec.Ignore = new("/" + path.Join(cmd.Entry, kustFile))
	side := sideCurrent
	if role == previousFilter {
		side = sideOrig
		repo, filtered = filtered, repo
	}
	file, input := r.app.Name+".yaml", r.peer.Name+".yaml"
	recipe := path.Join(cmd.Entry, kustFile)
	payload := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: r.app.Name})
	files := map[string]string{
		path.Join(cmd.Entry, file):  manifesttest.Manifests(repo),
		path.Join(cmd.Entry, input): manifesttest.Manifests(payload),
	}
	unrelated := r.peer.Name + ".txt"
	if role == builderlessFilter {
		files[unrelated] = r.value
	} else {
		files[recipe] = manifesttest.Resources(file, input)
	}
	copyFiles(r.plan.Files, repository, files)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	if role == currentFilter {
		r.invoke(
			cmd.diff(route, diffVerb),
			&CLIProperty{Stdout: new(""), Stderr: persistenceNotice(unchangedWarnings()...)},
		)
	}
	before := modeledObject(payload)
	payload.Data[providerValue] = r.peer.Name
	after := modeledObject(payload)
	if role == builderlessFilter {
		sourcePath := path.Join(cmd.Entry, file)
		inputPath := path.Join(cmd.Entry, input)
		r.edit(inputPath, manifesttest.Manifests(payload))
		want := CLIProperty{
			Stderr: persistenceNotice(emptyScanWarnings()...),
			Stdout: new(testutil.UnifiedResource(tb, cmd.Entry, before, after)),
		}
		r.invoke(cmd.diff(route, diffVerb), &want)
		for _, ignored := range []string{unrelated, recipe} {
			filtered.Spec.Ignore = new("/" + ignored)
			r.edit(sourcePath, manifesttest.Manifests(filtered))
			r.invoke(cmd.diff(route, diffVerb), &want)
		}
		want.Stdout = new(testutil.UnifiedResource(tb, cmd.Entry, before, nil))
		r.editFiles(files, map[string]string{sourcePath: manifesttest.Manifests(filtered), unrelated: r.value})
		r.invoke(cmd.diff(route, diffVerb), &want)
		filtered.Spec.Ignore = new("/" + inputPath)
		r.editFiles(
			nil,
			map[string]string{sourcePath: manifesttest.Manifests(filtered), inputPath: manifesttest.Manifests(payload)},
		)
		r.invoke(cmd.diff(route, diffVerb), &want)
		return
	}
	r.editFiles(nil, map[string]string{
		path.Join(cmd.Entry, file):  manifesttest.Manifests(filtered),
		path.Join(cmd.Entry, input): manifesttest.Manifests(payload),
	})
	docs := []map[string]any{before, modeledObject(repo)}
	if side == sideOrig {
		docs = []map[string]any{after, modeledObject(filtered)}
	}
	r.filteredEntryFailure(tb, route, side, docs)
}

func (r *entryScope) filteredEntryFailure(tb testing.TB, route comparisonInput, side string, docs []map[string]any) {
	tb.Helper()
	cmd := &r.command
	failure := fmt.Sprintf(
		"flate error: cluster . %s snapshot: entry %q could not be resolved\n",
		side,
		path.Join(repoToken, cmd.Entry),
	)
	inv := r.invoke(
		cmd.diff(route, diffVerb),
		&CLIProperty{Code: 1, Stdout: new(""), Stderr: failure + persistenceNotice()},
	)
	notice := persistenceNotice(emptyScanMessage())
	complete := testfixture.BuildReport{Stdout: *jsonOutput(tb, docs), Stderr: notice}
	empty := testfixture.BuildReport{Stdout: "[]\n", Stderr: notice}
	inv.RejectionBuilds = [2]testfixture.BuildReport{complete, empty}
	if side == sideOrig {
		inv.RejectionBuilds = [2]testfixture.BuildReport{empty, complete}
	}
}

func (r *entryScope) optionalChartInput(tb testing.TB) {
	tb.Helper()
	cmd := &r.command
	cmd.Format = jsonFormat
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	app, peer := r.app, r.peer
	ns := app.Namespace
	chart := path.Join(chartutil.ChartsDir, peer.Name)
	release := testutil.HelmRelease(app.Name, ns, chart, source)
	ref := manifesttest.ConfigMap(
		ns,
		r.value,
		map[string]string{chartutil.ValuesfileName: manifesttest.YAML(map[string]string{providerValue: peer.Name})},
	)
	release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: ref.Name, Optional: true}}
	data := map[string]string{providerValue: app.Name}
	release.Spec.Values = manifesttest.JSON(data)
	set := operatorSetObject(peer.Name, ns)
	set.Spec.ResourcesTemplate = manifesttest.Manifests(release)
	declaration, input := path.Join(cmd.Entry, set.Name+".yaml"), path.Join(cmd.Entry, ref.Name+".yaml")
	base := map[string]string{declaration: manifesttest.Manifests(set), input: manifesttest.Manifests(ref)}
	writeChart(base, chart, valueChart(peer.Name, ns, fmt.Sprintf("1.0.%d", *r.plan.Schema.Source.Seed), false))
	published := release.DeepCopy()
	published.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Namespace: ns, Name: set.Name},
	)
	rendered := configMapModel(testutil.HelmReleaseID(ns, app.Name), peer.Name, data)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
	set.Spec.ResourcesTemplate = manifesttest.Manifests(release)
	head := maps.Clone(base)
	head[declaration], head[input] = manifesttest.Manifests(set), manifesttest.Truncated(ref)
	route := directoryComparison(r.plan, cmd.Entry, base, head)
	control := *cmd
	control.root = baselineToken
	docs := []map[string]any{rendered, modeledObject(ref), modeledObject(published)}
	r.invoke(control.build(), &CLIProperty{Documents: docs})
	parse := fmt.Sprintf("entry %s: document 1: yaml: line 2: did not find expected ',' or '}' (invalid YAML)\n", input)
	failure := "flate error: cluster . current snapshot: " + parse + persistenceNotice()
	debug := map[string]bool{
		"cli: invocation failed": true,
		"required valuesFrom ConfigMap/" + path.Join(ns, ref.Name) + " omitted": false,
	}
	inv := r.invoke(cmd.diff(route, ""), &CLIProperty{Code: 1, Stdout: new(""), Stderr: failure, Debug: debug})
	inv.ProbeExits = [2]int{0, 1}
	inv.RejectionBuilds = [2]testfixture.BuildReport{
		{Stdout: *jsonOutput(tb, docs), Stderr: persistenceNotice()},
		{Stderr: "flate error: " + parse + persistenceNotice()},
	}
}
