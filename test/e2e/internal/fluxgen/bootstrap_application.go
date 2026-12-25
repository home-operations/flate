package fluxgen

import (
	"fmt"
	"path"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func (r *releaseRun) movingApplication(tb testing.TB, operator bool) {
	tb.Helper()
	r.command.Format = yamlFormat
	root := r.syncRoot()
	release := r.release
	installer := testutil.HelmRelease(
		release.Name,
		root.Namespace,
		path.Join(chartutil.ChartsDir, release.Name),
		r.source,
	)
	release.Name = root.Name + "-" + release.Name
	app := Owner{Name: release.Name, Namespace: root.Namespace, Path: r.peer.Path}
	reader := fluxKustomization(&app, r.source)
	git := localGitRepository(r.source)
	git.Spec.Reference = nil
	marker := manifesttest.ConfigMap(root.Namespace, r.value, nil)
	members := []runtime.Object{marker, git, installer, reader}
	file, decl := root.Name+".yaml", reader.Name+".yaml"
	alternate := manifesttest.ConfigMap(root.Namespace, root.Name, nil)
	unused := path.Join(root.Path, r.peer.Name)
	files := map[string]string{
		path.Join(root.Path, kustFile): manifesttest.Resources(file, decl),
		path.Join(root.Path, file):     manifesttest.Manifests(marker, git, installer),
		path.Join(root.Path, decl):     manifesttest.YAML(reader),
		path.Join(r.value, kustFile): manifesttest.Resources(
			file,
		),
		path.Join(r.value, file): manifesttest.YAML(alternate),
		path.Join(unused, kustFile): manifesttest.Resources(
			file,
		),
		path.Join(unused, file): manifesttest.YAML(
			manifesttest.ConfigMap(root.Namespace, r.peer.Name+"-"+r.value, nil),
		),
		path.Join(app.Path, kustFile): manifesttest.Resources(decl),
		path.Join(app.Path, decl):     manifesttest.YAML(release),
	}
	writeChart(files, release.Spec.Chart.Spec.Chart, r.chart)
	copyFiles(r.plan.Files, repository, files)
	render := func(target string, shift bool) []map[string]any {
		docs := r.applicationChart(&root, installer, target, operator)
		var output []map[string]any
		if shift {
			output = root.ownedDocuments(tb, alternate)
		} else {
			output = root.ownedDocuments(tb, members...)
		}
		output = append(output, app.ownedDocument(tb, release))
		output = append(output, docs...)
		value := r.value
		if shift {
			value = r.peer.Name
		}
		output = append(output, configMapModel(r.id(), r.chart.Name(), map[string]string{providerValue: value}))
		if shift {
			for _, obj := range members {
				output = append(output, modeledObject(obj))
			}
		}
		return output
	}
	initial := documentStream(tb, render(root.Path, false))
	var active, moved string
	var notes []string
	if operator {
		id := testutil.HelmReleaseID(installer.Namespace, installer.Name)
		active = persistenceNotice(producerConflict(r.source, "", id, root.identity().String()))
		moved = persistenceNotice(producerConflict(r.source, "", id, fmt.Sprintf("entry path %q", root.Path)))
		for _, side := range []string{sideOrig, sideCurrent} {
			notes = append(notes, producerConflict(r.source, side+" snapshot: ", id, root.identity().String()))
		}
	}
	for range 2 {
		r.build(nil, "", &CLIProperty{Stdout: &initial, Stderr: active})
	}
	r.applicationEdits(tb, &app, reader, notes)
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, render(r.value, true))), Stderr: moved})
	for _, step := range r.plan.Schema.Case.Steps {
		if inv := step.Invoke; inv != nil {
			inv.Argv = append(inv.Argv, "--log-level", "error")
		}
	}
}

func (r *releaseRun) applicationChart(
	root *Owner,
	installer *helmv2.HelmRelease,
	target string,
	operator bool,
) []map[string]any {
	labels := ownerLabels(testutil.HelmReleaseID(installer.Namespace, installer.Name))
	syncer := fluxKustomization(root, r.source)
	syncer.Spec.Path = "./" + target
	var template runtime.Object = syncer
	var docs []map[string]any
	if operator {
		instance := syncInstance(r.plan, r.source, syncer.Spec.Path)
		instance.Spec.Distribution = fluxopv1.Distribution{
			Version:  fluxVersion,
			Registry: r.value + ".invalid/" + r.source.Name,
		}
		template = instance
		git, sync := syncResources(instance, root, r.source)
		published := instance.DeepCopy()
		published.Labels = labels
		docs = []map[string]any{modeledObject(published), syncDeclaration(git), syncDeclaration(sync)}
	} else {
		published := syncer.DeepCopy()
		published.Labels = labels
		docs = []map[string]any{modeledObject(published)}
	}
	chart := manifestChart(installer.Name, r.chart.Metadata.Version, template)
	dir := installer.Spec.Chart.Spec.Chart
	if target == root.Path {
		writeChart(r.plan.Files, path.Join(repository, dir), chart)
	} else {
		r.edit(path.Join(dir, chart.Templates[0].Name), string(chart.Templates[0].Data))
	}
	return docs
}

func (r *releaseRun) applicationEdits(tb testing.TB, app *Owner, reader *kustomizev1.Kustomization, notes []string) {
	tb.Helper()
	route := comparisonInput{flag: baseFlag + "=HEAD"}
	before := app.ownedDocument(tb, r.release)
	first := configMapModel(r.id(), r.chart.Name(), map[string]string{providerValue: r.value})
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.peer.Name})
	after := app.ownedDocument(tb, r.release)
	last := configMapModel(r.id(), r.chart.Name(), map[string]string{providerValue: r.peer.Name})
	file := app.Name + ".yaml"
	r.edit(path.Join(app.Path, file), manifesttest.YAML(r.release))
	delta := testutil.UnifiedResource(
		tb,
		"",
		first,
		last,
	) + "\n" + testutil.UnifiedResource(
		tb,
		app.Path,
		before,
		after,
	)
	for range 2 {
		r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
	}
	root := r.syncRoot()
	prior := root.ownedDocument(tb, reader)
	reader.Spec.Interval.Duration += time.Minute
	r.edit(path.Join(root.Path, file), manifesttest.YAML(reader))
	changes := []diff.Change{
		documentChange(&diff.Parent{NamedResource: r.id()}, first, last),
		documentChange(
			&diff.Parent{NamedResource: root.identity(), Path: root.Path},
			prior,
			root.ownedDocument(tb, reader),
		),
		documentChange(&diff.Parent{NamedResource: app.identity(), Path: app.Path}, before, after),
	}
	report := jsonOutput(tb, diffReport{Changes: changes, Suppressed: []diff.Suppression{}})

	for _, cache := range []string{r.command.cache, r.value} {
		cmd := r.command
		cmd.cache = cache
		for i := range 2 {
			inv := r.invoke(
				cmd.diff(route, jsonFormat),
				&CLIProperty{Stdout: report, Stderr: persistenceNotice(notes...)},
			)
			inv.Cache.Reset = cache != r.command.cache && i == 0
		}
	}
}
