package fluxgen

import (
	"path"
	"strconv"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *releaseRun) applicationHistory(tb testing.TB, layout uint64, cleanup ApplicationCleanup) {
	tb.Helper()
	r.source = manifest.BootstrapSourceID
	r.command.Target, r.command.root = allTarget, "."
	r.peer.Namespace = r.source.Namespace
	r.release.Spec.Chart.Spec.SourceRef.Namespace = r.source.Namespace
	r.release.Spec.Chart.Spec.SourceRef.Name = r.source.Name
	r.command.Entry = path.Join(r.command.Entry, r.peer.Name)
	schema := &r.plan.Schema
	schema.Repositories[0] = fixtureRepository(r.source)
	schema.Case.Directory = repoToken
	schema.Source.Choices = manifesttest.JSON(
		map[string]any{
			"history": layout,
			"cleanup": cleanup,
			"app":     r.id(),
			"parent":  r.peer.identity(),
			"sync":    r.syncRoot(),
		},
	).Raw
	files := make(map[string]string)
	installer := r.applicationInstaller(files, layout == RootApplication)
	route, base := baseRoute(), headCommit
	switch layout {
	case restoreApplication:
		route.flag, base = baseFlag+"=@@commit:"+headCommit+"@@", baseCommit
	case RootApplication:
		route.flag, r.command.Entry = baseFlag+"="+plumbing.HEAD.String()+"^", "."
	}
	changes, sibling := r.applicationMembers(tb, files, layout == restoreApplication, cleanup)
	schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	if layout == RootApplication {
		schema.Commits[0].Refs, schema.Commits[1].Refs = nil, schema.Commits[0].Refs
		schema.Case.ReuseCache = true
	}
	schema.Case.Setup = []testfixture.Operation{{Commit: base}}
	report := diffReport{Changes: changes, Suppressed: []diff.Suppression{}}
	r.invoke(
		r.command.diff(route, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report), Stderr: persistenceNotice(installer.history...)},
	)
	if layout == removeApplication {
		r.installerScope(tb, sibling, &installer)
	}
}

func (r *releaseRun) installerScope(tb testing.TB, owner *Owner, installer *installerModel) {
	tb.Helper()
	cm := manifesttest.ConfigMap(owner.Namespace, r.value, nil)
	before := owner.ownedDocument(tb, cm)
	cm.Data = map[string]string{providerValue: r.peer.Name}
	r.edit(path.Join(owner.Path, owner.Name+".yaml"), manifesttest.YAML(cm))
	after := owner.ownedDocument(tb, cm)
	operator := testutil.KustomizationID(system, r.value+"-"+r.source.Name)
	r.command.Format = jsonFormat
	const kinds = manifest.KindConfigMap + "," + fluxopv1.FluxInstanceKind
	r.build(nil, kinds, &CLIProperty{
		Documents: []map[string]any{configMapModel(operator, r.source.Name, nil), after, installer.instance},
		Stderr:    persistenceNotice(installer.conflict),
	})
	base := comparisonInput{flag: baseFlag + "=HEAD"}
	parent := diff.Parent{NamedResource: owner.identity(), Path: owner.Path}
	report := diffReport{
		Changes: []diff.Change{documentChange(&parent, before, after)}, Suppressed: []diff.Suppression{},
	}
	r.invoke(r.command.diff(base, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
	r.command.Entry = path.Join(r.command.Entry, r.value)
	r.build(nil, kinds, &CLIProperty{
		Documents: []map[string]any{installer.instance}, Stderr: persistenceNotice(installer.conflict),
	})
	report.Changes = []diff.Change{}
	r.invoke(r.command.diff(base, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
}

type installerModel struct {
	history  []string
	conflict string
	instance map[string]any
}

func (r *releaseRun) applicationInstaller(files map[string]string, recursive bool) installerModel {
	const interval = 10 * time.Minute
	root := r.syncRoot()
	instance := syncInstance(r.plan, r.source, "./"+root.Path)
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + root.Name,
	}
	git := localGitRepository(r.source)
	git.Spec.Reference = nil
	git.Spec.Interval.Duration = interval
	instance.Spec.Sync.Interval = &git.Spec.Interval
	bootstrap := Owner{Name: r.release.Name + "-" + r.value, Namespace: system, Path: path.Join(root.Path, r.value)}
	install := fluxKustomization(&bootstrap, r.source)
	install.Spec.Interval.Duration = interval
	apply := fluxKustomization(&r.peer, r.source)
	apply.Spec.Interval.Duration = interval
	apply.Spec.SourceRef.Namespace, install.Spec.SourceRef.Namespace = "", ""
	apply.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Kind: manifest.KindKustomization},
		Patch:  addPatch("/spec/wait", true),
	}}
	if !recursive {
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: r.source.Name},
			Patch:  addPatch("/spec/prune", true),
		}}}
		operator := Owner{Name: root.Name, Path: path.Join(path.Dir(r.peer.Path), r.value, root.Name)}
		file := operator.Name + ".yaml"
		index := nativeKustomization([]string{file})
		index.Namespace, index.NamePrefix = system, r.value+"-"
		files[path.Join(r.peer.Path, system, kustFile)] = manifesttest.YAML(index)
		files[path.Join(r.peer.Path, system, file)] = manifesttest.YAML(fluxKustomization(&operator, r.source))
		files[path.Join(operator.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(system, operator.Name, nil))
		install.Spec.DependsOn = []kustomizev1.DependencyReference{
			{Name: index.NamePrefix + operator.Name, Namespace: system},
		}
	}
	installer := testutil.HelmRelease(root.Name+"-"+r.value, system, path.Join(chartutil.ChartsDir, r.value), r.source)
	installer.Spec.Chart.Spec.SourceRef.Namespace = ""
	installer.Spec.Interval.Duration = interval
	chart := manifestChart(r.value, "1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10), instance)
	writeChart(files, installer.Spec.Chart.Spec.Chart, chart)
	files[path.Join(bootstrap.Path, r.value+".yaml")] = manifesttest.YAML(installer)
	files[path.Join(root.Path, bootstrap.Name+".yaml")] = manifesttest.YAML(install)
	files[path.Join(root.Path, apply.Name+".yaml")] = manifesttest.YAML(apply)
	id := testutil.HelmReleaseID(system, installer.Name)
	var model installerModel
	if !recursive {
		instance.Labels = ownerLabels(id)
		model.instance = modeledObject(instance)
		model.conflict = producerConflict(id, "", bootstrap.identity(), root.identity().String())
		return model
	}
	files[path.Join(root.Path, root.Name+".yaml")] = manifesttest.YAML(git)
	for _, side := range []string{origSnapshot, currentSnapshot} {
		model.history = append(
			model.history,
			producerConflict(r.source, side, id, root.identity().String()),
			producerConflict(id, side, bootstrap.identity(), root.identity().String()),
		)
	}
	return model
}

func (r *releaseRun) applicationMembers(
	tb testing.TB,
	files map[string]string,
	restore bool,
	cleanup ApplicationCleanup,
) ([]diff.Change, *Owner) {
	tb.Helper()
	hr := r.release
	hr.Spec.Values = nil
	hr.Spec.Chart.Spec.Chart = path.Join(chartutil.ChartsDir, hr.Name)
	const namespace = "{{ .Release.Namespace }}"
	r.chart = manifestChart(hr.Name, r.chart.Metadata.Version, manifesttest.ConfigMap(namespace, hr.Name, nil))
	child := Owner{Name: hr.Name, Namespace: hr.Namespace, Path: path.Join(path.Dir(r.peer.Path), r.value, hr.Name)}
	dir := path.Join(r.peer.Path, child.Namespace)
	neighbor := Owner{Name: r.peer.Name + "-" + r.value, Path: path.Join(path.Dir(r.peer.Path), r.value, r.peer.Name)}
	file, keep := child.Name+".yaml", neighbor.Name+".yaml"
	index := nativeKustomization([]string{file, keep})
	index.Namespace = child.Namespace
	recipe := path.Join(dir, kustFile)
	decl := fluxKustomization(&child, r.source)
	decl.Namespace = ""
	files[path.Join(dir, file)] = manifesttest.YAML(decl)
	files[path.Join(dir, keep)] = manifesttest.YAML(fluxKustomization(&neighbor, r.source))
	neighbor.Namespace = index.Namespace
	files[path.Join(neighbor.Path, keep)] = manifesttest.YAML(manifesttest.ConfigMap(child.Namespace, r.value, nil))
	files[recipe] = manifesttest.YAML(index)
	bundle := ChartOrigin{Source: r.id(), Name: child.Name, Versions: []string{r.value}}
	bundle.Source.Kind = sourcev1.OCIRepositoryKind
	oci := bundle.ociRepository()
	oci.Spec.Reference, oci.Spec.Suspend = nil, true
	files[path.Join(child.Path, file)] = manifesttest.Manifests(hr, oci)
	writeChart(files, hr.Spec.Chart.Spec.Chart, r.chart)
	copyFiles(r.plan.Files, repository, files)
	index.Resources = []string{keep}
	overlay := writeOverlay(r.plan.Files, headCommit, nil, map[string]string{recipe: manifesttest.YAML(index)})
	switch cleanup {
	case DeleteApplication:
		overlay.Operations = []testfixture.Operation{
			{Delete: path.Join(repository, dir, file)},
			{Delete: path.Join(repository, child.Path)},
		}
	case EditRecipeOnly:
	case DeleteDeclaration:
		overlay.Operations = []testfixture.Operation{{Delete: path.Join(repository, dir, file)}}
	case DeletePayload:
		overlay.Operations = []testfixture.Operation{{Delete: path.Join(repository, child.Path, file)}}
	}
	r.plan.Schema.Overlays = []testfixture.Overlay{overlay}
	decl.Namespace, decl.Spec.Wait = child.Namespace, true
	change := func(parent diff.Parent, doc map[string]any) diff.Change {
		if restore {
			return documentChange(&parent, nil, doc)
		}
		return documentChange(&parent, doc, nil)
	}
	publisher := diff.Parent{NamedResource: child.identity(), Path: child.Path}
	output := configMapModel(r.id(), r.chart.Name(), nil)
	changes := []diff.Change{
		change(diff.Parent{NamedResource: r.peer.identity(), Path: r.peer.Path}, r.peer.ownedDocument(tb, decl)),
		change(publisher, child.ownedDocument(tb, hr)), change(publisher, child.ownedDocument(tb, oci)),
	}
	// Without the declaration, the release in a root scan becomes an orphan and keeps its rendered child.
	if r.command.Entry == "." && cleanup == DeleteDeclaration {
		return changes, &neighbor
	}
	return append([]diff.Change{change(diff.Parent{NamedResource: r.id()}, output)}, changes...), &neighbor
}
