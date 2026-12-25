package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) orderedSelection(tb testing.TB, broken bool) {
	tb.Helper()
	app, peer := &r.app, &r.peer
	source := manifest.BootstrapSourceID
	app.Namespace, peer.Namespace = source.Namespace, source.Namespace
	id := testutil.HelmReleaseID(app.Namespace, app.Name)
	dir := path.Join(chartutil.ChartsDir, peer.Name)
	release := testutil.HelmRelease(id.Name, id.Namespace, dir, source)
	reader := declareChart(release)
	remote := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.OCIRepositoryKind,
		Name:      app.Name,
		Namespace: app.Namespace,
	}
	output := app.Name + "-" + peer.Name
	files := r.orderingPeers(release, dir, output)
	if broken {
		release.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{Kind: remote.Kind, Name: remote.Name}
	}
	release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: r.value}}
	inline := manifesttest.YAML(map[string]string{substitutionKey: app.Name})
	cm := manifesttest.ConfigMap(id.Namespace, r.value, map[string]string{chartutil.ValuesfileName: inline})
	selected := fluxKustomization(app, source)
	changes := func(value string) packageState {
		tree := maps.Clone(files)
		selected.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
		tree[path.Join(r.command.Entry, reader.Name+".yaml")] = manifesttest.Manifests(
			reader,
			unavailableChart(remote, r.value),
			selected,
		)
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
		file := release.Name + ".yaml"
		tree[path.Join(app.Path, file)] = manifesttest.Manifests(cm, release)
		tree[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
		return packageState{files: tree, resource: app.ownedDocument(tb, release)}
	}
	base, head := changes(app.Name), changes(r.value)
	r.plan.Schema.Commits = nil
	r.plan.Schema.Case.Setup = []testfixture.Operation{{NoGit: repository}, {NoGit: baseline}}
	route := directoryComparison(r.plan, ".", base.files, head.files)
	cmd := &r.command
	cmd.Entry, cmd.Scope.Name = ".", app.Name
	result := func(value string) map[string]any {
		return configMapModel(id, output, map[string]string{providerValue: value, substitutionKey: app.Name})
	}
	for _, cmd.Target = range []string{"ks", "hr"} {
		delta := testutil.UnifiedResource(tb, app.Path, base.resource, head.resource)
		if cmd.Target == "hr" {
			delta = testutil.UnifiedResource(tb, "", result(app.Name), result(r.value))
		}
		want := &CLIProperty{Stdout: &delta}
		if broken {
			reason := fmt.Sprintf("secret %s/%s not found", id.Namespace, r.value)
			want.Code = 1
			want.Stderr = blockedRow(origSnapshot, reason, remote, id) + blockedRow(currentSnapshot, reason, remote, id)
			var warnings []string
			if cmd.Target == "hr" {
				delta = ""
				note := failedSnapshots(id, "dependencies failed: "+remote.String()+": "+reason)
				warnings = append(warnings, suppressionMessage(&note))
			}
			want.Stderr += persistenceNotice(warnings...) + "\n  ✗ 2 failed · 2 blocked\n"
		}
		r.invoke(cmd.diff(route, diffVerb), want).ProbeExits = [2]int{want.Code, want.Code}
	}
}

func (r *entryScope) orderingPeers(release *helmv2.HelmRelease, dir, output string) map[string]string {
	app, peer := &r.app, &r.peer
	source := manifest.BootstrapSourceID
	files := map[string]string{kustFile: manifesttest.Resources(r.command.Entry)}
	data := map[string]string{providerValue: valueExpression, substitutionKey: "{{ .Values." + substitutionKey + " }}"}
	writeChart(files, dir, configMapChart(output, app.Namespace, fmt.Sprintf("1.0.%d", len(r.value)), data))
	other := Owner{Name: r.value, Namespace: peer.Namespace, Path: r.value}
	entries := []string{app.Name + ".yaml", peer.Name + ".yaml", other.Name + ".yaml"}
	for _, owner := range []*Owner{peer, &other} {
		file := owner.Name + ".yaml"
		declaration := fluxKustomization(owner, source)
		sibling := release.DeepCopy()
		sibling.Name = owner.Name
		objects := []runtime.Object{sibling}
		if owner == peer {
			declaration.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: other.Name}}
			excluded := source
			excluded.Name = peer.Name
			values := manifesttest.ConfigMap(
				peer.Namespace,
				peer.Name,
				map[string]string{
					chartutil.ValuesfileName: manifesttest.YAML(map[string]string{substitutionKey: peer.Name}),
				},
			)
			objects = append(objects, values, localGitRepository(excluded))
		}
		files[path.Join(r.command.Entry, file)] = manifesttest.YAML(declaration)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(app.Name+".yaml", file)
		files[path.Join(owner.Path, file)] = manifesttest.Manifests(objects...)
	}
	files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(entries...)
	for _, kind := range []string{manifest.KindHelmRelease, manifest.KindKustomization} {
		decoy := app.customObject(app.Name)
		decoy.SetKind(kind)
		decoy.SetNamespace(app.Namespace)
		decoy.Object["spec"] = map[string]any{providerValue: peer.Name}
		files[app.Name+kind+".yaml"] = manifesttest.YAML(decoy)
	}
	return files
}
