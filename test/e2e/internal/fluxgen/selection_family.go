package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) selectedLineage(tb testing.TB, mode uint64) {
	tb.Helper()
	target, peer := &r.app, &r.peer
	peer.Namespace = peer.Name
	owner := target.identity()
	source := manifest.BootstrapSourceID
	declaration := fluxKustomization(target, source)
	release := testutil.HelmRelease(peer.Name, peer.Namespace, path.Join(peer.Path, peer.Name), source)
	release.Spec.DependsOn = []helmv2.DependencyReference{{Name: r.value}}
	actor := testutil.HelmReleaseID(release.Namespace, release.Name)
	gate := actor
	gate.Name = r.value
	file, member := target.Name+".yaml", peer.Name+".yaml"
	cm := manifesttest.ConfigMap(peer.Namespace, target.Name, map[string]string{providerValue: r.value})
	marker := target.ownedDocument(tb, cm)
	files := map[string]string{
		kustFile:                         manifesttest.Resources(file),
		file:                             manifesttest.YAML(declaration),
		path.Join(target.Path, kustFile): manifesttest.Resources(file),
		path.Join(target.Path, file):     manifesttest.YAML(cm),
	}
	writeChart(
		files,
		release.Spec.Chart.Spec.Chart,
		valueChart(peer.Name, peer.Namespace, fmt.Sprintf("1.0.%d", len(r.value)), false),
	)
	cmd := &r.command
	cmd.Entry, cmd.Format, cmd.Target = ".", jsonFormat, "ks"
	cmd.Scope = cliScope{Name: target.Name, Namespace: target.Namespace}
	r.plan.Schema.Commits = nil
	r.plan.Schema.Case.Setup = nil
	if mode >= failedParent {
		r.selectedPrerequisite(tb, files, release, mode)
		return
	}
	updated := maps.Clone(files)
	docs := r.withDependent(tb, updated, release, mode)
	updated[path.Join(target.Path, kustFile)] = manifesttest.Resources(file, member)
	route := directoryComparison(r.plan, cmd.Entry, files, updated)
	listing := append([]map[string]any{marker}, docs...)
	sortDocuments(listing)
	f := dependencyFailure{inputs: []manifest.NamedResource{gate}, blocked: []string{actor.NamespacedName()}}
	header := f.diagnostic("") + persistenceNotice()
	r.invoke(cmd.build(), &CLIProperty{Code: 1, Stdout: jsonOutput(tb, listing), Stderr: header + f.summary(1)})
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: passedTests(owner), Stderr: header})
	f.report.Suppressed = []diff.Suppression{}
	sortDocuments(docs)
	parent := diff.Parent{NamedResource: owner, Path: target.Path}
	for _, doc := range docs {
		f.report.Changes = append(f.report.Changes, documentChange(&parent, nil, doc))
	}
	stderr := f.diagnostic(currentSnapshot) + persistenceNotice() + f.summary(1)
	inv := r.invoke(
		cmd.diff(route, jsonFormat),
		&CLIProperty{Code: 1, Stdout: jsonOutput(tb, f.report), Stderr: stderr},
	)
	inv.ProbeExits = [2]int{0, 1}
}

func (r *entryScope) withDependent(
	tb testing.TB,
	files map[string]string,
	release *helmv2.HelmRelease,
	mode uint64,
) []map[string]any {
	tb.Helper()
	var child runtime.Object = release
	var descendant map[string]any
	peer := &r.peer
	file := peer.Name + ".yaml"
	switch mode {
	case nestedRelease:
		child = fluxKustomization(peer, manifest.BootstrapSourceID)
		files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(peer.Path, file)] = manifesttest.YAML(release)
	case setRelease:
		set := operatorSetObject(peer.Name, peer.Namespace)
		set.Spec.Resources = setTemplates(release)
		child = set
		release.Labels = ownerLabels(
			manifest.NamedResource{
				Group:     fluxopv1.GroupOwnerLabelResourceSet,
				Name:      set.Name,
				Namespace: set.Namespace,
			},
		)
		descendant = modeledObject(release)
	}
	files[path.Join(r.app.Path, file)] = manifesttest.YAML(child)
	docs := r.app.ownedDocuments(tb, child)
	if descendant != nil {
		docs = append(docs, descendant)
	}
	return docs
}

func (r *entryScope) selectedPrerequisite(
	tb testing.TB,
	files map[string]string,
	release *helmv2.HelmRelease,
	mode uint64,
) {
	tb.Helper()
	target, parent := &r.app, &r.peer
	declared := fluxKustomization(target, manifest.BootstrapSourceID)
	file := target.Name + ".yaml"
	root := fluxKustomization(parent, manifest.BootstrapSourceID)
	files[file] = manifesttest.YAML(root)
	cmd := &r.command
	var all []map[string]any
	want := &CLIProperty{}
	if mode == failedParent {
		missing := r.value + ".yaml"
		files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(file, missing)
		files[path.Join(target.Path, file)] = manifesttest.YAML(release)
		issue := missingEntryResource("./"+parent.Path, missing, false)
		want.Stdout = new("")
		want.Code = 1
		want.Stderr = fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n",
			parent.identity().Kind,
			parent.identity().NamespacedName(),
			issue,
		) + selectionMissReason(
			target.identity().Kind,
			target.Name,
			false,
		) + persistenceNotice() + "\n  ✗ 1 failed\n"
	} else {
		cmd.Scope.Namespace = ""
		declared.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.value)
		supplied := manifesttest.ConfigMap(target.Namespace, r.value, map[string]string{substitutionKey: r.value})
		extra := parent.Name + ".yaml"
		files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(file, extra)
		files[path.Join(parent.Path, extra)] = manifesttest.Manifests(release, supplied)
		files[path.Join(target.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(
				parent.Namespace,
				target.Name,
				map[string]string{providerValue: "${" + substitutionKey + "}"},
			),
		)
		cm := manifesttest.ConfigMap(parent.Namespace, target.Name, map[string]string{providerValue: r.value})
		selected := target.ownedDocuments(tb, cm)
		want.Stdout = jsonOutput(tb, selected)
		all = parent.ownedDocuments(tb, supplied, release, declared)
		all = append(all, selected[0], modeledObject(root))
	}
	files[path.Join(parent.Path, file)] = manifesttest.YAML(declared)
	r.invoke(cmd.build(), want)
	named := *cmd
	if mode != failedParent {
		r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(target.identity())})
		cmd.Target, cmd.Scope = allTarget, cliScope{}
		actor := testutil.HelmReleaseID(release.Namespace, release.Name)
		missing := testutil.HelmReleaseID(release.Namespace, r.value)
		issue := "\n" + missingInputRow("", missing, actor.NamespacedName()) + persistenceNotice() + blockedSummary
		r.invoke(cmd.build(), &CLIProperty{Code: 1, Stdout: jsonOutput(tb, all), Stderr: issue})
	}
	miss := selectionMiss(target.identity().Kind, target.Name, true)
	root.Spec.Suspend = mode == failedParent
	if !root.Spec.Suspend {
		gate := testutil.KustomizationID(parent.Namespace, r.value)
		root.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: gate.Name}}
		failure := dependencyFailure{
			inputs:  []manifest.NamedResource{gate},
			blocked: []string{parent.identity().NamespacedName()},
		}
		const sides = 2
		issues := failure.diagnostic(origSnapshot) + failure.diagnostic(currentSnapshot)
		miss.Stderr = issues + miss.Stderr + failure.summary(sides)
	}
	disabled := maps.Clone(files)
	disabled[file] = manifesttest.YAML(root)
	disabled[path.Join(parent.Path, kustFile)] = manifesttest.Resources(file)
	route := directoryComparison(r.plan, named.Entry, disabled, files)
	r.editFiles(files, disabled)
	r.invoke(named.diff(route, diffVerb), miss)
}
