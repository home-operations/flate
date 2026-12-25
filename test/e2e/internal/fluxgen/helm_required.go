package fluxgen

import (
	"fmt"
	"path"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *releaseRun) unreadable(tb testing.TB) {
	tb.Helper()
	id := r.id()
	root := Owner{Name: r.source.Name, Namespace: id.Namespace, Path: r.source.Name}
	app := Owner{Name: id.Name, Namespace: id.Namespace, Path: path.Join(root.Path, id.Name, r.peer.Name)}
	peer := r.peer
	peer.Path = path.Join(root.Path, peer.Name, id.Name)
	ks, other := fluxKustomization(&app, r.source), fluxKustomization(&peer, r.source)
	ks.Spec.TargetNamespace, other.Spec.TargetNamespace = id.Namespace, id.Namespace
	ks.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: id.Name}},
	}
	provider := manifesttest.ExternalSecret(id.Namespace, id.Name, id.Name)
	chartDir := r.release.Spec.Chart.Spec.Chart
	sibling := testutil.HelmRelease(peer.Name, peer.Namespace, chartDir, r.source)
	decl := id.Name + ".yaml"
	peerFile := peer.Name + ".yaml"
	file := path.Join(app.Path, decl)
	files := map[string]string{
		path.Join(r.command.Entry, decl): manifesttest.Manifests(
			localGitRepository(r.source),
			fluxKustomization(&root, r.source),
		),
		path.Join(root.Path, kustFile): manifesttest.Resources(decl, peerFile),
		path.Join(root.Path, decl):     manifesttest.YAML(ks),
		path.Join(root.Path, peerFile): manifesttest.YAML(other),
		path.Join(peer.Path, kustFile): manifesttest.Resources(peerFile),
		path.Join(peer.Path, peerFile): manifesttest.YAML(sibling),
		path.Join(app.Path, kustFile):  manifesttest.Resources(decl, peerFile),
		file:                           manifesttest.YAML(r.release),
		path.Join(app.Path, peerFile):  manifesttest.YAML(provider),
	}
	r.chart.Values = map[string]any{providerValue: root.Name}
	reason := r.requiredValue()
	writeChart(files, chartDir, r.chart)
	comparison := directoryComparison(r.plan, r.command.Entry, files, files)
	r.release.Labels = ownerLabels(app.identity())
	before := modeledObject(r.release)
	r.release.Labels = nil
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: ""})
	r.edit(file, manifesttest.YAML(r.release))
	r.release.Labels, sibling.Labels = ownerLabels(app.identity()), ownerLabels(peer.identity())
	after := modeledObject(r.release)
	ks.Labels, other.Labels = ownerLabels(root.identity()), ownerLabels(root.identity())
	provider.SetLabels(ownerLabels(app.identity()))
	full := []map[string]any{
		modeledObject(ks), modeledObject(other), after, modeledObject(provider),
		modeledObject(sibling),
		configMapModel(
			testutil.HelmReleaseID(id.Namespace, peer.Name),
			peer.Name,
			map[string]string{providerValue: root.Name},
		),
	}
	r.command.Target = allTarget
	r.requiredBuilds(reason, full, full[:len(full)-2])
	r.requiredDiff(tb, comparison, reason, &diff.Change{
		Parent:     diff.Parent{NamedResource: app.identity(), Path: app.Path},
		APIVersion: helmv2.GroupVersion.String(),
		Kind:       id.Kind,
		Namespace:  id.Namespace,
		Name:       id.Name,
		Status:     statusChanged,
		Old:        manifesttest.JSON(before).Raw,
		New:        manifesttest.JSON(after).Raw,
	})
}

func (r *releaseRun) requiredBuilds(reason string, full, changed []map[string]any) {
	want := r.failure(reason, substituteWarning(manifest.KindSecret, r.release.Name, ""))
	want.Documents = full
	invoke := r.build(nil, "", want)
	invoke.Argv = append(invoke.Argv, "--allow-missing-kinds", manifest.KindSecret+","+manifest.KindConfigMap)
	want.Documents = changed
	invoke = r.build(nil, "", want)
	invoke.Argv = append(
		invoke.Argv,
		"--allow-missing-kinds",
		manifest.KindSecret+","+manifest.KindConfigMap,
		baseFlag,
		"HEAD",
	)
}

func (r *releaseRun) requiredDiff(
	tb testing.TB,
	comparison comparisonInput,
	reason string,
	change *diff.Change,
) {
	tb.Helper()
	id := r.id()
	for i, root := range []string{repoToken, baselineToken} {
		note := diff.Suppression{Parent: diff.Parent{NamedResource: id}, Side: sideCurrent, Count: 1, Reason: reason}
		exits := [2]int{0, 1}
		if i != 0 {
			note.Side = sideOrig
			change.Old, change.New = change.New, change.Old
			exits = [2]int{1, 0}
		}
		result := diffReport{Changes: []diff.Change{*change}, Suppressed: []diff.Suppression{note}}
		warning := fmt.Sprintf(
			"[%s] %s %s: 1 object not rendered on the %s side; diff suppressed (%s)",
			manifest.WarnDiffSuppressed,
			id.Kind,
			id.NamespacedName(),
			note.Side,
			reason,
		)
		stderr := fmt.Sprintf(
			"\n  ✗  %s snapshot: %s  %s  %s\n%s\n  ✗ 1 failed\n",
			note.Side,
			id.Kind,
			id.NamespacedName(),
			reason,
			persistenceNotice(
				substituteWarning(manifest.KindSecret, r.release.Name, origSnapshot),
				substituteWarning(manifest.KindSecret, r.release.Name, currentSnapshot),
				warning,
			),
		)
		r.command.root = root
		step := r.command.diff(comparison, jsonFormat)
		step.Invoke.ProbeExits = exits
		step.Invoke.Argv = append(
			step.Invoke.Argv,
			"--allow-missing-kinds",
			manifest.KindSecret+","+manifest.KindConfigMap,
		)
		r.invoke(step, &CLIProperty{Code: 1, Stderr: stderr, Stdout: jsonOutput(tb, result)})
		comparison.flag = "--path-orig=" + path.Join(repoToken, r.command.Entry)
	}
}

func (r *releaseRun) requiredValue() string {
	message := r.value
	expression := fmt.Sprintf("{{ required %q .Values.value }}", message)
	template := manifesttest.ConfigMap("", "{{ .Release.Name }}", map[string]string{providerValue: expression})
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	return fmt.Sprintf(
		"helm template: execution error at (%s:3:13): %s",
		path.Join(r.chart.Name(), r.chart.Templates[0].Name),
		message,
	)
}
