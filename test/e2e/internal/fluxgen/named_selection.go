package fluxgen

import (
	"fmt"
	"path"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type namedTarget struct {
	id            manifest.NamedResource
	kind, dir     string
	before, after map[string]any
}

func (r *entryScope) namedSelection(tb testing.TB, mode uint64) {
	tb.Helper()
	if r.peer.Name < r.app.Name {
		r.app, r.peer = r.peer, r.app
	}
	app, peer := &r.app, &r.peer
	peer.Namespace = app.Namespace
	if mode == namedTwin {
		peer.Namespace = peer.Name
	}
	r.plan.Schema.Commits = nil
	r.plan.Schema.Case.Setup = nil
	ks, hr := namedTarget{
		id:   app.identity(),
		kind: "ks",
		dir:  app.Path,
	}, namedTarget{
		id:   testutil.HelmReleaseID(app.Name, app.Name),
		kind: "hr",
	}
	base := r.namedTree(&ks, &hr, namedHealthy, peer.Name)
	head := r.namedTree(&ks, &hr, mode, r.value)
	route := directoryComparison(r.plan, r.command.Entry, base, head)
	if mode == namedHealthy {
		r.fullSelection(tb, &ks, &hr)
	}
	if mode == namedAbsent {
		cmd := r.command
		cmd.cache, cmd.Target, cmd.Scope.Name = "", ks.kind, r.value
		cmd.Entry = path.Join(peer.Path, r.value)
		r.invoke(
			cmd.step(buildVerb, cmd.Scope),
			&CLIProperty{Code: 1, Stdout: new(""), Stderr: selectionMissReason(ks.id.Kind, r.value, false)},
		)
	}
	for _, target := range []*namedTarget{&ks, &hr} {
		cmd := r.command
		cmd.Target, cmd.Scope.Name = target.kind, target.id.Name
		switch mode {
		case namedHealthy:
			target.healthy(tb, r, &cmd, route)
		case namedGate:
			cmd.Scope.Namespace = target.id.Namespace
			target.blocked(tb, r, &cmd, route)
		case namedTwin:
			if target == &hr {
				cmd.Scope.Namespace = hr.id.Namespace
				r.invoke(
					cmd.step(buildVerb, cmd.Scope),
					&CLIProperty{Stdout: new(documentStream(tb, []map[string]any{hr.after}))},
				)
				r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(hr.id)})
				cmd.Scope.Namespace = ""
				hr.blocked(tb, r, &cmd, route)
			}
		case namedAbsent:
			cmd.Scope.Name = r.value
			for _, verb := range []string{buildVerb, testVerb, getVerb} {
				r.invoke(cmd.step(verb, cmd.Scope), selectionMiss(target.id.Kind, r.value, false))
			}
			r.invoke(cmd.diff(route, ""), selectionMiss(target.id.Kind, r.value, true))
			if target == &hr {
				cmd.Scope.Name = peer.Name
				r.invoke(cmd.step(testVerb, cmd.Scope), selectionMiss(hr.id.Kind, peer.Name, false))
			}
		case namedLabels:
			r.selectedLabels(&cmd, &CLIProperty{})
		}
	}
}

func (r *entryScope) targetLabels() map[string]string {
	return map[string]string{cliRoleLabel: r.app.Name, r.value: ""}
}

func (r *entryScope) selectedLabels(cmd *cliChoice, want *CLIProperty) {
	cmd.Format = cliNameKey
	labels := r.targetLabels()
	for _, selector := range [][2]string{{cliRoleLabel, r.app.Name}, {cliRoleLabel, r.peer.Name}, {r.peer.Name, ""}, {r.value, ""}} {
		step := cmd.get()
		step.Invoke.Argv = append(step.Invoke.Argv, "-l", selector[0]+"="+selector[1])
		found := ""
		if v, exists := labels[selector[0]]; exists && v == selector[1] {
			found = r.app.Name + "\n"
		}
		want.Stdout = &found
		r.invoke(step, want)
	}
}

func (r *entryScope) namedTree(ks, hr *namedTarget, mode uint64, value string) map[string]string {
	app, peer := &r.app, &r.peer
	entry := r.command.Entry
	source := manifest.BootstrapSourceID
	chart := "./" + path.Join(peer.Path, app.Name)
	release := testutil.HelmRelease(hr.id.Name, hr.id.Namespace, chart, source)
	selected := fluxKustomization(app, source)
	labels := r.targetLabels()
	release.Labels, selected.Labels = labels, labels
	selected.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
	if mode == namedGate {
		selected.Spec.DependsOn = []kustomizev1.DependencyReference{{Namespace: r.value, Name: r.value}}
		release.Spec.DependsOn = selected.Spec.DependsOn
	}
	peerOwner := fluxKustomization(peer, source)
	peerOwner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.value}}
	gate := Owner{Name: r.value, Namespace: peer.Namespace, Path: r.value}
	declarations := path.Join(entry, app.Name+".yaml")
	outside := gate.Name + ".yaml"
	files := map[string]string{
		kustFile:     manifesttest.Resources(declarations, outside),
		outside:      manifesttest.YAML(fluxKustomization(&gate, source)),
		declarations: manifesttest.Manifests(selected, release, peerOwner),
	}
	if mode == namedAbsent {
		marker := path.Join(peer.Path, r.value)
		file := r.value + ".yaml"
		files[kustFile] = manifesttest.Resources(declarations, outside, marker)
		files[path.Join(marker, kustFile)] = manifesttest.Resources(file)
		files[path.Join(marker, file)] = manifesttest.YAML(manifesttest.ConfigMap("", peer.Name, nil))
	}
	if mode == namedTwin {
		other := release.DeepCopy()
		other.Namespace = peer.Namespace
		other.Spec.DependsOn = peerOwner.Spec.DependsOn
		files[path.Join(entry, peer.Name+".yaml")] = manifesttest.YAML(other)
	}
	for _, a := range []*Owner{app, peer, &gate} {
		file := a.Name + ".yaml"
		files[path.Join(a.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(a.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(hr.id.Namespace, a.Name, map[string]string{providerValue: r.value}),
		)
	}
	data := map[string]string{providerValue: value}
	writeChart(files, chart, configMapChart(peer.Name, hr.id.Namespace, fmt.Sprintf("1.0.%d", len(value)), data))
	cm := manifesttest.ConfigMap(hr.id.Namespace, app.Name, map[string]string{providerValue: r.value})
	cm.Labels = ownerLabels(ks.id)
	ks.before, ks.after = ks.after, modeledObject(cm)
	hr.before, hr.after = hr.after, configMapModel(hr.id, peer.Name, data)
	return files
}

func (t *namedTarget) healthy(tb testing.TB, r *entryScope, cmd *cliChoice, route comparisonInput) {
	tb.Helper()
	out := new(documentStream(tb, []map[string]any{t.after}))
	for _, entry := range []string{".", cmd.Entry} {
		build := *cmd
		build.Entry = entry
		r.invoke(build.step(buildVerb, cmd.Scope), &CLIProperty{Stdout: out})
	}
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(t.id)})
	delta := ""
	if t.kind == "hr" {
		delta = testutil.UnifiedResource(tb, t.dir, t.before, t.after)
	} else {
		inv := output.DocumentGroup{Documents: []map[string]any{r.app.inventory(manifest.BootstrapSourceID)}}
		r.invoke(cmd.step(getVerb, cmd.Scope), &CLIProperty{Stdout: inventoryOutput(tb, tableFormat, false, inv)})
	}
	r.invoke(cmd.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
}

func (t *namedTarget) blocked(tb testing.TB, r *entryScope, cmd *cliChoice, route comparisonInput) {
	tb.Helper()
	id := t.id
	gate := id
	gate.Name, gate.Namespace = r.value, r.value
	var passed []manifest.NamedResource
	out := ""
	if cmd.Scope.Namespace == "" {
		id.Namespace, gate.Namespace = r.peer.Namespace, r.peer.Namespace
		passed = append(passed, t.id)
		out = documentStream(tb, []map[string]any{t.after})
	}
	f := dependencyFailure{inputs: []manifest.NamedResource{gate}, blocked: []string{id.NamespacedName()}}
	header := f.diagnostic("") + persistenceNotice()
	failure := &CLIProperty{Code: 1, Stdout: &out, Stderr: header + f.summary(1)}
	r.invoke(cmd.step(buildVerb, cmd.Scope), failure)
	r.invoke(
		cmd.step(testVerb, cmd.Scope),
		&CLIProperty{Code: 1, Stdout: blockedRoster(id, gate, passed...), Stderr: header},
	)
	if len(passed) != 0 {
		return
	}
	if t.kind == "ks" {
		inventory := output.DocumentGroup{Documents: []map[string]any{r.app.inventory(manifest.BootstrapSourceID)}}
		failure.Stdout = inventoryOutput(tb, tableFormat, false, inventory)
		r.invoke(cmd.step(getVerb, cmd.Scope), failure)
	}
	r.selectedLabels(cmd, failure)
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: id, Path: t.dir},
		Count:  1,
		Side:   sideCurrent,
		Reason: "dependencies failed: " + gate.String() + ": dependency not found",
	}
	stderr := f.diagnostic(currentSnapshot) + persistenceNotice(suppressionMessage(&note)) + f.summary(1)
	r.invoke(cmd.diff(route, diffVerb), &CLIProperty{Code: 1, Stdout: new(""), Stderr: stderr}).ProbeExits = [2]int{
		0,
		1,
	}
}

func (r *entryScope) fullSelection(tb testing.TB, ks, hr *namedTarget) {
	tb.Helper()
	peer := r.peer.identity()
	gate := peer
	gate.Name = r.value
	f := dependencyFailure{inputs: []manifest.NamedResource{gate}, blocked: []string{peer.NamespacedName()}}
	fail := func(out *string) *CLIProperty {
		return &CLIProperty{Code: 1, Stdout: out, Stderr: f.diagnostic("") + persistenceNotice() + f.summary(1)}
	}
	cmd := r.command
	docs := []map[string]any{ks.after, hr.after}
	sortDocuments(docs)
	r.invoke(cmd.step(buildVerb, cmd.Scope), fail(new(documentStream(tb, docs))))
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: blockedRoster(peer, gate, ks.id, hr.id)})
	cmd.Target = "ks"
	r.invoke(cmd.step(buildVerb, cmd.Scope), fail(new(documentStream(tb, []map[string]any{ks.after}))))
	inv := output.DocumentGroup{
		Documents: []map[string]any{
			r.app.inventory(manifest.BootstrapSourceID),
			r.peer.inventory(manifest.BootstrapSourceID),
		},
	}
	r.invoke(cmd.step(getVerb, cmd.Scope), fail(inventoryOutput(tb, tableFormat, false, inv)))
}
