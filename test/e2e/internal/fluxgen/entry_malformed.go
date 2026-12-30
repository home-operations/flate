package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type invalidPackage struct {
	*entryScope

	input, reason string
	files         map[string]string
	dependent     Owner
}

func (r *entryScope) malformed(tb testing.TB, role uint64) {
	tb.Helper()
	r.app.Namespace, r.peer.Namespace = system, system
	p := invalidPackage{entryScope: r, files: map[string]string{}, input: r.value + ".yaml", dependent: r.peer}
	if role >= intervalRelease {
		p.authority(tb, role)
		return
	}
	r.command.Format = jsonFormat
	if role == badIntervalBase || role == badIntervalHead {
		r.invalidInterval(tb, role == badIntervalBase)
		return
	}
	p.dependent.Name = r.value
	broken := manifesttest.KustomizationFrom(
		system,
		r.value,
		"./"+path.Join(r.app.Path, r.value),
		manifesttest.GitSource("", system),
	)
	broken.Spec.Images = []fluxpatch.Image{{Name: r.value}}
	body := string(manifesttest.JSON(broken).Raw)
	p.files[path.Join(r.app.Path, p.input)] = body[:strings.LastIndex(body, "]")]
	p.reason = "MalformedYAMLError: yaml: line 1: did not find expected ',' or ']'"
	direct := role == badRoot || role == badRootNoRecipe
	dir := "./" + r.app.Path
	if direct {
		dir = r.app.Path
	}
	if role == badOwned || role == badShared || role == badRoot || role == badUnchanged {
		p.files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources(p.input)
		p.reason = fmt.Sprintf(
			"kustomize build %s: accumulating resources: accumulating resources from '%s': %s in File: %s",
			dir,
			p.input,
			p.reason,
			p.input,
		)
	} else {
		p.reason = fmt.Sprintf(
			"flux kustomize generator: failed to decode Kubernetes YAML from %s: %s",
			path.Join(repoToken, r.app.Path, p.input),
			p.reason,
		)
	}
	if direct {
		r.command.Entry = r.app.Path
		copyFiles(r.plan.Files, repository, p.files)
		want := &CLIProperty{
			Code:   1,
			Stderr: "\n" + failedEntry(dir, p.reason) + persistenceNotice(emptyScanMessage()) + "\n  ✗ 1 failed\n",
		}
		if role == badRootNoRecipe {
			want.Stdout = new("")
			want.Stderr = fmt.Sprintf(
				"flate error: entry %s: document 1: yaml: line 2: did not find expected ',' or ']' (invalid YAML)\n",
				path.Join(dir, p.input),
			) + persistenceNotice()
		}
		r.build(nil, "", want)
		return
	}
	p.probe(tb, role)
}

func (p *invalidPackage) probe(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &p.command
	sibling := manifesttest.ConfigMap("", p.peer.Name, map[string]string{providerValue: p.peer.Name})
	p.files[path.Join(p.peer.Path, kustFile)] = manifesttest.Resources(p.input)
	p.files[path.Join(p.peer.Path, p.input)] = manifesttest.YAML(sibling)
	ref := manifesttest.GitSource("", system)
	owner := manifesttest.KustomizationFrom(system, p.app.Name, "./"+p.app.Path, ref)
	owner.Spec.Suspend = role == badSuspended || role == badGeneratedSuspended
	remote := repositorySource(*p.plan.Schema.Source.Seed)
	if role == badExternal {
		remote.Name = p.value
		owner.Spec.SourceRef.Name = remote.Name
	}
	keepers := p.declarations(owner, role)
	if role != badOwned && role != badShared && role != badImplicit {
		p.files[kustFile] = manifesttest.Resources(cmd.Entry)
		cmd.Entry = "."
	}
	if role == badExternal {
		route := directoryComparison(p.plan, cmd.Entry, p.files, p.files)
		unchanged, external := unchangedWarnings(), externalSnapshotWarnings(p.app.identity(), remote)
		warnings := persistenceNotice(unchanged[0], external[0], unchanged[1], external[1])
		p.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: new(""), Stderr: warnings}).ProbeExits = [2]int{1, 1}
		return
	}
	healthy := []map[string]any{p.peer.ownedDocument(tb, sibling)}
	if owner.Spec.Suspend || role == badUnchanged {
		healthy = append(healthy, p.dependent.ownedDocument(tb, sibling))
	}
	if role == badUnchanged {
		original := maps.Clone(p.files)
		sibling.Data[providerValue] = p.app.Name
		original[path.Join(p.peer.Path, p.input)] = manifesttest.YAML(sibling)
		route := directoryComparison(p.plan, cmd.Entry, original, p.files)
		step := p.build(nil, "", &CLIProperty{Documents: healthy})
		step.Argv = append(step.Argv, route.flag)
		return
	}
	copyFiles(p.plan.Files, repository, p.files)
	all := &CLIProperty{Documents: append(keepers, healthy...)}
	if !owner.Spec.Suspend {
		all.Code = 1
		all.Stderr = p.failure(role == badShared)
	}
	p.build(nil, "", all)
	if !owner.Spec.Suspend {
		visible := &CLIProperty{Documents: healthy}
		if role == badGenerated {
			visible.Stderr = persistenceNotice(
				fmt.Sprintf(
					"[%s] %s %s: %s\n      %s",
					manifest.WarnUnrelatedFailure,
					manifest.KindKustomization,
					p.app.identity().NamespacedName(),
					p.reason,
					p.dependent.identity(),
				),
			)
		}
		p.build(&p.peer, "", visible)
	}
}

func (p *invalidPackage) declarations(owner *kustomizev1.Kustomization, role uint64) []map[string]any {
	dir := p.command.Entry
	ref := manifesttest.GitSource("", system)
	peer := manifesttest.KustomizationFrom(system, p.peer.Name, "./"+p.peer.Path, ref)
	dependent := peer.DeepCopy()
	dependent.Name = p.dependent.Name
	dependent.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: owner.Name}}
	objects := []runtime.Object{owner, peer, dependent}
	if role == badExternal {
		objects = append(objects, manifesttest.GitRepository(system, p.value, "https://"+p.value+".invalid"))
	}
	docs := []map[string]any{modeledObject(peer), modeledObject(dependent)}
	if role == badGenerated || role == badGeneratedSuspended {
		set := &fluxopv1.ResourceSet{Name: p.app.Name, Namespace: system}
		set.Spec.ResourcesTemplate = manifesttest.YAML(owner)
		objects[0] = set
		docs = append(docs, modeledObject(set))
		owner.Labels = map[string]string{
			fluxopv1.OwnerLabelResourceSetName:      set.Name,
			fluxopv1.OwnerLabelResourceSetNamespace: set.Namespace,
		}
	}
	file := p.app.Name + ".yaml"
	p.files[path.Join(dir, file)] = manifesttest.Manifests(objects...)
	inputs := []string{file}
	if role == badShared {
		other := owner.DeepCopy()
		other.Name = p.value + "-" + p.app.Name
		inputs = append(inputs, other.Name+".yaml")
		p.files[path.Join(dir, inputs[1])] = manifesttest.YAML(other)
		docs = append(docs, modeledObject(other))
	}
	p.files[path.Join(dir, kustFile)] = manifesttest.Resources(inputs...)
	return append(docs, modeledObject(owner))
}

func (p *invalidPackage) failure(shared bool) string {
	row := func(name string) string {
		return fmt.Sprintf("  ✗  %s  %s/%s  %s\n", manifest.KindKustomization, system, name, p.reason)
	}
	message := "\n" + row(p.app.Name) + "         blocks " + p.dependent.identity().NamespacedName() + "\n"
	summary := blockedSummary
	if shared {
		message += row(p.value + "-" + p.app.Name)
		summary = "\n  ✗ 2 failed · 1 blocked\n"
	}
	return message + persistenceNotice() + summary
}

func (r *entryScope) invalidInterval(tb testing.TB, base bool) {
	tb.Helper()
	cmd := &r.command
	release := testutil.HelmRelease(r.value, system, r.value, manifest.BootstrapSourceID)
	release.Spec.Suspend = true
	bad := manifesttest.Document(release)
	assert.NoError(tb, unstructured.SetNestedStringSlice(bad, []string{}, "spec", "interval"))
	file := r.value + ".yaml"
	parent := fluxKustomization(&r.app, manifest.BootstrapSourceID)
	peer := fluxKustomization(&r.peer, manifest.BootstrapSourceID)
	side := func(invalid bool, value string) packageState {
		cm := manifesttest.ConfigMap("", r.peer.Name, map[string]string{providerValue: value})
		child := manifesttest.YAML(release)
		if invalid {
			child = manifesttest.YAML(bad)
		}
		return packageState{files: map[string]string{
			path.Join(cmd.Entry, file):       manifesttest.Manifests(parent, peer),
			path.Join(r.app.Path, file):      child,
			path.Join(r.app.Path, kustFile):  manifesttest.Resources(file),
			path.Join(r.peer.Path, file):     manifesttest.YAML(cm),
			path.Join(r.peer.Path, kustFile): manifesttest.Resources(file),
		}, resource: r.peer.ownedDocument(tb, cm)}
	}
	old, next := side(base, r.app.Name), side(!base, r.value)
	route := directoryComparison(r.plan, cmd.Entry, old.files, next.files)
	hr := manifest.NamedResource{
		Group:     helmv2.GroupVersion.Group,
		Kind:      manifest.KindHelmRelease,
		Namespace: system,
		Name:      release.Name,
	}
	reason := invalidIntervalMessage(hr)
	both := diff.Suppression{Parent: diff.Parent{NamedResource: hr}, Side: sideBoth}
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: r.app.identity(), Path: r.app.Path},
		Reason: reason,
		Count:  1,
	}
	skip := testfixture.OutOfScopeDocument{
		APIVersion: helmv2.GroupVersion.String(),
		Kind:       hr.Kind,
		Namespace:  hr.Namespace,
		Name:       hr.Name,
		Reason:     "A failed release has no output. The full build retains its malformed declaration.",
	}
	var exits [2]int
	if base {
		exits[0], skip.Side, note.Side = 1, baseCommit, sideOrig
		both.Reason = sideOrig + ": " + reason + "; suspended on " + sideCurrent
	} else {
		exits[1], skip.Side, note.Side = 1, headCommit, sideCurrent
		both.Reason = "suspended on " + sideOrig + "; " + sideCurrent + ": " + reason
	}
	change := diff.Change{
		Parent:     diff.Parent{NamedResource: r.peer.identity(), Path: r.peer.Path},
		APIVersion: corev1.SchemeGroupVersion.String(),
		Kind:       manifest.KindConfigMap,
		Name:       r.peer.Name,
		Status:     statusChanged,
		Old:        manifesttest.JSON(old.resource).Raw,
		New:        manifesttest.JSON(next.resource).Raw,
	}
	failed := fmt.Sprintf(
		"\n  ✗  %s snapshot: %s  %s  %s\n",
		note.Side,
		note.Parent.Kind,
		note.Parent.NamespacedName(),
		reason,
	)
	report := diffReport{Changes: []diff.Change{change}, Suppressed: []diff.Suppression{both, note}}
	want := report.rejected(tb, failed, "\n  ✗ 1 failed\n")
	for range 2 {
		step := r.invoke(cmd.diff(route, jsonFormat), want)
		step.ProbeExits, step.OutOfScope = exits, []testfixture.OutOfScopeDocument{skip}
	}
}
