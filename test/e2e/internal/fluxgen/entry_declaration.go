package fluxgen

import (
	"path"
	"strconv"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) projectedDeclaration(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &r.command
	cmd.cache, cmd.Format = "", yamlFormat
	if r.app.Name < r.peer.Name {
		r.app, r.peer = r.peer, r.app
	}
	r.app.Namespace, r.peer.Namespace = system, system
	e := entryTree{
		entryScope: r,
		source:     manifest.BootstrapSourceID,
		anchor:     cmd.Entry,
		owner:      Owner{Name: system, Namespace: system, Path: cmd.Entry},
	}
	r.plan.Schema.Repositories[0] = fixtureRepository(e.source)
	before, after := e.layer(tb, role, Base), e.layer(tb, role, Head)
	route := directoryComparison(r.plan, cmd.Entry, before.files, after.files)
	old, current := presentation{documents: before.docs}, presentation{documents: after.docs}
	delta := new("")
	if role != layerIdentity {
		delta = old.nativeReport(tb, diff.FormatHuman, &current, false)
	}
	if role == layerChart {
		e.chartProjection(tb, route, &old, &current)
		r.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: delta})
		return
	}
	for _, direct := range []bool{false, true} {
		if direct {
			// Apply the same direct declaration to both sides without changing the payload edit.
			file := path.Join(r.value, r.peer.Name+".yaml")
			body := manifesttest.YAML(fluxKustomization(&r.peer, e.source))
			r.edit(file, body)
			overlay := r.plan.Schema.Overlays[len(r.plan.Schema.Overlays)-1]
			r.plan.Files[path.Join(overlay.Directory, baseline, file)] = body
		}
		if role == layerSite {
			rows := []map[string]any{r.peer.inventory(e.source), r.app.inventory(e.source)}
			r.invoke(
				cmd.step(getVerb, cliScope{}),
				&CLIProperty{Stdout: inventoryOutput(tb, "", true, output.DocumentGroup{Documents: rows})},
			)
			r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, current.documents))})
		}
		r.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: delta})
		if role == layerPath || role == layerReplacedPath || role == layerFluxPath {
			ks := *cmd
			ks.Target = "ks"
			r.invoke(ks.diff(route, ""), &CLIProperty{Stdout: delta})
			if role != layerPath {
				return
			}
			r.invoke(
				ks.step(testVerb, cliScope{}),
				&CLIProperty{Stdout: passedTests(e.owner.identity(), r.app.identity(), r.peer.identity())},
			)
		}
	}
}

func (e *entryTree) layer(tb testing.TB, role uint64, side Side) packageState {
	tb.Helper()
	parent, child := &e.app, &e.peer
	input := child.Name + ".yaml"
	owner := fluxKustomization(parent, e.source)
	leaf := fluxKustomization(child, e.source)
	full := parent.ownedDocument(tb, leaf)
	files := map[string]string{path.Join(e.value, kustFile): manifesttest.Resources(input)}
	if role == layerReplacedPath || role == layerFluxPath {
		files[path.Join(e.anchor, input)] = manifesttest.YAML(localGitRepository(e.source))
	} else if role != layerSite {
		dir := e.anchor
		if role == layerPath {
			dir = path.Join(e.anchor, e.owner.Name)
			files[path.Join(dir, kustFile)] = manifesttest.Resources(input)
		}
		files[path.Join(dir, input)] = manifesttest.Manifests(
			localGitRepository(e.source),
			fluxKustomization(&e.owner, e.source),
		)
	}
	index := nativeKustomization([]string{relativeTo(tb, parent.Path, e.value)})
	switch role {
	case layerIdentity:
		leaf.Namespace = ""
		e.sharedIdentity(tb, files, index, side)
	case layerChart:
		delete(files, path.Join(e.value, kustFile))
		index.Resources[0] = path.Join(index.Resources[0], input)
	case layerReplacedPath, layerFluxPath:
		patch := recipePatch(leaf.Kind, leaf.Name, replaceOperation("/spec/path", leaf.Spec.Path))
		if role == layerFluxPath {
			owner.Spec.Patches = []fluxpatch.Patch{{
				Target: &fluxpatch.Selector{Kind: leaf.Kind, Name: leaf.Name},
				Patch:  patch.Patch,
			}}
		} else {
			index.Patches = []types.Patch{patch}
		}
		leaf.Spec.Path += "-base"
		files[path.Join(leaf.Spec.Path, kustFile)] = manifesttest.Resources(input)
		base := manifesttest.ConfigMap(corev1.NamespaceDefault, e.value, nil)
		files[path.Join(leaf.Spec.Path, input)] = manifesttest.YAML(base)
	default:
		index.Patches = []types.Patch{{Patch: manifesttest.YAML(leaf)}}
		if role == layerSite {
			e.otherSite(tb, files)
		}
		leaf.Spec.Path = ""
	}
	files[path.Join(e.anchor, parent.Name+".yaml")] = manifesttest.YAML(owner)
	files[path.Join(parent.Path, kustFile)] = manifesttest.YAML(index)
	files[path.Join(e.value, input)] = manifesttest.YAML(leaf)
	state := packageState{files: files}
	if role == layerIdentity {
		return state
	}
	value := parent.Name
	if side == Head {
		value = child.Name
	}
	data := map[string]string{providerValue: value}
	file := path.Join(child.Path, input)
	if role == layerChart {
		chart := valueChart(
			child.Name,
			corev1.NamespaceDefault,
			"1.0."+strconv.FormatUint(*e.plan.Schema.Source.Seed, 10),
			false,
		)
		hr := testutil.HelmRelease(
			child.Name,
			corev1.NamespaceDefault,
			path.Join(chartutil.ChartsDir, chart.Name()),
			e.source,
		)
		hr.APIVersion, hr.Kind = helmv2.GroupVersion.String(), manifest.KindHelmRelease
		hr.Spec.Values = manifesttest.JSON(data)
		writeChart(files, hr.Spec.Chart.Spec.Chart, chart)
		files[file] = manifesttest.YAML(hr)
		state.docs = []map[string]any{
			child.ownedDocument(tb, hr),
			configMapModel(testutil.HelmReleaseID(hr.Namespace, hr.Name), hr.Name, data),
		}
	} else {
		cm := manifesttest.ConfigMap(corev1.NamespaceDefault, e.value, data)
		files[file] = manifesttest.YAML(cm)
		if role == layerPath || role == layerReplacedPath || role == layerFluxPath {
			files[path.Join(child.Path, kustFile)] = manifesttest.Resources(input)
		}
		state.docs = []map[string]any{child.ownedDocument(tb, cm), full}
	}
	return state
}

func (e *entryTree) sharedIdentity(tb testing.TB, files map[string]string, index *types.Kustomization, side Side) {
	tb.Helper()
	other := Owner{Name: e.value, Namespace: system, Path: path.Join(e.value, e.app.Name)}
	file := other.Name + ".yaml"
	index.Namespace = system
	index.Resources = append(index.Resources, path.Join(index.Resources[0], file))
	shared := nativeKustomization([]string{e.peer.Name + ".yaml"})
	shared.Namespace = system
	files[path.Join(e.value, kustFile)] = manifesttest.YAML(shared)
	declaration := manifesttest.YAML(fluxKustomization(&other, e.source))
	if side == Head {
		declaration += "# " + e.value + "\n"
	}
	files[path.Join(e.value, file)] = declaration
	target := path.Join(e.app.Name, file)
	files[target] = manifesttest.YAML(manifesttest.ConfigMap(corev1.NamespaceDefault, e.value, nil))
	for _, dir := range []string{other.Path, e.peer.Path} {
		files[path.Join(dir, kustFile)] = manifesttest.Resources(relativeTo(tb, dir, target))
	}
}

func (e *entryTree) otherSite(tb testing.TB, files map[string]string) {
	tb.Helper()
	parent, child := e.app, e.peer
	sync := e.owner
	sync.Path += "-" + e.value
	parent.Name = e.value
	parent.Path += "-" + e.value
	child.Path += "-" + e.value
	files[path.Join(sync.Path, e.value+".yaml")] = manifesttest.Manifests(
		localGitRepository(e.source),
		fluxKustomization(&sync, e.source),
		fluxKustomization(&parent, e.source),
	)
	index := nativeKustomization([]string{relativeTo(tb, parent.Path, e.value)})
	index.Patches = []types.Patch{{Patch: manifesttest.YAML(fluxKustomization(&child, e.source))}}
	files[path.Join(parent.Path, kustFile)] = manifesttest.YAML(index)
	files[path.Join(child.Path, e.value+".yaml")] = manifesttest.YAML(
		manifesttest.ConfigMap(corev1.NamespaceDefault, parent.Name, nil),
	)
}

func (e *entryTree) chartProjection(tb testing.TB, route comparisonInput, old, current *presentation) {
	tb.Helper()
	id := manifest.DocIdentity(current.documents[0])
	cmd := e.command
	cmd.Target = "hr"
	e.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(id)})
	before, after := presentation{documents: old.documents[1:]}, presentation{documents: current.documents[1:]}
	cmd.Scope = cliScope{Name: id.Name, Namespace: id.Namespace}
	e.invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, after.documents))})
	cmd.Scope = cliScope{}
	e.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: before.nativeReport(tb, diff.FormatHuman, &after, false)})
	e.invoke(
		e.command.step(testVerb, cliScope{}),
		&CLIProperty{Stdout: passedTests(e.owner.identity(), e.app.identity(), e.peer.identity(), id)},
	)
}

func (r *entryScope) substitutedNamespace(tb testing.TB, role uint64) {
	tb.Helper()
	r.command.Entry, r.command.Format, r.command.cache = ".", jsonFormat, ""
	parent, ready := &r.app, &r.peer
	child := Owner{Name: r.value, Namespace: parent.Namespace, Path: r.value}
	ready.Namespace = system
	variable := "${" + substitutionKey + "}"
	target := ready.identity()
	value := target.Namespace
	switch role {
	case absentDependencyNamespace:
		value = r.value
		target.Namespace = value
	case escapedDependencyNamespace:
		target.Namespace = variable
		variable = "$" + variable
	}
	source := manifest.BootstrapSourceID
	owner := fluxKustomization(parent, source)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
	dependent := fluxKustomization(&child, source)
	dependent.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: target.Name, Namespace: variable}}
	file := r.value + ".yaml"
	files := map[string]string{
		path.Join(parent.Name, file):     manifesttest.Manifests(owner, fluxKustomization(ready, source)),
		path.Join(parent.Path, file):     manifesttest.YAML(dependent),
		path.Join(parent.Path, kustFile): manifesttest.Resources(file),
	}
	for _, actor := range []*Owner{ready, &child} {
		files[path.Join(actor.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(actor.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(actor.Namespace, actor.Name, map[string]string{providerValue: actor.Name}),
		)
	}
	copyFiles(r.plan.Files, repository, files)
	want := &CLIProperty{
		Stdout: jsonOutput(
			tb,
			[]map[string]any{
				configMapModel(child.identity(), child.Name, map[string]string{providerValue: child.Name}),
			},
		),
	}
	if target != ready.identity() {
		failure := dependencyFailure{
			inputs:  []manifest.NamedResource{target},
			blocked: []string{child.identity().NamespacedName()},
		}
		want = &CLIProperty{
			Code:   1,
			Stdout: jsonOutput(tb, []map[string]any{}),
			Stderr: failure.diagnostic("") + failure.summary(1),
		}
	}
	r.build(&child, manifest.KindConfigMap, want)
}

func (r *entryScope) patchedNamespace(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &r.command
	cmd.cache, cmd.Format = "", yamlFormat
	source := repositorySource(*r.plan.Schema.Source.Seed)
	r.app.Namespace, r.app.Path = source.Namespace, cmd.Entry
	owner := r.app.identity()
	current := r.nestedNamespace(source, role)
	var before packageState
	var route comparisonInput
	if role == nestedMatchingPatch || role == nestedUnmatchedPatch {
		previous := uint64(nestedMatchingPatch)
		if role == nestedMatchingPatch {
			previous = nestedUnmatchedPatch
		}
		before = r.nestedNamespace(source, previous)
		schema := &r.plan.Schema
		schema.Commits = nil
		route = writeComparison(r.plan, Committed, cmd.Entry, func(side Side) map[string]string {
			if side == Base {
				return before.files
			}
			return current.files
		})
		base := plumbing.NewBranchReferenceName(r.value).String()
		schema.Commits[0].Refs = []string{base}
		schema.Commits[1].Refs = []string{plumbing.Main.String()}
		schema.Case.Setup = []testfixture.Operation{*route.prepare}
		route.flag = baseFlag + "=" + base
	} else {
		copyFiles(r.plan.Files, repository, current.files)
	}
	r.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(owner, source)})
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, current.docs))})
	if role == nestedUnmatchedPatch {
		ks := *cmd
		ks.Target = "ks"
		r.invoke(ks.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(owner)})
	}
	if route.flag != "" {
		r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: before.docs, Documents: current.docs})
	}
}

func (r *entryScope) nestedNamespace(source manifest.NamedResource, role uint64) packageState {
	git := localGitRepository(source)
	sync := fluxKustomization(&r.app, source)
	sync.Spec.Path = r.app.Path
	sync.Spec.SourceRef.Namespace = ""
	file := r.value + ".yaml"
	child := nativeKustomization([]string{file})
	if role != nestedDirectNamespace {
		child.Namespace = source.Namespace
		git.Namespace, sync.Namespace = "", ""
	}
	parent := nativeKustomization([]string{r.peer.Name})
	dir := path.Join(r.app.Path, r.peer.Name)
	files := map[string]string{
		path.Join(dir, kustFile): manifesttest.YAML(child),
		path.Join(dir, file):     manifesttest.Manifests(git, sync),
	}
	if role != nestedNoPatch {
		selected := &types.Selector{Kind: manifest.KindConfigMap, Name: r.peer.Name}
		patch := manifesttest.YAML(manifesttest.ConfigMap("", selected.Name, nil))
		if role == nestedMatchingPatch {
			key := r.value + ".invalid/" + r.peer.Name
			sync.Annotations = map[string]string{key: flagTrue}
			selected = &types.Selector{
				Group:   kustomizev1.GroupVersion.Group,
				Version: kustomizev1.GroupVersion.Version,
				Kind:    sync.Kind,
				Name:    sync.Name,
			}
			patch = manifesttest.YAML(
				&metav1.PartialObjectMetadata{TypeMeta: sync.TypeMeta, Name: sync.Name, Annotations: sync.Annotations},
			)
		}
		parent.Patches = []types.Patch{{Target: selected, Patch: patch}}
	}
	files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(parent)
	sync.Namespace, git.Namespace = source.Namespace, source.Namespace
	sync.Labels, git.Labels = ownerLabels(r.app.identity()), ownerLabels(r.app.identity())
	return packageState{files: files, docs: []map[string]any{modeledObject(git), modeledObject(sync)}}
}
