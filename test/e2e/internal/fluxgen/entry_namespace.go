package fluxgen

import (
	"path"
	"slices"
	"strconv"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) projectNamespace(tb testing.TB, role uint64) {
	tb.Helper()
	switch role {
	case resolvedDependencyNamespace, absentDependencyNamespace, escapedDependencyNamespace:
		r.substitutedNamespace(tb, role)
		return
	case nestedUnmatchedPatch, nestedDirectNamespace, nestedNoPatch, nestedMatchingPatch:
		r.patchedNamespace(tb, role)
		return
	case layerPath, layerReplacedPath, layerFluxPath, layerIdentity, layerSite, layerChart:
		r.projectedDeclaration(tb, role)
		return
	case applicationLabels:
		r.applicationNamespaces()
		return
	case selfChart:
		r.selfChart(tb)
		return
	case impliedChart, explicitChart, standaloneChart, sharedChart, TerminalChart, FailedChartOwner, directChart:
		r.projectChart(tb, role)
		return
	case runtimeNamespace, runtimePayload:
		r.runtimeOwner(tb, role == runtimeNamespace)
		return
	}
	parent, child, cmd := &r.app, &r.peer, &r.command
	parent.Namespace, cmd.Format = system, jsonFormat
	if role >= bareChild {
		child.Path = path.Join(parent.Path, child.Name)
		child.Namespace = system
		if role == bareChild {
			child.Namespace = ""
		}
	}
	cm := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: child.Name})
	payload := child.Name + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(child.Path, kustFile): manifesttest.Resources(payload),
		path.Join(child.Path, payload):  manifesttest.YAML(cm),
	})
	definition := manifesttest.Kustomization(child.Namespace, child.Name, "./"+child.Path)
	switch role {
	case projectedParent, projectedSibling:
		r.transformNamespace(tb, definition, role == projectedParent)
		cm.Namespace = child.Namespace
		docs := child.ownedDocuments(tb, cm)
		if role == projectedSibling {
			r.build(nil, "", &CLIProperty{Documents: append(docs, modeledObject(definition))})
		} else {
			r.build(child, "", &CLIProperty{Documents: docs})
		}
	default:
		r.groupIdentity(tb, role, definition, cm)
	}
}

func (r *entryScope) transformNamespace(tb testing.TB, declaration *kustomizev1.Kustomization, owned bool) {
	tb.Helper()
	parent, child, entry := &r.app, &r.peer, r.command.Entry
	dir, file := entry, child.Name+".yaml"
	declaration.Namespace = system
	if owned {
		dir = path.Join(entry, parent.Name)
		parent.Path = dir
		parentKS := fluxKustomization(parent, manifest.BootstrapSourceID)
		r.plan.Files[path.Join(repository, entry, parent.Name+".yaml")] = manifesttest.YAML(parentKS)
		declaration.Namespace = ""
		declaration.Spec.SourceRef = parentKS.Spec.SourceRef
		file = path.Join(child.Name, file)
	}
	recipe := nativeKustomization([]string{file})
	recipe.Transformers = []string{r.value}
	if owned {
		ns := &corev1.Namespace{Name: child.Namespace}
		recipe.Resources = append([]string{ns.Name + ".yaml"}, file)
		r.plan.Files[path.Join(repository, dir, recipe.Resources[0])] = manifesttest.YAML(ns)
	}
	pluginDir := path.Join(dir, r.value)
	plugin := manifesttest.Builtin(r.value, targetNamespaceTransformer(".invalid"))
	imported := nativeKustomization([]string{relativeTo(tb, pluginDir, r.value)})
	imported.Namespace = child.Namespace
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(dir, kustFile):            manifesttest.YAML(recipe),
		path.Join(dir, file):                manifesttest.YAML(declaration),
		path.Join(pluginDir, kustFile):      manifesttest.YAML(imported),
		path.Join(r.value, kustFile):        manifesttest.Resources(r.value + ".yaml"),
		path.Join(r.value, r.value+".yaml"): manifesttest.YAML(plugin),
	})
	declaration.Namespace, declaration.Spec.TargetNamespace = child.Namespace, child.Namespace
	if owned {
		row := child.inventory(manifest.BootstrapSourceID)
		row[cliPruneKey], row["targetNamespace"] = false, child.Namespace
		cmd := r.command
		cmd.Target = "ks"
		r.invoke(
			cmd.get(),
			&CLIProperty{Documents: []map[string]any{row, parent.inventory(manifest.BootstrapSourceID)}},
		)
	}
}

func (r *entryScope) groupIdentity(
	tb testing.TB,
	role uint64,
	childKS *kustomizev1.Kustomization,
	cm *corev1.ConfigMap,
) {
	tb.Helper()
	parent, child := &r.app, &r.peer
	childKS.Spec.SourceRef = manifesttest.GitSource("", system)
	parentKS := manifesttest.KustomizationFrom(system, parent.Name, "./"+parent.Path, childKS.Spec.SourceRef)
	if role == targetedChild {
		parentKS.Spec.TargetNamespace = system
		childKS.Namespace = ""
	}
	var aliases [2]*kustomizev1.Kustomization
	for i, name := range []string{parent.Name, child.Name} {
		alias := childKS.DeepCopy()
		alias.SetGroupVersionKind(
			schema.GroupVersion{
				Group:   name + ".invalid",
				Version: corev1.SchemeGroupVersion.Version,
			}.WithKind(
				manifest.KindKustomization,
			),
		)
		alias.Spec.Path = "./" + name
		aliases[i] = alias
	}
	if role >= editGroup && (role-editGroup)/2 != 0 {
		slices.Reverse(aliases[:])
	}
	file, raw := child.Name+".yaml", r.value+".yaml"
	origin := manifesttest.GitRepository(system, system, r.plan.Schema.Repositories[0].Remotes[0].URL)
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(r.command.Entry, parent.Name+".yaml"): manifesttest.Manifests(parentKS, origin),
		path.Join(parent.Path, kustFile):                manifesttest.Resources(file, raw),
		path.Join(parent.Path, file):                    manifesttest.YAML(childKS),
		path.Join(parent.Path, raw):                     manifesttest.Manifests(aliases[0], aliases[1]),
	})
	childKS.Namespace = child.Namespace
	for _, a := range aliases {
		a.Namespace = child.Namespace
	}
	output := func(groups ...runtime.Object) []map[string]any {
		docs := parent.ownedDocuments(tb, groups...)
		docs = append(docs, parent.ownedDocument(tb, childKS))
		if child.Namespace != "" {
			docs = append(docs, child.ownedDocument(tb, cm))
		}
		return docs
	}
	if role < editGroup {
		r.childRoster(role, output(aliases[0], aliases[1]))
		return
	}
	r.build(nil, "", &CLIProperty{Documents: output(aliases[0], aliases[1])})
	survivor := aliases[1-(role-editGroup)%2]
	for _, version := range []string{corev1.SchemeGroupVersion.Version, helmv2.GroupVersion.Version} {
		gv := survivor.GroupVersionKind()
		gv.Version = version
		survivor.SetGroupVersionKind(gv)
		r.edit(path.Join(parent.Path, raw), manifesttest.YAML(survivor))
		r.build(nil, "", &CLIProperty{Documents: output(survivor)})
	}
}

func (r *entryScope) childRoster(role uint64, docs []map[string]any) {
	parent, child := &r.app, &r.peer
	source := manifest.BootstrapSourceID
	owner := parent.inventory(source)
	source.Namespace = child.Namespace
	leaf := child.inventory(source)
	leaf[cliPruneKey], owner[cliPruneKey] = false, false
	if role == targetedChild {
		owner["targetNamespace"] = child.Namespace
	}
	cmd := r.command
	cmd.Target = "ks"
	get := &CLIProperty{Documents: []map[string]any{leaf, owner}}
	build := &CLIProperty{Documents: docs}
	test := &CLIProperty{Stdout: passedTests(parent.identity(), child.identity())}
	if role == bareChild {
		issue := "\n" + missingInputRow("", source, child.Name)
		get.Code, build.Code, test.Code = 1, 1, 1
		get.Stderr = issue + persistenceNotice() + blockedSummary
		build.Stderr = get.Stderr
		test.Stdout = blockedRoster(child.identity(), source, parent.identity())
	}
	r.invoke(cmd.get(), get)
	r.build(nil, "", build)
	r.invoke(r.command.step(testVerb, cliScope{}), test)
}

func (r *entryScope) runtimeOwner(tb testing.TB, namespaceEdit bool) {
	tb.Helper()
	cmd := &r.command
	cmd.cache, cmd.Format = "", jsonFormat
	parent, app := &r.peer, &r.app
	parent.Namespace = system
	source := manifest.BootstrapSourceID
	origin := ChartOrigin{
		Source:   source,
		Name:     app.Name + "-" + parent.Name,
		Versions: []string{"1.0." + strconv.FormatUint(*r.plan.Schema.Source.Seed, 10)},
	}
	before := r.runtimeSnapshot(tb, &origin, false, r.value)
	value := r.value
	if !namespaceEdit {
		value = parent.Name
	}
	after := r.runtimeSnapshot(tb, &origin, namespaceEdit, value)
	entry := cmd.Entry
	forward := directoryComparison(r.plan, entry, before.files, after.files)
	reverse := comparisonInput{flag: "--path-orig=" + path.Join(repoToken, entry)}
	for _, side := range []struct {
		root       string
		route      comparisonInput
		base, head *packageState
	}{
		{repoToken, forward, &before, &after},
		{baselineToken, reverse, &after, &before},
	} {
		cmd.root = side.root
		docs := side.head.docs
		if namespaceEdit {
			for _, dir := range []string{".", entry} {
				cmd.Entry, cmd.Target = dir, "hr"
				r.invoke(cmd.get(), &CLIProperty{Documents: []map[string]any{origin.inventory(app)}})
				cmd.Target = allTarget
				r.build(nil, "", &CLIProperty{Documents: docs})
			}
		} else {
			docs = docs[1:]
		}
		build := r.build(nil, "", &CLIProperty{Documents: docs})
		build.Argv = append(build.Argv, side.route.flag)
		r.invoke(cmd.diff(side.route, jsonFormat), &CLIProperty{Before: side.base.docs, Documents: side.head.docs})
	}
}

func (r *entryScope) runtimeSnapshot(tb testing.TB, origin *ChartOrigin, explicit bool, value string) packageState {
	tb.Helper()
	parent, app := &r.peer, &r.app
	source := origin.Source
	top := fluxKustomization(parent, source)
	top.Spec.TargetNamespace = app.Namespace
	set := operatorSetObject(r.value, system)
	set.Spec.ResourcesTemplate = manifesttest.YAML(top)
	child := fluxKustomization(app, source)
	if !explicit {
		child.Namespace = ""
	}
	chart := valueChart(origin.Name, "{{ .Release.Namespace }}", origin.Versions[0], false)
	id := testutil.HelmReleaseID(app.Namespace, app.Name)
	hr := testutil.HelmRelease(id.Name, "", path.Join(chartutil.ChartsDir, chart.Name()), source)
	hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	file := hr.Name + ".yaml"
	recipe := nativeKustomization([]string{file})
	recipe.Namespace = app.Namespace
	git := manifesttest.GitRepository(source.Namespace, source.Name, r.plan.Schema.Repositories[0].Remotes[0].URL)
	files := map[string]string{
		path.Join(r.command.Entry, set.Name+".yaml"): manifesttest.Manifests(git, set),
		path.Join(parent.Path, child.Name+".yaml"):   manifesttest.YAML(child),
		path.Join(app.Path, file):                    manifesttest.YAML(hr),
		path.Join(app.Path, kustFile):                manifesttest.YAML(recipe),
	}
	writeChart(files, hr.Spec.Chart.Spec.Chart, chart)
	top.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Namespace: set.Namespace, Name: set.Name},
	)
	child.Namespace, hr.Namespace = app.Namespace, app.Namespace
	return packageState{files: files, docs: []map[string]any{
		modeledObject(
			top,
		),
		parent.ownedDocument(tb, child),
		app.ownedDocument(tb, hr),
		configMapModel(id, chart.Name(), map[string]string{providerValue: value}),
	}}
}

func targetNamespaceTransformer(namespace string) *builtins.NamespaceTransformerPlugin {
	return &builtins.NamespaceTransformerPlugin{
		Namespace: namespace,
		FieldSpecs: []types.FieldSpec{
			{Gvk: resid.NewGvk("", "", "Namespace"), Path: "metadata/name", CreateIfNotPresent: true},
			{
				Gvk:                resid.NewGvk(kustomizev1.GroupVersion.Group, "", manifest.KindKustomization),
				Path:               "spec/targetNamespace",
				CreateIfNotPresent: true,
			},
		},
	}
}
