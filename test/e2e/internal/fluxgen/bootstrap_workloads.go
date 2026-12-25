package fluxgen

import (
	"maps"
	"path"
	"slices"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes plugin types only in this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) scopeWorkloads(tb testing.TB, source manifest.NamedResource, patched, contained bool) {
	tb.Helper()
	root := Owner{Name: source.Name, Namespace: source.Namespace, Path: r.command.Entry}
	selected := path.Join(root.Path, r.app.Name)
	instance := syncInstance(r.plan, source, root.Path)
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + r.app.Name,
	}
	if source == manifest.BootstrapSourceID && (*r.plan.Schema.Source.Seed/SyncProjectionLayouts)&1 == 0 {
		instance.Spec.Sync.Name = ""
	}
	if contained {
		r.descendantWorkloads(tb, &root, instance, source)
		return
	}
	declaration := path.Join(r.value, r.peer.Name)
	file := instance.Name + ".yaml"
	plain := deployment(r.app.Workload, r.app.Namespace, r.value)
	files := map[string]string{
		path.Join(declaration, file):                          manifesttest.YAML(instance),
		path.Join(selected, r.peer.Name, r.app.Workload.File): manifesttest.YAML(plain),
	}
	direct := documentStream(tb, []map[string]any{modeledObject(plain)})
	owned := plain.DeepCopy()
	filter := ""
	if patched {
		meta := kustomizev1.CommonMetadata{Annotations: map[string]string{source.Name: r.value}}
		patch := fluxpatch.Patch{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: source.Name},
			Patch:  addPatch("/spec/commonMetadata", meta),
		}
		config := fluxopv1.Kustomize{Patches: []fluxpatch.Patch{patch}}
		recipe := nativeKustomization([]string{file})
		recipe.Patches = []types.Patch{
			recipePatch(
				fluxopv1.FluxInstanceKind,
				instance.Name,
				fluxpatch.JSON6902{Op: patchAdd, Path: "/spec/kustomize", Value: manifesttest.JSON(config)},
			),
		}
		files[path.Join(declaration, kustFile)] = manifesttest.YAML(recipe)
		owned.Annotations[source.Name] = r.value
		filter = deploymentKind
	}
	copyFiles(r.plan.Files, repository, files)
	r.command.Entry = "."
	r.build(nil, filter, &CLIProperty{Stdout: new(documentStream(tb, root.ownedDocuments(tb, owned)))})
	for _, entry := range []string{root.Path, selected} {
		r.command.Entry = entry
		r.build(nil, "", &CLIProperty{Stdout: &direct, Stderr: warningNotice(emptyScanMessage())})
	}
}

func generatedSetting(name, value string) (*types.Kustomization, *corev1.ConfigMap) {
	recipe := nativeKustomization(nil)
	recipe.ConfigMapGenerator = []types.ConfigMapArgs{
		{Name: name, LiteralSources: []string{providerValue + "=" + value}},
	}
	return recipe, manifesttest.ConfigMap("", name, map[string]string{providerValue: value})
}

func (r *entryScope) descendantWorkloads(
	tb testing.TB,
	root *Owner,
	instance *fluxopv1.FluxInstance,
	source manifest.NamedResource,
) {
	tb.Helper()
	selected := path.Join(root.Path, r.app.Name)
	hashed, cm := generatedSetting(root.Name, r.value)
	appendGeneratorHash(tb, cm)
	hashedPath := path.Join(selected, root.Name)
	orphan := path.Join(selected, r.value)
	files := map[string]string{
		path.Join(hashedPath, kustFile): manifesttest.YAML(hashed),
		path.Join(orphan, kustFile):     manifesttest.YAML(hashed),
	}
	files[path.Join(selected, instance.Name+".yaml")] = manifesttest.YAML(instance)
	before := r.selectedWorkloads(tb, root, files, false)
	sibling := r.siblingWorkloads(tb, root, files, false)
	copyFiles(r.plan.Files, repository, files)
	git, sync := syncResources(instance, root, source)
	check := func(entry string, docs []map[string]any, warning string) {
		sortDocuments(docs)
		if entry == selected || entry == root.Path {
			docs = append(docs, root.ownedDocument(tb, instance), syncDeclaration(git), syncDeclaration(sync))
		}
		r.command.Entry = entry
		r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, docs)), Stderr: warning})
	}
	scoped := append(slices.Clone(before.documents), root.ownedDocument(tb, cm))
	check(root.Path, append(slices.Clone(scoped), sibling...), "")
	r.command.cache = r.app.Name
	for range 2 {
		check(selected, slices.Clone(scoped), persistenceNotice())
	}
	r.command.cache = ""
	check(hashedPath, root.ownedDocuments(tb, cm), "")
	orphaned := cm.DeepCopy()
	orphaned.Annotations = generatorOrigin(tb, kustFile, manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}))
	check(orphan, []map[string]any{modeledObject(orphaned)}, warningNotice(emptyScanMessage()))

	current := maps.Clone(files)
	delete(current, path.Join(selected, r.value+"-"+r.app.Name+".yaml"))
	after := r.selectedWorkloads(tb, root, current, true)
	r.siblingWorkloads(tb, root, current, true)
	r.editFiles(files, current)
	r.command.Entry = selected
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, ""),
		&CLIProperty{Stdout: before.nativeReport(tb, diff.FormatHuman, &after, false)},
	)
}

func (r *entryScope) selectedWorkloads(tb testing.TB, root *Owner, files map[string]string, edited bool) presentation {
	tb.Helper()
	selected := path.Join(root.Path, r.app.Name)
	file := r.app.Workload.File
	resource := path.Join(r.app.Name, file)
	plain := deployment(r.app.Workload, r.app.Namespace, r.value)
	nested := deployment(r.peer.Workload, r.app.Namespace, r.value)
	extra := plain.DeepCopy()
	value := r.value
	if edited {
		value = r.peer.Name
		plain.Spec.Template.Spec.Containers[0].Image = nested.Spec.Template.Spec.Containers[0].Image
		nested.Spec.Template.Spec.Containers[0].Image = extra.Spec.Template.Spec.Containers[0].Image
	}
	extra.Name = value + "-" + r.app.Name
	inner := nativeKustomization([]string{file})
	inner.NamePrefix = r.value + "-"
	files[path.Join(selected, r.peer.Name, kustFile)] = manifesttest.YAML(inner)
	files[path.Join(selected, r.peer.Name, file)] = manifesttest.YAML(nested)
	files[path.Join(selected, resource)] = manifesttest.YAML(plain)
	files[path.Join(selected, extra.Name+".yaml")] = manifesttest.YAML(extra)
	recipe, cm := generatedSetting(r.app.Name, value)
	recipe.Resources = []string{
		fluxopv1.DefaultInstanceName + ".yaml",
		resource,
		r.peer.Name,
		root.Name,
		extra.Name + ".yaml",
	}
	recipe.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	nested.Name = root.Name + "-" + nested.Name
	recipe.Patches = []types.Patch{
		recipePatch(manifest.KindConfigMap, cm.Name, replaceOperation(objectNamePath, r.value+"-"+cm.Name)),
		recipePatch(
			deploymentKind,
			inner.NamePrefix+r.peer.Workload.Name,
			replaceOperation(objectNamePath, nested.Name),
		),
	}
	files[path.Join(selected, kustFile)] = manifesttest.YAML(recipe)
	cm.Name = r.value + "-" + cm.Name
	docs := root.ownedDocuments(tb, plain, nested, cm, extra)
	return presentation{documents: docs}
}

func (r *entryScope) siblingWorkloads(
	tb testing.TB,
	root *Owner,
	files map[string]string,
	edited bool,
) []map[string]any {
	tb.Helper()
	value := r.peer.Name
	if edited {
		value = r.value
	}
	sibling := deployment(r.peer.Workload, r.peer.Namespace, value)
	recipe, cm := generatedSetting(r.peer.Name, value)
	recipe.Resources = []string{r.peer.Workload.File}
	recipe.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	files[path.Join(root.Path, r.peer.Name, kustFile)] = manifesttest.YAML(recipe)
	files[path.Join(root.Path, r.peer.Name, r.peer.Workload.File)] = manifesttest.YAML(sibling)
	parent := nativeKustomization([]string{r.app.Name, r.peer.Name})
	annotations := componentOrigin(tb, path.Join(r.app.Name, r.app.Name, r.app.Workload.File))
	parent.Patches = []types.Patch{
		recipePatch(
			manifest.KindConfigMap,
			cm.Name,
			fluxpatch.JSON6902{Op: patchAdd, Path: "/metadata/annotations", Value: manifesttest.JSON(annotations)},
		),
	}
	files[path.Join(root.Path, kustFile)] = manifesttest.YAML(parent)
	return root.ownedDocuments(tb, cm, sibling)
}
