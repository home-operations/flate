package fluxgen

import (
	"maps"
	"path"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const applicationTimeout = 5 * time.Minute

func (r *entryScope) externalDeclaration(tb testing.TB, indexed bool) {
	tb.Helper()
	cmd := &r.command
	cmd.Format = jsonFormat
	app := r.app
	app.Namespace = system
	dir := path.Join(path.Dir(cmd.Entry), "_"+r.peer.Name)
	file := path.Join(dir, app.Name, app.Name+".yaml")
	app.Path = path.Join(path.Dir(cmd.Entry), r.peer.Path, app.Name)
	owner := fluxKustomization(&app, manifest.BootstrapSourceID)
	const syncInterval = 30 * time.Minute
	owner.Spec.Interval.Duration = syncInterval
	owner.Spec.RetryInterval = &metav1.Duration{Duration: time.Minute}
	owner.Spec.Timeout = &metav1.Duration{Duration: applicationTimeout}
	config := manifesttest.ConfigMap(system, r.value, map[string]string{providerValue: app.Name})
	input := r.value + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		file:                          manifesttest.YAML(owner),
		path.Join(app.Path, kustFile): manifesttest.Resources(input),
		path.Join(app.Path, input):    manifesttest.YAML(config),
	})
	workload := app.ownedDocument(tb, config)
	if !indexed {
		cmd.Entry = dir
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{workload}})
		return
	}
	ns := &corev1.Namespace{Name: system}
	recipe := path.Join(cmd.Entry, kustFile)
	listed := manifesttest.Resources(input, relativeTo(tb, cmd.Entry, file))
	r.plan.Files[path.Join(repository, recipe)] = listed
	r.plan.Files[path.Join(repository, cmd.Entry, input)] = manifesttest.YAML(ns)
	want := &CLIProperty{Documents: []map[string]any{workload, modeledObject(ns), modeledObject(owner)}}
	r.build(nil, "", want)
	r.edit(recipe, manifesttest.Resources(input))
	r.build(
		nil,
		"",
		&CLIProperty{Documents: []map[string]any{modeledObject(ns)}, Stderr: persistenceNotice(emptyScanMessage())},
	)
	r.edit(recipe, listed)
	r.build(nil, "", want)
}

func (r *entryScope) applicationNamespaces() {
	cmd := &r.command
	cmd.Format = jsonFormat
	for _, app := range []Owner{r.app, r.peer} {
		ns := app.Name
		dir := path.Join(cmd.Entry, ns)
		app.Namespace, app.Path = ns, path.Join(dir, r.value)
		ks := manifesttest.Kustomization(ns, app.Name, "./"+app.Path)
		ks.Spec.TargetNamespace = ns
		ks.Labels = map[string]string{cliRoleLabel: ns}
		ks.Spec.CommonMetadata = &kustomizev1.CommonMetadata{Labels: ks.Labels}
		cm := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: ns})
		file := r.value + ".yaml"
		copyFiles(r.plan.Files, repository, map[string]string{
			path.Join(dir, app.Name+".yaml"): manifesttest.YAML(ks),
			path.Join(app.Path, kustFile):    manifesttest.Resources(file),
			path.Join(app.Path, file):        manifesttest.YAML(cm),
		})
		cm.Namespace, cm.Labels = ns, ownerLabels(app.identity())
		maps.Copy(cm.Labels, ks.Labels)
		cmd.Scope.Namespace = ns
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{modeledObject(cm)}})
	}
}

func (r *entryScope) inputReaders(tb testing.TB, files map[string]string, input string, shared bool) []Owner {
	tb.Helper()
	cmd := &r.command
	dir := path.Join(cmd.Entry, r.app.Namespace, r.app.Name)
	if shared {
		root := Owner{Name: r.value, Namespace: system, Path: dir}
		owner := fluxKustomization(&root, manifest.BootstrapSourceID)
		files[path.Join(cmd.Entry, kustFile)] = manifesttest.Resources(root.Name + ".yaml")
		files[path.Join(cmd.Entry, root.Name+".yaml")] = manifesttest.YAML(owner)
		component := types.Kustomization{
			APIVersion: types.ComponentVersion,
			Kind:       types.ComponentKind,
			Resources:  []string{r.value + ".yaml"},
		}
		files[path.Join(input, kustFile)] = manifesttest.YAML(component)
		files[path.Join(r.value, r.app.Name, kustFile)] = manifesttest.YAML(
			&types.Kustomization{Components: []string{"../" + r.peer.Name}},
		)
	} else {
		cmd.Entry = dir
	}
	k := nativeKustomization(nil)
	k.Namespace = system
	owners := []Owner{r.app, r.peer}
	actors := make([]Owner, 0, len(owners))
	declarations := make([]*kustomizev1.Kustomization, 0, len(owners))
	for _, owner := range owners {
		owner.Namespace, owner.Path = system, path.Join(dir, owner.Name, r.value)
		ks := fluxKustomization(&owner, manifest.BootstrapSourceID)
		ks.Namespace = ""
		ks.Spec.Interval.Duration = time.Hour
		if shared {
			ks.Spec.Components = []string{relativeTo(tb, owner.Path, input)}
			ks.Spec.TargetNamespace = owner.Name
			ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: owner.Name}}
			body := path.Join(owner.Name, owner.Name+".yaml")
			files[path.Join(dir, body)] = manifesttest.YAML(ks)
			k.Resources = append(k.Resources, body)
			actors = append(actors, owner)
		} else {
			const retry = 2 * time.Minute
			ks.Spec.RetryInterval = &metav1.Duration{Duration: retry}
			ks.Spec.Timeout = &metav1.Duration{Duration: applicationTimeout}
			declarations = append(declarations, ks)
			if owner.Name == r.peer.Name {
				ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.app.Name}}
				recipe := nativeKustomization(nil)
				recipe.Namespace = owner.Name
				recipe.ConfigMapGenerator = []types.ConfigMapArgs{
					{Name: r.value, EnvSources: []string{relativeTo(tb, owner.Path, input+".env")}},
				}
				recipe.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
				files[path.Join(owner.Path, kustFile)] = manifesttest.YAML(recipe)
				actors = append(actors, owner)
				continue
			}
		}
		file := owner.Name + ".yaml"
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(owner.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap("", owner.Name, nil))
	}
	if !shared {
		k.Resources = []string{r.app.Name + ".yaml"}
		files[path.Join(dir, k.Resources[0])] = manifesttest.Manifests(declarations[0], declarations[1])
	}
	files[path.Join(dir, kustFile)] = manifesttest.YAML(k)
	return actors
}

func (r *entryScope) outsideInput(tb testing.TB, shared bool) {
	tb.Helper()
	files := map[string]string{}
	input := path.Join(r.value, r.peer.Name)
	actors := r.inputReaders(tb, files, input, shared)
	side := func(value string) packageState {
		state := packageState{files: maps.Clone(files)}
		if shared {
			cm := manifesttest.ConfigMap(
				"",
				r.value,
				map[string]string{providerValue: value, substitutionKey: "${" + substitutionKey + "}"},
			)
			state.files[path.Join(input, r.value+".yaml")] = manifesttest.YAML(cm)
		} else {
			state.files[input+".env"] = substitutionKey + "=" + value + "\n"
		}
		for _, app := range actors {
			data := map[string]string{substitutionKey: value}
			if shared {
				data[substitutionKey], data[providerValue] = app.Name, value
			}
			cm := manifesttest.ConfigMap(app.Name, r.value, data)
			if !shared {
				cm.Annotations = generatorOrigin(
					tb,
					kustFile,
					manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}),
				)
			}
			state.docs = append(state.docs, app.ownedDocument(tb, cm))
		}
		return state
	}
	old, next := side(r.app.Name), side(r.peer.Name)
	route := directoryComparison(r.plan, r.command.Entry, old.files, next.files)
	r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Before: old.docs, Documents: next.docs})
}
