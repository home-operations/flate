package fluxgen

import (
	"fmt"
	"path"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *releaseRun) nestedParent(tb testing.TB) {
	tb.Helper()
	root := r.syncRoot()
	instance := syncInstance(r.plan, r.source, "./"+root.Path)
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + root.Name,
	}
	installer := syncInstaller(r.plan, r.source, instance, r.release.Name)
	installer.Namespace = root.Namespace
	parent := r.peer
	parent.Namespace = root.Namespace
	child := Owner{Name: r.release.Name, Namespace: r.peer.Name, Path: path.Join(root.Name, r.value)}
	config := manifesttest.ConfigMap(root.Namespace, r.value, map[string]string{substitutionKey: r.value})
	apply := fluxKustomization(&parent, r.source)
	apply.Spec.SourceRef.Namespace = ""
	apply.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, config.Name)
	expression := "${" + substitutionKey + "}"
	apply.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: child.Name},
			Patch: addPatch(
				"/spec/postBuild",
				kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: expression}},
			),
		},
	}
	nested := fluxKustomization(&child, r.source)
	nested.Namespace = ""
	nested.Spec.Path = "./" + path.Join(root.Name, expression)
	payload := manifesttest.ConfigMap(child.Namespace, child.Name, map[string]string{providerValue: expression})
	file := child.Name + ".yaml"
	index := nativeKustomization([]string{file})
	index.Namespace = child.Namespace
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(root.Path, file):       manifesttest.Manifests(installer, apply, config),
		path.Join(parent.Path, kustFile): manifesttest.YAML(index),
		path.Join(parent.Path, file):     manifesttest.YAML(nested),
		path.Join(child.Path, kustFile):  manifesttest.Resources(file),
		path.Join(child.Path, file):      manifesttest.YAML(payload),
	})
	nested.Namespace = child.Namespace
	nested.Spec.Path = "./" + child.Path
	nested.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: config.Data}
	payload.Data[providerValue] = r.value
	_, sync := syncResources(instance, &root, r.source)
	docs := []map[string]any{
		child.ownedDocument(tb, payload),
		parent.ownedDocument(tb, nested),
		root.ownedDocument(tb, config),
		root.ownedDocument(tb, apply),
		syncDeclaration(sync),
	}
	r.command.Format = jsonFormat
	for range 2 {
		r.build(
			nil,
			manifest.KindConfigMap+","+manifest.KindKustomization,
			&CLIProperty{Stdout: jsonOutput(tb, docs), Stderr: persistenceNotice()},
		)
	}
}

func (r *releaseRun) aggregateFeedback(tb testing.TB) {
	tb.Helper()
	r.command.Format = jsonFormat
	id := r.id()
	chart := r.chart
	root := r.syncRoot()
	target := root.Name + "-" + id.Name
	values := map[string]string{
		"area": path.Dir(root.Path), "folder": path.Base(root.Path), providerValue: id.Name,
	}
	r.release.Spec.Values = manifesttest.JSON(values)
	file := id.Name + ".yaml"
	dir := path.Join(root.Path, r.peer.Name)
	files := map[string]string{
		path.Join(dir, kustFile): manifesttest.Resources(file),
		path.Join(dir, file):     manifesttest.Manifests(localGitRepository(r.source), r.release),
	}
	instance := syncInstance(r.plan, r.source, "./{{ .Values.area }}/{{ .Values.folder }}")
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + root.Name,
	}
	instance.Spec.Cluster = &fluxopv1.Cluster{Multitenant: true}
	instance.Spec.Sync.Name = target
	chart.Values = map[string]any{"first": id.Name, "next": r.peer.Name, "end": r.value}
	patch := func(value string) string {
		edit := fluxpatch.Patch{
			Target: &fluxpatch.Selector{Kind: id.Kind, Name: id.Name, Namespace: id.Namespace},
			Patch:  manifesttest.YAML([]fluxpatch.JSON6902{replaceOperation("/spec/values/"+providerValue, value)}),
		}
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: target, Namespace: id.Namespace},
				Patch: manifesttest.YAML(
					[]fluxpatch.JSON6902{
						replaceOperation("/spec/serviceAccountName", root.Name),
						{Op: patchAdd, Path: "/spec/patches", Value: manifesttest.JSON([]fluxpatch.Patch{edit})},
					},
				),
			},
		}}
		return manifesttest.YAML(instance)
	}
	initial := patch("{{ .Values.end }}")
	template := manifestChart(instance.Name, chart.Metadata.Version, instance).Templates[0]
	chart.Templates = append(chart.Templates, template)
	writeChart(files, r.release.Spec.Chart.Spec.Chart, chart)
	copyFiles(r.plan.Files, repository, files)
	check := func(expected string, want *CLIProperty) {
		want.Stdout = jsonOutput(
			tb,
			[]map[string]any{configMapModel(id, chart.Name(), map[string]string{providerValue: expected})},
		)
		r.build(nil, manifest.KindConfigMap, want)
	}
	success := &CLIProperty{Stderr: persistenceNotice()}
	for range 2 {
		check(r.value, success)
	}
	key := path.Join(r.release.Spec.Chart.Spec.Chart, template.Name)
	transition := "{{ ternary .Values.next .Values.%s (eq .Values." + providerValue + " .Values.first) }}"
	r.edit(key, patch(fmt.Sprintf(transition, "end")))
	check(r.value, success)
	r.edit(key, patch(fmt.Sprintf(transition, "first")))
	const reason = "generated sync root requests a previous Helm render key"
	check(
		r.peer.Name,
		r.failure(
			reason,
			fmt.Sprintf("[%s] %s %s: %s", manifest.WarnDependencyCycle, id.Kind, id.NamespacedName(), reason),
		),
	)
	r.edit(key, "{{- if eq .Values.area .Values.folder }}\n"+initial+"{{- end }}\n")
	check(id.Name, &CLIProperty{Stderr: persistenceNotice()})
}
