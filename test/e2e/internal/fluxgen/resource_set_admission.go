package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (l *resourceSetLayout) listItems(set *fluxopv1.ResourceSet) []map[string]any {
	member := func(name string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: modeledObject(manifesttest.ConfigMap("", name, nil))}
	}
	kindless := member(l.Provider)

	nested := &unstructured.Unstructured{Object: modeledObject(manifesttest.List(member(l.TargetNamespace)))}
	nested.SetName(l.Directory)
	nested.SetAPIVersion("")
	directive := &types.Kustomization{
		Kind:       types.KustomizationKind,
		APIVersion: types.KustomizationVersion,
		MetaData:   &types.ObjectMeta{Name: l.Set},
	}
	item := &unstructured.Unstructured{}
	if err := item.UnmarshalJSON(manifesttest.JSON(directive).Raw); err != nil {
		panic(err)
	}
	items := []runtime.Object{&appsv1.Deployment{}, kindless, nested, item}
	// Only list members retain an incomplete identity or a Kustomize directive.
	rejected := manifesttest.ConfigMap("", "", map[string]string{l.Set: l.Provider})
	directive.Kind = strings.ToUpper(types.KustomizationKind)
	directive.MetaData.Name = l.Owner.Name
	list := manifesttest.List(items...)
	kindless.SetKind("")
	kindless.SetAPIVersion("")
	list.Items[1].Raw = manifesttest.JSON(kindless.Object).Raw
	set.Spec.ResourcesTemplate = manifesttest.Manifests(list, rejected) + "---\n" + manifesttest.YAML(directive)
	return []map[string]any{
		manifesttest.Document(items[0]),
		kindless.Object,
		nested.Object,
		item.Object,
	}
}

func (l *resourceSetLayout) partialSet(tb testing.TB, set *fluxopv1.ResourceSet) []map[string]any {
	tb.Helper()
	child := fluxKustomization(l.Child, l.Source)
	child.Namespace = ""
	invalid := manifesttest.List(manifesttest.ConfigMap("", l.Provider, nil))
	objects := []runtime.Object{
		invalid,
		manifesttest.ConfigMap("", "", map[string]string{l.Provider: l.Set}),
		manifesttest.ConfigMap(
			"",
			l.Set,
			map[string]string{l.Provider: encryptedValue(l.Payload, l.Owner.Name, l.Set)},
		),
		&appsv1.Deployment{Name: l.Directory},
		&appsv1.Deployment{Name: l.Directory, Namespace: l.TargetNamespace},
		child,
	}
	items := l.listItems(set)
	set.Spec.Resources = setTemplates(objects...)
	direct := nativeKustomization([]string{l.Provider})
	set.Spec.Resources = append(set.Spec.Resources, manifesttest.JSON(direct))
	directive := &unstructured.Unstructured{}
	assert.NoError(tb, directive.UnmarshalJSON(manifesttest.JSON(direct).Raw))
	for _, obj := range append(objects, directive) {
		items = append(items, manifesttest.Document(obj))
	}

	return items
}

func (l *resourceSetLayout) admission(tb testing.TB, plan *testfixture.Generated) []CLIProperty {
	tb.Helper()
	files := make(map[string]string)
	source := fluxKustomization(&l.Owner, l.Source)
	files[path.Join(l.Directory, source.Name+".yaml")] = manifesttest.YAML(source)
	result := manifesttest.ConfigMap("", l.Provider, nil)
	files[path.Join(l.Child.Path, l.Provider+".yaml")] = manifesttest.YAML(result)
	set := operatorSetObject(l.Set, l.Owner.Namespace)
	published := l.partialSet(tb, set)
	duplicate := &appsv1.Deployment{
		Name:        l.Provider,
		Annotations: map[string]string{fluxopv1.ReconcileAnnotation: fluxopv1.DisabledValue},
	}
	filename := path.Join(l.Owner.Path, set.Name+".yaml")
	run := cliRun{plan: plan, command: cliChoice{Entry: l.Directory, Target: allTarget, Format: jsonFormat}}
	var changed [2][]map[string]any
	var route comparisonInput
	for side := range changed {
		replicas := int32(l.Payload[1]) + 1
		if side != 0 {
			replicas++
		}
		duplicate.Spec.Replicas = &replicas
		version := set.DeepCopy()
		version.Spec.Resources = append(version.Spec.Resources, setTemplates(duplicate, duplicate)...)
		if side == 0 {
			files[filename] = manifesttest.YAML(version)
			run.command.root = baselineToken
		} else {
			edited := maps.Clone(files)
			edited[filename] = manifesttest.YAML(version)
			route = directoryComparison(plan, l.Directory, files, edited)
			run.command.root = repoToken
		}
		labels := l.tenantMetadata(l.Set).Labels
		emitted := func(obj runtime.Object) map[string]any {
			d := unstructured.Unstructured{Object: manifesttest.Document(obj)}
			d.SetLabels(labels)
			return d.Object
		}
		declaration := l.Owner.ownedDocument(tb, version)
		changed[side] = []map[string]any{emitted(duplicate), declaration}
		if side == 0 {
			for _, obj := range published {
				member := unstructured.Unstructured{Object: obj}
				member.SetLabels(labels)
			}
			docs := slices.Concat(published, []map[string]any{emitted(duplicate), emitted(duplicate), declaration})
			sortDocuments(docs)
			docs = append(docs, l.Child.ownedDocument(tb, result))
			l.failedSet(tb, &run, docs, missingListName)
		}
	}
	l.partialDiff(tb, &run, route, changed)
	broken := operatorSetObject(l.Set, l.Owner.Namespace)
	list := manifesttest.List(result)
	list.Items[0] = runtime.RawExtension{}
	broken.Spec.ResourcesTemplate = manifesttest.YAML(list)
	run.edit(filename, manifesttest.YAML(broken))
	l.failedSet(
		tb,
		&run,
		[]map[string]any{l.Owner.ownedDocument(tb, broken)},
		"spec.resourcesTemplate: read rendered list: items member is not an object: map[string]interface {}",
	)
	return run.want
}

const missingListName = "document 1: missing metadata.name for List"

func (l *resourceSetLayout) failedSet(tb testing.TB, run *cliRun, docs []map[string]any, reason string) {
	tb.Helper()
	output := fmt.Sprintf(
		"\n  ✗  %s  %s/%s  %s\n\n  ✗ 1 failed\n",
		fluxopv1.ResourceSetKind,
		l.Owner.Namespace,
		l.Set,
		reason,
	)
	run.build(nil, "", &CLIProperty{Code: 1, Stdout: jsonOutput(tb, docs), Stderr: output})
}

func (l *resourceSetLayout) partialDiff(
	tb testing.TB,
	run *cliRun,
	route comparisonInput,
	changed [2][]map[string]any,
) {
	tb.Helper()
	parent := diff.Parent{NamedResource: l.Owner.identity(), Path: l.Owner.Path}
	reason := fmt.Sprintf("failed on both sides: orig: %[1]s; current: %[1]s", missingListName)
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: l.Child.identity(), Path: l.Child.Path},
		Side:   sideBoth,
		Reason: reason,
		Count:  len(changed),
	}
	report := diffReport{Suppressed: []diff.Suppression{note}}
	for i, doc := range changed[0] {
		id := manifest.DocIdentity(doc)
		report.Changes = append(
			report.Changes,
			diff.Change{
				Parent:     parent,
				APIVersion: manifest.DocAPIVersion(doc),
				Kind:       id.Kind,
				Name:       id.Name,
				Namespace:  id.Namespace,
				Status:     statusChanged,
				Old:        manifesttest.JSON(doc).Raw,
				New:        manifesttest.JSON(changed[1][i]).Raw,
			},
		)
	}
	failure := fmt.Sprintf(
		"\n  ✗  %%s snapshot: %s  %s/%s  %s\n",
		fluxopv1.ResourceSetKind,
		l.Owner.Namespace,
		l.Set,
		missingListName,
	)
	repeated := func(side string) string {
		return fmt.Sprintf(
			"[%s] %s %s: duplicate document shadows an earlier document\n      side: %s, parent: %s, parent path: %s, apiVersion: %s",
			manifest.WarnDuplicateDocument,
			report.Changes[0].Kind,
			l.Provider,
			side,
			parent.NamedResource.String(),
			parent.Path,
			appsv1.SchemeGroupVersion.String(),
		)
	}
	output := fmt.Sprintf(
		failure,
		sideOrig,
	) + fmt.Sprintf(
		failure,
		sideCurrent,
	) + warningNotice(
		suppressionMessage(&note),
		repeated(sideCurrent),
		repeated(sideOrig),
	) + "\n  ✗ 2 failed\n"
	run.invoke(run.command.diff(route, jsonFormat), &CLIProperty{Code: 1, Stdout: jsonOutput(tb, report), Stderr: output}).ProbeExits = [2]int{
		1,
		1,
	}
}
