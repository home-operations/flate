package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (m *substitution) expressionDefaults(tb testing.TB, r *cliRun) {
	tb.Helper()
	ks := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	ns := m.Reader.Namespace
	plain := "${" + substitutionKey + "}"
	active := manifesttest.ConfigMap(ns, m.Output, map[string]string{
		m.Reader.Name: "${" + substitutionKey + ":=" + m.Reader.Name + "}",
		m.Child.Name:  "${" + providerValue + ":-" + m.Value + "}",
		providerValue: "$" + plain,
	})
	annotated := manifesttest.ConfigMap(ns, m.Child.Name, map[string]string{providerValue: plain})
	labeled := manifesttest.ConfigMap(ns, m.Publisher.Name, annotated.Data)
	annotated.Annotations = map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue}
	labeled.Labels = annotated.Annotations
	m.variableFiles(r, ks, active, annotated, labeled)
	labeled.Labels = maps.Clone(labeled.Labels)
	maps.Copy(labeled.Labels, ownerLabels(m.Reader.identity()))
	build := func() {
		docs := append(m.Reader.ownedDocuments(tb, active, annotated), modeledObject(labeled))
		inv := r.build(&m.Reader, "", &CLIProperty{Documents: docs})
		inv.Argv = append(inv.Argv, strictSubstitutions)
	}
	build()
	ks.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteStrategy: kustomizev1.SubstituteStrategyAlways}
	decl := path.Join(m.Entry, m.Output+".yaml")
	r.edit(decl, manifesttest.YAML(ks))
	active.Data = map[string]string{m.Reader.Name: m.Reader.Name, m.Child.Name: m.Value, providerValue: plain}
	build()
	ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: ""}}
	r.edit(decl, manifesttest.YAML(ks))
	build()
}

func (m *substitution) referenceOrder(r *cliRun, optional bool) {
	ns, name, id := m.Reader.Namespace, m.Ref.Name, m.Reader.identity()
	ks := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	post := manifesttest.SubstituteFrom(m.Ref.Kind, name)
	ks.Spec.PostBuild = post
	file, expr := m.Output+".yaml", "${"+substitutionKey+"}"
	m.variableFiles(r, ks, manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: expr}))
	r.plan.Schema.Inputs = inputsDir
	decl := path.Join(m.Entry, file)
	build := func(value string, members ...runtime.Object) {
		doc := configMapModel(id, m.Output, map[string]string{providerValue: value})
		want := &CLIProperty{Documents: []map[string]any{modeledObject(ks), doc}}
		if value == "" {
			want = &CLIProperty{
				Code:      1,
				Documents: []map[string]any{modeledObject(ks)},
				Stderr:    m.inputFailure("") + persistenceNotice() + blockedSummary,
			}
		}
		inv := r.build(nil, "", want)
		if value != expr && value != "" {
			inv.Argv = append(inv.Argv, strictSubstitutions)
		}
		if len(members) > 0 {
			key := fmt.Sprintf("%s-%d.yaml", name, len(r.want))
			r.plan.Files[path.Join(inputsDir, key)] = manifesttest.Manifests(members...)
			inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, key))
		}
	}
	config := manifesttest.ConfigMap(ns, name, map[string]string{substitutionKey: m.Value})
	other := &corev1.Secret{Name: name, Namespace: ns, Data: map[string][]byte{substitutionKey: []byte(m.Child.Name)}}
	if optional {
		wrongName, wrongNS := config.DeepCopy(), config.DeepCopy()
		wrongName.Name, wrongNS.Namespace = m.Reader.Name, m.Child.Name
		build("", wrongName, wrongNS, other)
		post.SubstituteFrom[0].Optional = true
		r.edit(decl, manifesttest.YAML(ks))
		build(expr)
		build(m.Value, config)
		return
	}
	build(m.Value, config)
	post.Substitute = map[string]string{substitutionKey: m.Reader.Name}
	r.edit(decl, manifesttest.YAML(ks))
	build(m.Reader.Name, config)
	post.Substitute = nil
	post.SubstituteFrom = append(
		post.SubstituteFrom,
		kustomizev1.SubstituteReference{Kind: manifest.KindSecret, Name: name},
	)
	r.edit(decl, manifesttest.YAML(ks))
	build(m.Child.Name, config, other)
	post.SubstituteFrom = post.SubstituteFrom[1:]
	r.edit(decl, manifesttest.YAML(ks))
	marker := encryptedValue([]byte(m.Value), ns, name)
	input := &corev1.Secret{Name: name, Namespace: ns, StringData: map[string]string{substitutionKey: marker}}
	r.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(opaqueDocument(input, m.Value))
	doc := configMapModel(id, m.Output, nil)
	doc["data"] = map[string]*string{providerValue: nil}
	inputID := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: ns, Name: name}
	notice := persistenceNotice(unreadableVariable(inputID, ""))
	inv := r.build(nil, "", &CLIProperty{Documents: []map[string]any{modeledObject(ks), doc}, Stderr: notice})
	inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, file))
}

func (m *substitution) indirectVariables(tb testing.TB, r *cliRun, targeted bool) {
	tb.Helper()
	ns := m.Reader.Namespace
	ks := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	ks.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	notice := persistenceNotice(substituteWarning(m.Ref.Kind, m.Ref.Name, ""))
	file := m.Output + ".yaml"
	output := manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: "${" + substitutionKey + "}"})
	if targeted {
		producer := manifesttest.ExternalSecret(ns, m.Child.Name, m.Ref.Name)
		m.variableFiles(r, ks, output)
		r.plan.Files[path.Join(repository, m.Entry, file)] = manifesttest.Manifests(ks, producer)
		doc := m.Reader.ownedDocument(tb, output)
		doc["data"] = map[string]*string{providerValue: nil}
		want := &CLIProperty{
			Documents: []map[string]any{modeledObject(ks), modeledObject(producer), doc},
			Stderr:    notice,
		}
		r.build(nil, "", want)
		allowSecret(r.build(nil, "", want))
		return
	}
	producer := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	claim := &metav1.PartialObjectMetadata{
		APIVersion: "objectbucket.io/v1alpha1", Kind: "ObjectBucketClaim",
		Name: m.Ref.Name, Namespace: ns,
	}
	missing := m.Child.Name + ".yaml"
	state := func(revision string) packageState {
		output.Data = map[string]string{
			providerValue:   "${" + substitutionKey + ":=" + m.Value + "}",
			substitutionKey: revision,
		}
		files := map[string]string{
			path.Join(m.Entry, file):              manifesttest.Manifests(ks, producer),
			path.Join(m.Reader.Path, kustFile):    manifesttest.Resources(file),
			path.Join(m.Reader.Path, file):        manifesttest.YAML(output),
			path.Join(m.Publisher.Path, kustFile): manifesttest.Resources(file, missing),
			path.Join(m.Publisher.Path, file):     manifesttest.YAML(claim),
		}
		output.Data[providerValue] = m.Value
		return packageState{files: files, docs: m.Reader.ownedDocuments(tb, output)}
	}
	before, after := state(m.Child.Name), state(m.Reader.Name)
	route := directoryComparison(r.plan, m.Entry, before.files, after.files)
	reason := missingEntryResource("./"+m.Publisher.Path, missing, false)
	issue := fmt.Sprintf(
		"\n  ✗  %s  %s  %s\n",
		manifest.KindKustomization,
		m.Publisher.identity().NamespacedName(),
		reason,
	)
	r.build(nil, "", &CLIProperty{Code: 1, Documents: after.docs, Stderr: issue + notice + "\n  ✗ 1 failed\n"})
	r.build(&m.Reader, "", &CLIProperty{Documents: after.docs, Stderr: notice})
	parent := diff.Parent{NamedResource: m.Reader.identity(), Path: m.Reader.Path}
	report := diffReport{
		Changes:    []diff.Change{documentChange(&parent, before.docs[0], after.docs[0])},
		Suppressed: []diff.Suppression{},
	}
	r.command.Target = "ks"
	notice = persistenceNotice(
		substituteWarning(m.Ref.Kind, m.Ref.Name, origSnapshot),
		substituteWarning(m.Ref.Kind, m.Ref.Name, currentSnapshot),
	)
	inv := r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report), Stderr: notice})
	inv.ProbeExits = [2]int{1, 1}
}
