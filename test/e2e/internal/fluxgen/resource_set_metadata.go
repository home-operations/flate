package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// Kustomize preserves unquoted metadata tokens such as trailing zeroes and exponents.
func (l *resourceSetLayout) inputScalars(tb testing.TB, cm *corev1.ConfigMap) string {
	tb.Helper()
	node, err := kyaml.Parse(manifesttest.YAML(cm))
	assert.NoError(tb, err)
	for _, attr := range []string{"labels", "annotations"} {
		for key, tag := range map[string]string{l.Set: "!!bool", l.Directory: "!!float"} {
			scalar, findErr := node.Pipe(kyaml.Lookup("metadata", attr, key))
			assert.NoError(tb, findErr)
			scalar.YNode().Style = 0
			scalar.YNode().Tag = tag
		}
	}
	body, err := node.String()
	assert.NoError(tb, err)
	return body
}

func (l *resourceSetLayout) metadata(tb testing.TB, plan *testfixture.Generated) []CLIProperty {
	tb.Helper()
	owner := fluxKustomization(&l.Owner, l.Source)
	ns := l.TargetNamespace
	source := localGitRepository(l.Source)
	first, second := l.Tenants[0], l.Tenants[1]
	owner.Spec.TargetNamespace = ns
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: l.Provider}}
	labels := ownerLabels(l.Owner.identity())
	label := kustomizev1.GroupVersion.Group + "/name"
	labels[label] = l.Set
	variable := "${" + providerValue + "}"
	owner.Spec.CommonMetadata = &kustomizev1.CommonMetadata{
		Labels:      map[string]string{label: l.Set},
		Annotations: map[string]string{l.Provider: variable},
	}
	root := path.Join(repository, l.Directory)
	plan.Files[path.Join(root, kustFile)] = manifesttest.Resources(source.Name + ".yaml")
	plan.Files[path.Join(root, source.Name+".yaml")] = manifesttest.Manifests(source, owner)
	cm := manifesttest.ConfigMap("", first.Name, nil)
	cm.Labels = map[string]string{
		l.Set:       strconv.FormatBool(first.Replicas%2 == 0),
		l.Directory: fmt.Sprintf("%d.00", first.Replicas),
	}
	cm.Annotations = map[string]string{
		l.Set:       strconv.FormatBool(first.Replicas%2 != 0),
		l.Directory: fmt.Sprintf("%de%d", first.Replicas, second.Replicas),
	}
	disabled := manifesttest.ConfigMap("", second.Name, nil)
	disabled.Annotations = map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue}
	set := operatorSetObject(l.Set, "")
	set.Spec.CommonMetadata = &fluxopv1.CommonMetadata{
		Labels: map[string]string{fluxopv1.OwnerLabelResourceSetName: first.Name},
	}
	target := manifesttest.ConfigMap("", l.Set, nil)
	set.Spec.Resources = setTemplates(target)
	chartDir := path.Join(chartutil.ChartsDir, l.Provider)
	hr := testutil.HelmRelease(l.Provider, "", chartDir, l.Source)
	hr.Spec.CommonMetadata = &helmv2.CommonMetadata{
		Labels: map[string]string{helmv2.GroupVersion.Group + "/name": second.Name},
	}
	data := map[string]string{providerValue: l.Set}
	hr.Spec.Values = manifesttest.JSON(data)
	chart := valueChart(l.Provider, "", fmt.Sprintf("1.0.%d", second.Replicas), false)
	writeChart(plan.Files, path.Join(repository, chartDir), chart)
	app := path.Join(repository, l.Owner.Path)
	plan.Files[path.Join(app, kustFile)] = manifesttest.Resources(first.Name+".yaml", second.Name+".yaml")
	plan.Files[path.Join(app, first.Name+".yaml")] = l.inputScalars(tb, cm)
	plan.Files[path.Join(app, second.Name+".yaml")] = manifesttest.Manifests(disabled, set, hr)
	l.applyOwnerMetadata(labels, variable, cm, disabled, set, hr)
	target.Labels = map[string]string{
		fluxopv1.OwnerLabelResourceSetName:      first.Name,
		fluxopv1.OwnerLabelResourceSetNamespace: ns,
	}
	docs := []map[string]any{
		modeledObject(target),
		modeledObject(cm),
		modeledObject(disabled),
		modeledObject(hr),
		modeledObject(set),
	}
	sortDocuments(docs)
	docs = slices.Concat(docs, []map[string]any{
		configMapModel(testutil.HelmReleaseID(ns, hr.Name), l.Provider, data),
		modeledObject(source),
		modeledObject(owner),
	})
	cmd := cliChoice{Entry: l.Directory, Target: allTarget, Format: jsonFormat}
	cmd.Skip.Argument = new("")
	run := cliRun{plan: plan, command: cmd}
	run.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs)})
	return run.want
}

func (l *resourceSetLayout) applyOwnerMetadata(labels map[string]string, variable string, objects ...metav1.Object) {
	for _, object := range objects {
		object.SetNamespace(l.TargetNamespace)
		stamped := maps.Clone(labels)
		maps.Copy(stamped, object.GetLabels())
		object.SetLabels(stamped)
		annotations := map[string]string{l.Provider: l.Provider}
		maps.Copy(annotations, object.GetAnnotations())
		if object.GetAnnotations()[manifest.SubstituteAnnotationKey] == kustomizev1.DisabledValue {
			annotations[l.Provider] = variable
		}
		object.SetAnnotations(annotations)
	}
}
