package fluxgen

import (
	"encoding/base64"
	"path"
	"strconv"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const projectedSecret = "ExternalSecret"

func (l *resourceSetLayout) projectTarget(variant uint64, name func(string) string) bool {
	const chart, inputs, sites = 8, 16, 4
	if variant&(chart|inputs) == 0 {
		return false
	}
	l.Source = manifest.BootstrapSourceID
	child := &Owner{Name: name("consumer-"), Namespace: name("relay-"), Path: name("projected-")}
	if variant&inputs == 0 {
		l.Target = manifest.KindHelmRelease
		if variant%sites == 0 {
			return true
		}
		const direct, entry = 2, 3
		switch variant % sites {
		case direct:
			l.Plain = true
		case entry:
			l.AtEntry = true
		}
	} else {
		const entry, local, selector, external, chain, deep = 2, 3, 4, 5, 6, 40
		route := variant % chart
		switch route {
		case selector:
			l.Sibling = manifest.KindResourceSet
		case external:
			l.Sibling = projectedSecret
		case chain, chain + 1:
			l.Stages = deep + int((variant/inputs-1)%sites)
			return true
		case 1:
			l.Plain = true
		case entry:
			l.AtEntry = true
		case local:
			l.Inside = true
		}
	}
	l.Child = child
	return true
}

func (l *resourceSetLayout) chain(tb testing.TB, plan *testfixture.Generated) []CLIProperty {
	tb.Helper()
	ns := l.Owner.Namespace
	value := base64.RawURLEncoding.EncodeToString(l.Payload)
	provider := func(i int, input string) *fluxopv1.ResourceSetInputProvider {
		p := staticProvider(
			l.Provider+"-"+strconv.Itoa(i),
			ns,
			manifesttest.SetInput(map[string]any{providerValue: input}),
		)
		p.Labels = map[string]string{l.Set: strconv.Itoa(i)}
		return p
	}
	files := plan.Files
	files[path.Join(repository, l.Directory, l.Owner.Name+".yaml")] = manifesttest.YAML(
		fluxKustomization(&l.Owner, l.Source),
	)
	current := provider(0, value)
	sequence := make([]runtime.Object, 1, l.Stages+1)
	sequence[0] = current
	var terminal string
	for i := range l.Stages {
		terminal = l.Set + "-" + strconv.Itoa(i)
		set := operatorSetObject(terminal, ns)
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{selectedProviders(current.Labels)}
		current = provider(i+1, inputValue)
		var next runtime.Object = current
		if i+1 == l.Stages {
			next = manifesttest.ConfigMap(ns, l.TargetNamespace, map[string]string{l.Provider: inputValue})
		}
		set.Spec.ResourcesTemplate = "<< if inputs >>\n" + manifesttest.YAML(next) + "<< end >>\n"
		sequence = append(sequence, set)
	}
	files[path.Join(repository, l.Owner.Path, l.Provider+".yaml")] = manifesttest.Manifests(sequence...)
	result := manifesttest.ConfigMap(ns, l.TargetNamespace, map[string]string{l.Provider: value})
	result.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Namespace: ns, Name: terminal},
	)
	run := cliRun{plan: plan, command: cliChoice{Entry: l.Directory, Target: allTarget, Format: yamlFormat}}
	run.build(
		nil,
		manifest.KindConfigMap,
		&CLIProperty{Stdout: new(cliModelYAML(tb, []map[string]any{modeledObject(result)}))},
	)
	return run.want
}

func (l *resourceSetLayout) neighboringObjects(tb testing.TB, files map[string]string) []map[string]any {
	tb.Helper()
	ns := l.Child.Namespace
	if l.Sibling == manifest.KindResourceSet {
		labels := map[string]string{l.Provider: l.Set}
		set := operatorSetObject(l.Provider, ns)
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{selectedProviders(labels)}
		set.Spec.ResourcesTemplate = manifesttest.YAML(
			manifesttest.ConfigMap(ns, inputValue, map[string]string{
				l.Provider: inputValue,
			}),
		)
		objects := make([]runtime.Object, 1, len(l.Tenants)+1)
		objects[0] = set
		expected := make([]map[string]any, 0, len(l.Tenants))
		for _, tenant := range l.Tenants {
			provider := staticProvider(
				tenant.Name,
				ns,
				manifesttest.SetInput(map[string]any{providerValue: tenant.Name}),
			)
			provider.Labels = labels
			objects = append(objects, provider)
			cm := manifesttest.ConfigMap(ns, tenant.Name, map[string]string{l.Provider: tenant.Name})
			cm.Labels = ownerLabels(
				manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Name: l.Provider, Namespace: ns},
			)
			expected = append(expected, modeledObject(cm))
		}
		files[path.Join(l.Child.Path, l.Provider+".yaml")] = manifesttest.Manifests(objects...)
		return expected
	}
	secret := manifesttest.ExternalSecret(ns, l.Provider, l.Provider)
	store, err := runtime.DefaultUnstructuredConverter.ToUnstructured(
		&corev1.ObjectReference{Kind: "ClusterSecretStore", Name: l.Set},
	)
	assert.NoError(tb, err)
	assert.NoError(tb, unstructured.SetNestedMap(secret.Object, store, "spec", "secretStoreRef"))
	assert.NoError(
		tb,
		unstructured.SetNestedSlice(
			secret.Object,
			[]any{map[string]any{"secretKey": l.Set, "remoteRef": map[string]any{"key": l.Provider}}},
			"spec",
			"data",
		),
	)
	files[path.Join(l.Child.Path, l.Provider+".yaml")] = manifesttest.YAML(secret)
	return []map[string]any{l.Child.ownedDocument(tb, secret)}
}

func (l *resourceSetLayout) imported(tb testing.TB, plan *testfixture.Generated) []CLIProperty {
	tb.Helper()
	files := make(map[string]string)
	entry := path.Join(l.Directory, l.Owner.Name+".yaml")
	files[entry] = manifesttest.YAML(fluxKustomization(&l.Owner, l.Source))
	ownerDocs := l.projectChild(tb, files, entry)
	dir := l.TargetNamespace
	cfg := l.Set + ".yaml"
	paths := []string{path.Join("..", dir)}
	if l.Inside {
		dir = l.Child.Path
		paths = []string{cfg}
	} else {
		files[path.Join(dir, kustFile)] = manifesttest.Resources(cfg)
	}
	cmd := cliChoice{Entry: l.Directory, Target: allTarget, Format: yamlFormat, cache: l.Owner.Name}
	if l.Sibling != "" {
		paths = append(paths, l.Provider+".yaml")
		ownerDocs = l.neighboringObjects(tb, files)
		kinds := manifest.KindConfigMap
		if l.Sibling != manifest.KindResourceSet {
			kinds += "," + l.Sibling
		}
		cmd.Only.Argument = &kinds
	}
	files[path.Join(l.Child.Path, kustFile)] = manifesttest.Resources(paths...)
	run := cliRun{plan: plan, command: cmd}
	copyFiles(plan.Files, repository, files)
	var docs [2]map[string]any
	for side, value := range []string{base64.RawURLEncoding.EncodeToString(l.Payload), l.Directory} {
		data := map[string]string{l.Provider: value}
		input := manifesttest.YAML(manifesttest.ConfigMap(l.Child.Namespace, l.Set, data))
		if side == 0 {
			plan.Files[path.Join(repository, dir, cfg)] = input
		} else {
			run.edit(path.Join(dir, cfg), input)
		}
		docs[side] = configMapModel(l.Child.identity(), l.Set, data)
		left, right := cliModelYAML(tb, ownerDocs), cliModelYAML(tb, []map[string]any{docs[side]})
		if l.AtEntry || l.Sibling != "" {
			left, right = right, left
		}
		run.build(nil, "", &CLIProperty{Stdout: new(left + right)})
	}
	delta := testutil.UnifiedResource(tb, l.Child.Path, docs[0], docs[1])
	if l.Sibling == projectedSecret {
		run.committedChange(delta, l.Child.identity(), l.Owner.identity())
	}
	run.invoke(cmd.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb), &CLIProperty{Stdout: &delta})
	return run.want
}
