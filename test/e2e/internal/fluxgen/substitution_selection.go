package fluxgen

import (
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	inlineName = iota
	generatedName
	defaultName
	sharedNames
	packagePath
	localSelector
	siblingSelector
	literalPath
	literalOverride
	selectionForms
)

// SubstitutedSelections covers each postBuild projection with both commit directions.
const SubstitutedSelections = 2 * selectionForms

// GenerateSubstitutedSelection edits a member whose identity, input path or selector
// can be determined only in its owner's substitution context.
func GenerateSubstitutedSelection(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	m := substitutionGraph(seed)
	m.Child.Namespace, m.Publisher.Namespace = m.Reader.Namespace, m.Reader.Namespace
	mode := (seed >> 1) % selectionForms
	if mode >= literalPath {
		m.Reader.Path = path.Join(m.Reader.Path, "${"+substitutionKey+":="+m.Child.Name+"}")
	}
	run := newCLIRun(
		generatedRepository(seed, repositorySource(seed)),
		&m,
		&cliChoice{Entry: m.Entry, Format: jsonFormat, Target: allTarget},
	)
	run.plan.Schema.Case.ReuseCache = true
	before, after := m.projectedMembers(tb, mode, Base), m.projectedMembers(tb, mode, Head)
	if seed&1 != 0 {
		before, after = after, before
	}
	routes := run.snapshotRoutes(before.files, after.files, true)
	kinds := ""
	if mode == sharedNames || mode == siblingSelector {
		kinds = manifest.KindConfigMap
	}
	run.command.root = baselineToken
	run.build(nil, kinds, &before.build)
	run.command.root = repoToken
	run.build(nil, kinds, &after.build)
	if mode >= literalPath {
		run.command.cache = m.Reader.Name
		inv := run.build(nil, kinds, &after.build)
		inv.Argv = append(inv.Argv, routes[1].flag)
	}
	count := 1
	if mode == sharedNames {
		count++
	}
	deltas := make([]string, 0, count)
	change := func(s *substitutionState, i int) map[string]any {
		if len(s.build.Documents) == 0 {
			return nil
		}
		return s.build.Documents[i]
	}
	for i := range count {
		deltas = append(deltas, testutil.UnifiedResource(tb, m.Reader.Path, change(&before, i), change(&after, i)))
	}
	inv := run.invoke(run.command.diff(routes[1], diffVerb), &CLIProperty{Stdout: new(strings.Join(deltas, "\n"))})
	if mode == siblingSelector {
		inv.Argv = append(
			inv.Argv,
			"--"+skipKindsFlag,
			manifest.KindResourceSet+","+manifest.KindResourceSetInputProvider,
		)
	}
	return run.plan, run.want
}

func (m *substitution) projectedMembers(tb testing.TB, mode uint64, side Side) substitutionState {
	tb.Helper()
	s := substitutionState{files: map[string]string{}}
	value := [...]string{Base: m.Value, Head: m.Child.Name}[side]
	if mode == localSelector || mode == siblingSelector {
		m.projectedSelector(&s, mode, value)
		return s
	}
	files := s.files
	child, parent := fluxKustomization(
		&m.Reader,
		manifest.BootstrapSourceID,
	), fluxKustomization(
		&m.Publisher,
		manifest.BootstrapSourceID,
	)
	ns, file := m.Reader.Namespace, m.Output+".yaml"

	data := map[string]string{providerValue: value}
	cm := manifesttest.ConfigMap(ns, m.Output, data)
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(cm)
	if mode >= literalPath {
		if mode == literalOverride {
			child.Spec.PostBuild = &kustomizev1.PostBuild{
				Substitute: map[string]string{substitutionKey: m.Publisher.Name},
			}
		}
		files[path.Join(m.Entry, file)] = manifesttest.YAML(child)
		files[path.Join(m.Reader.Path, kustFile)] = manifesttest.Resources(file)
		s.build.Documents = []map[string]any{configMapModel(m.Reader.identity(), m.Output, data)}
		return s
	}
	parent.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: child.Name}}
	child.Name = "${" + substitutionKey + "}"
	if mode == sharedNames {
		m.sharedChildren(&s, parent, child, value)
		return s
	}
	if mode == packagePath {
		m.projectedPath(tb, &s, parent, value)
		return s
	}
	var generated []map[string]any
	switch mode {
	case generatedName:
		parent.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
		producer := fluxKustomization(&m.Child, manifest.BootstrapSourceID)
		files[path.Join(m.Entry, producer.Name+".yaml")] = manifesttest.YAML(producer)
		k := nativeKustomization(nil)
		k.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		k.ConfigMapGenerator = []types.ConfigMapArgs{
			{Name: m.Ref.Name, Namespace: ns, LiteralSources: []string{substitutionKey + "=" + m.Reader.Name}},
		}
		files[path.Join(m.Child.Path, kustFile)] = manifesttest.YAML(k)
		input := manifesttest.ConfigMap(ns, m.Ref.Name, map[string]string{substitutionKey: m.Reader.Name})
		input.Annotations = generatorOrigin(
			tb,
			kustFile,
			manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}),
		)
		generated = append(generated, m.Child.ownedDocument(tb, input))
	case defaultName:
		parent.Spec.PostBuild.Substitute = map[string]string{providerValue: m.Value}
		parent.Spec.PostBuild.SubstituteFrom = []kustomizev1.SubstituteReference{
			{Name: m.Ref.Name, Kind: m.Ref.Kind, Optional: true},
		}
		child.Name = "${" + substitutionKey + ":-" + m.Reader.Name + "}"
	}
	files[path.Join(m.Entry, file)] = manifesttest.YAML(parent)
	files[path.Join(m.Publisher.Path, file)] = manifesttest.YAML(child)
	child.Name = m.Reader.Name
	s.build.Documents = append(
		[]map[string]any{configMapModel(m.Reader.identity(), m.Output, data), m.Publisher.ownedDocument(tb, child)},
		generated...)
	return s
}

func (m *substitution) sharedChildren(s *substitutionState, parent, child *kustomizev1.Kustomization, value string) {
	child.Namespace = "${" + providerValue + "}"
	child.Spec.TargetNamespace = child.Namespace
	file := m.Output + ".yaml"
	s.files[path.Join(m.Publisher.Path, file)] = manifesttest.YAML(child)
	names := []string{m.Publisher.Name, m.Child.Name}
	slices.Sort(names)
	for _, ns := range names {
		owner := testutil.KustomizationID(ns, m.Reader.Name+"-"+ns)
		parent.Name = ns
		parent.Spec.PostBuild.Substitute = map[string]string{providerValue: ns, substitutionKey: owner.Name}
		s.files[path.Join(m.Entry, ns+".yaml")] = manifesttest.YAML(parent)
		s.build.Documents = append(
			s.build.Documents,
			configMapModel(owner, m.Output, map[string]string{providerValue: value}),
		)
	}
}

func (m *substitution) projectedPath(
	tb testing.TB,
	s *substitutionState,
	parent *kustomizev1.Kustomization,
	value string,
) {
	tb.Helper()
	child := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	ns, file := m.Reader.Namespace, m.Output+".yaml"
	provider := fluxKustomization(&m.Child, manifest.BootstrapSourceID)
	parent.Spec.PostBuild.Substitute[substitutionKey] = m.Child.Path
	s.files[path.Join(m.Entry, file)] = manifesttest.YAML(parent)
	provider.Spec.Path = "./${" + substitutionKey + "}"
	child.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	s.files[path.Join(m.Publisher.Path, file)] = manifesttest.Manifests(provider, child)
	number := len(m.Value)
	input := manifesttest.ConfigMap(ns, m.Ref.Name, map[string]string{substitutionKey: strconv.Itoa(number)})
	s.files[path.Join(m.Child.Path, file)] = manifesttest.YAML(input)
	output := manifesttest.ConfigMap(
		"",
		m.Output,
		map[string]string{substitutionKey: "${" + substitutionKey + "}", providerValue: value},
	)
	s.files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(output)
	output.Labels = ownerLabels(m.Reader.identity())
	input.Labels = ownerLabels(m.Child.identity())
	doc := modeledObject(output)
	assert.NoError(tb, unstructured.SetNestedField(doc, int64(number), "data", substitutionKey))
	provider.Spec.Path = "./" + m.Child.Path
	provider.Labels, child.Labels = ownerLabels(m.Publisher.identity()), ownerLabels(m.Publisher.identity())
	s.build.Documents = []map[string]any{
		doc,
		modeledObject(input),
		modeledObject(provider),
		modeledObject(child),
	}
}

func (m *substitution) projectedSelector(s *substitutionState, mode uint64, value string) {
	ns := m.Reader.Namespace
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{substitutionKey: m.Value, providerValue: m.Reader.Name},
	}
	file := m.Reader.Name + ".yaml"
	s.files[path.Join(m.Entry, file)] = manifesttest.YAML(reader)
	set := operatorSetObject(m.Reader.Name, ns)
	ref := selectedProviders(nil)
	ref.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{
		{Key: providerValue, Operator: metav1.LabelSelectorOpNotIn, Values: []string{"${" + substitutionKey + "}"}},
	}
	set.Spec.InputsFrom = []fluxopv1.InputProviderReference{ref}
	provider := staticProvider(m.Publisher.Name, ns, manifesttest.SetInput(map[string]any{providerValue: value}))
	if mode == localSelector {
		provider.Labels = map[string]string{providerValue: m.Publisher.Name}
		s.files[path.Join(m.Reader.Path, file)] = manifesttest.Manifests(set, provider)
		set.Labels = ownerLabels(m.Reader.identity())
		ref.Selector.MatchExpressions[0].Values[0] = m.Value
		provider.Labels = ownerLabels(m.Reader.identity())
		provider.Labels[providerValue] = m.Publisher.Name
		s.build.Documents = []map[string]any{modeledObject(provider), modeledObject(set)}
		return
	}
	publisher := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	publisher.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{providerValue: value, substitutionKey: m.Child.Name},
	}
	provider.Labels = map[string]string{providerValue: "${" + providerValue + "}"}
	provider.Spec.DefaultValues = manifesttest.SetInput(map[string]any{providerValue: m.Publisher.Name})
	set.Spec.Resources = setTemplates(
		manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: "<< inputs." + providerValue + " >>"}),
	)
	s.files[path.Join(m.Entry, publisher.Name+".yaml")] = manifesttest.YAML(publisher)
	s.files[path.Join(m.Publisher.Path, file)] = manifesttest.YAML(provider)
	s.files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(set)
	if value != m.Value {
		owner := manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Namespace: ns, Name: set.Name}
		s.build.Documents = []map[string]any{
			configMapModel(owner, m.Output, map[string]string{providerValue: m.Publisher.Name}),
		}
	}
}
