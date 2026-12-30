package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/hasher"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	absentConfig = iota
	absentSecret
	repositoryWins
	stringDataWins
	indexedPackage
	renderedPackage
	patchedReader
	replayedReader
	emptyPostBuild
	emptyInline
	absentPostBuild
	sealedVariable
	inlineVariable
	siblingVariable
	alwaysVariable
	disabledVariable
	suppliedVariable
	mixedVariable
	partialVariable
	readableVariable
	generatedConfig
	generatedSecret
	generatedEnvironment
	generatedReference
	publishedApplication
	sharedApplication
	strictExpressions
	optionalInput
	orderedInputs
	producedConfig
	targetedInput
	configClaim
	secretClaim
	publishedVersion
	// VariableInputs separates variable resolution from publication of the data resource.
	VariableInputs
)

// GenerateVariableReads distinguishes the source, value and scope of postBuild inputs.
func GenerateVariableReads(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % VariableInputs
	m := substitutionGraph(seed)
	m.Publisher.Namespace, m.Child.Namespace = m.Reader.Namespace, m.Reader.Namespace
	if mode == absentSecret || mode == stringDataWins || mode == patchedReader || mode == replayedReader ||
		mode >= absentPostBuild && mode <= sharedApplication || mode == targetedInput || mode == secretClaim {
		m.Ref.Kind = manifest.KindSecret
	}
	if mode == publishedVersion {
		m.Child.Path = path.Join(m.Reader.Path, m.Child.Name)
		m.Publisher.Path = path.Join(m.Reader.Path, m.Publisher.Name)
	}
	command := cliChoice{Entry: m.Entry, Format: jsonFormat, Target: allTarget, cache: m.Reader.Name}
	r := newCLIRun(generatedRepository(seed, repositorySource(seed)), &m, &command)
	switch mode {
	case publishedVersion:
		m.publishedVersion(tb, &r)
	case absentConfig, absentSecret:
		r.plan.Schema.Case.ReuseCache = true
		m.missingVariable(tb, &r)
	case repositoryWins, stringDataWins, producedConfig:
		m.suppliedVariable(tb, &r, mode == producedConfig)
	case strictExpressions:
		m.expressionDefaults(tb, &r)
	case optionalInput, orderedInputs:
		m.referenceOrder(&r, mode == optionalInput)
	case targetedInput, configClaim, secretClaim:
		m.indirectVariables(tb, &r, mode == targetedInput)
	case indexedPackage, renderedPackage:
		m.Publisher.Path = path.Join(m.Entry, m.Publisher.Name)
		m.patchVariables(&r, mode == renderedPackage)
	case patchedReader, replayedReader:
		m.publishedVariables(tb, &r, mode == replayedReader)
	case generatedConfig, generatedSecret, generatedEnvironment:
		m.generatedVariables(&r, mode)
	case publishedApplication, sharedApplication:
		m.applicationSettings(tb, &r, mode == sharedApplication)
	case generatedReference:
		m.generatedReference(tb, &r)
	case partialVariable, readableVariable:
		m.mixedVariables(tb, &r, mode)
	case emptyPostBuild, emptyInline:
		r.command.cache = ""
		m.variableOutput(tb, &r, mode)
	default:
		m.sealedVariables(tb, &r, mode)
	}
	return r.plan, r.want
}

func (m *substitution) missingVariable(tb testing.TB, r *cliRun) {
	tb.Helper()
	id := m.Reader.identity()
	ks := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	ks.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	ks.Spec.PostBuild.Substitute = map[string]string{providerValue: m.Value}
	pod := &corev1.Pod{Name: id.Name, Namespace: id.Namespace, Spec: corev1.PodSpec{Containers: []corev1.Container{
		{
			Name:  m.Output,
			Image: m.Reader.Workload.Image,
			Env:   []corev1.EnvVar{{Name: substitutionKey, Value: "${" + substitutionKey + ":=" + m.Value + "}"}},
		},
	}}}
	file := m.Output + ".yaml"
	member := path.Join(m.Reader.Path, file)
	decl := path.Join(m.Entry, file)
	files := map[string]string{
		decl:                               manifesttest.YAML(ks),
		member:                             manifesttest.YAML(pod),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
	}
	before := pod.Spec.Containers[0].Image
	pod.Spec.Containers[0].Image += "-" + m.Reader.Name
	after := pod.Spec.Containers[0].Image
	current := manifesttest.YAML(pod)
	copyFiles(r.plan.Files, repository, files)
	ks.Spec.PostBuild.SubstituteFrom = nil
	schema := &r.plan.Schema
	clean := m.Publisher.Name
	schema.Overlays = []testfixture.Overlay{
		writeOverlay(r.plan.Files, headCommit, nil, map[string]string{member: current}),
		writeOverlay(r.plan.Files, clean, nil, map[string]string{decl: manifesttest.YAML(ks)}),
	}
	schema.Commits = []testfixture.Commit{
		syncCommit(baseCommit, "", "", 0),
		syncCommit(headCommit, baseCommit, headCommit, 1),
		syncCommit(clean, baseCommit, clean, len(schema.Overlays)),
	}
	schema.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	pod.Spec.Containers[0].Env[0].Value = m.Value
	notice := func(prefix string) string { return substituteWarning(m.Ref.Kind, m.Ref.Name, prefix) }
	want := &CLIProperty{Documents: m.Reader.ownedDocuments(tb, pod), Stderr: persistenceNotice(notice(""))}
	for _, kind := range []string{manifest.KindSecret, manifest.KindConfigMap, ""} {
		result := want
		if kind != m.Ref.Kind {
			result = &CLIProperty{Code: 1, Stderr: m.inputFailure("") + persistenceNotice() + blockedSummary}
		}
		inv := r.build(nil, "", result)
		if kind != "" {
			inv.Argv = append(inv.Argv, "--allow-missing-kinds", kind)
		}
	}
	selected := r.build(nil, "", want)
	selected.Argv = append(selected.Argv, baseFlag+"=@@commit:base@@", "--allow-missing-kinds", m.Ref.Kind)
	r.command.Target = imagesTarget
	for _, reverse := range []bool{false, true} {
		for _, base := range []string{baseCommit, clean} {
			image, ref := after, base
			warnings := []string{notice(origSnapshot), notice(currentSnapshot)}
			if reverse {
				image, ref = before, headCommit
				schema.Case.Steps = append(
					schema.Case.Steps,
					testfixture.Step{ID: base, Edit: &testfixture.Operation{Commit: base}},
				)
				if base == clean {
					warnings = warnings[:1]
				}
			} else if base == clean {
				warnings = warnings[1:]
			}
			inv := r.invoke(
				r.command.diff(comparisonInput{flag: baseFlag + "=@@commit:" + ref + "@@"}, ""),
				&CLIProperty{Stdout: new(image + "\n"), Stderr: persistenceNotice(warnings...)},
			)
			inv.Argv = append(inv.Argv, "--allow-missing-kinds", m.Ref.Kind)
		}
	}
}

func (m *substitution) suppliedVariable(tb testing.TB, r *cliRun, produced bool) {
	tb.Helper()
	ns, name := m.Reader.Namespace, m.Ref.Name
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, name)
	file := name + ".yaml"
	values := map[string]string{providerValue: "${" + substitutionKey + "}"}
	answer := map[string]string{providerValue: m.Value}
	files := map[string]string{
		path.Join(m.Entry, file):           manifesttest.YAML(reader),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
	}
	supply := path.Join(inputsToken, file)
	r.plan.Schema.Inputs = inputsDir
	id := m.Reader.identity()
	owners := []manifest.NamedResource{id}
	var docs []map[string]any
	var notices []string
	var secret *corev1.Secret
	if m.Ref.Kind == manifest.KindConfigMap {
		value := map[string]string{substitutionKey: m.Value}
		input := manifesttest.YAML(manifesttest.ConfigMap(ns, name, value))
		if produced {
			producer := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
			files[path.Join(m.Publisher.Path, kustFile)] = manifesttest.Resources(file)
			files[path.Join(m.Publisher.Path, file)] = input
			input = manifesttest.YAML(producer)
			docs = append(docs, configMapModel(m.Publisher.identity(), name, value))
			owners = append(owners, m.Publisher.identity())
		}
		files[path.Join(m.Entry, m.Output+".yaml")] = input
		r.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(ns, name, map[string]string{substitutionKey: m.Child.Name}),
		)
		notices = append(
			notices,
			precedenceWarning(
				[]string{fmt.Sprintf("%s/%s/%s: %s (%s)", m.Ref.Kind, ns, name, substitutionKey, supply)},
			),
		)
	} else {
		values[m.Child.Name] = "${" + providerValue + ":=" + m.Reader.Name + "}"
		answer[m.Child.Name] = m.Reader.Name
		secret = &corev1.Secret{
			Name:       name,
			Namespace:  ns,
			Data:       map[string][]byte{substitutionKey: []byte(m.Reader.Name), providerValue: []byte(m.Child.Name)},
			StringData: map[string]string{substitutionKey: m.Value, providerValue: ""},
		}
		r.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(secret)
	}
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(ns, m.Output, values))
	copyFiles(r.plan.Files, repository, files)
	docs = append(docs, configMapModel(id, m.Output, answer))
	notice := persistenceNotice(notices...)
	for _, inv := range []*testfixture.Invocation{
		r.build(nil, "", &CLIProperty{Documents: docs, Stderr: notice}),
		r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(owners...), Stderr: notice}),
	} {
		inv.Argv = append(inv.Argv, supplyFlag, supply, strictSubstitutions)
		if produced {
			inv.Argv = append(inv.Argv, "--log-level", "warn")
		}
	}
	if secret != nil {
		doc := manifesttest.Document(secret)
		assert.NoError(tb, unstructured.SetNestedField(doc, "!", "data", providerValue))
		r.edit(path.Join(m.Entry, m.Output+".yaml"), manifesttest.YAML(doc))
		r.build(&m.Reader, "", &CLIProperty{Documents: docs})
	}
}

func (m *substitution) patchVariables(r *cliRun, applied bool) {
	ns, name := m.Reader.Namespace, m.Ref.Name
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, name)
	file, patch := name+".yaml", m.Child.Name+".yaml"
	k := nativeKustomization([]string{file})
	k.Patches = []types.Patch{{Path: patch}}
	config := manifesttest.ConfigMap(
		ns,
		m.Output,
		map[string]string{providerValue: "${" + substitutionKey + "}", m.Child.Name: "${" + providerValue + "}"},
	)
	files := map[string]string{
		path.Join(m.Entry, file): manifesttest.YAML(reader),
		path.Join(m.Publisher.Path, file): manifesttest.YAML(
			manifesttest.ConfigMap(ns, name, map[string]string{substitutionKey: m.Value}),
		),
		path.Join(m.Publisher.Path, patch): manifesttest.YAML(
			manifesttest.ConfigMap(ns, name, map[string]string{providerValue: m.Child.Name}),
		),
		path.Join(m.Publisher.Path, kustFile): manifesttest.YAML(k),
		path.Join(m.Reader.Path, file): manifesttest.YAML(
			config,
		),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
	}
	var value *string
	if applied {
		files[path.Join(m.Entry, patch)] = manifesttest.YAML(
			fluxKustomization(&m.Publisher, manifest.BootstrapSourceID),
		)
		value = &m.Child.Name
	}
	doc := configMapModel(m.Reader.identity(), m.Output, nil)
	doc["data"] = map[string]*string{providerValue: &m.Value, m.Child.Name: value}
	copyFiles(r.plan.Files, repository, files)
	r.build(&m.Reader, "", &CLIProperty{Documents: []map[string]any{doc}})
}

func (m *substitution) publishedVariables(tb testing.TB, r *cliRun, replay bool) {
	tb.Helper()
	ns, file := m.Reader.Namespace, m.Output+".yaml"
	parent := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	child := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	child.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	files := map[string]string{
		path.Join(m.Entry, file):              manifesttest.YAML(parent),
		path.Join(m.Publisher.Path, file):     manifesttest.YAML(child),
		path.Join(m.Publisher.Path, kustFile): manifesttest.Resources(file),
	}
	if replay {
		k := nativeKustomization([]string{file})
		k.CommonAnnotations = map[string]string{providerValue: m.Value}
		child.Annotations = k.CommonAnnotations
		files[path.Join(m.Publisher.Path, kustFile)] = manifesttest.YAML(k)
		peer := fluxKustomization(&m.Child, manifest.BootstrapSourceID)
		peer.Spec.PostBuild = child.Spec.PostBuild
		files[path.Join(m.Entry, m.Child.Name+".yaml")] = manifesttest.YAML(peer)
		docs := m.Publisher.ownedDocuments(tb, child)
		for _, owner := range []*Owner{&m.Reader, &m.Child} {
			cm := manifesttest.ConfigMap(ns, owner.Name, map[string]string{providerValue: m.Value})
			files[path.Join(owner.Path, file)] = manifesttest.YAML(cm)
			files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
			docs = append(docs, owner.ownedDocument(tb, cm))
		}
		copyFiles(r.plan.Files, repository, files)
		notice := substituteWarning(m.Ref.Kind, m.Ref.Name, "") + fmt.Sprintf(" (×%d)", len(docs)-1)
		allowSecret(r.build(nil, "", &CLIProperty{Documents: docs, Stderr: persistenceNotice(notice)}))
		return
	}
	plain := manifesttest.ConfigMap(ns, m.Child.Name, map[string]string{providerValue: m.Reader.Name})
	protected := encryptedInput(ns, m.Ref.Name, m.Value, m.Child.Name)
	parent.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, plain.Name)
	refs := []kustomizev1.SubstituteReference{parent.Spec.PostBuild.SubstituteFrom[0], m.Ref}
	parent.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Group: kustomizev1.GroupVersion.Group, Kind: manifest.KindKustomization},
		Patch:  addPatch("/spec/postBuild/substituteFrom", refs),
	}}
	child.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute: map[string]string{providerValue + "_" + substitutionKey: m.Value},
	}
	files[path.Join(m.Entry, file)] = manifesttest.YAML(parent)
	files[path.Join(m.Publisher.Path, file)] = manifesttest.Manifests(child, plain, protected)
	output := manifesttest.ConfigMap(
		ns,
		m.Output,
		map[string]string{
			providerValue:   "${" + providerValue + "}",
			substitutionKey: "${" + substitutionKey + ":=" + m.Value + "}",
		},
	)
	disabled := manifesttest.ConfigMap(
		ns,
		m.Reader.Name+"-"+m.Child.Name,
		map[string]string{providerValue: "${" + substitutionKey + "[@]}"},
	)
	disabled.Annotations = map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue}
	files[path.Join(m.Reader.Path, file)] = manifesttest.Manifests(output, disabled)
	files[path.Join(m.Reader.Path, kustFile)] = manifesttest.Resources(file)
	copyFiles(r.plan.Files, repository, files)
	output.Data[providerValue], output.Data[substitutionKey] = m.Reader.Name, m.Value
	warning := persistenceNotice(unreadableVariable(m.inputIdentity(), ""))
	r.build(
		&m.Reader,
		manifest.KindConfigMap,
		&CLIProperty{Documents: m.Reader.ownedDocuments(tb, output, disabled), Stderr: warning},
	)
	r.command.Target = "ks"
	r.invoke(
		r.command.step(testVerb, cliScope{}),
		&CLIProperty{Stdout: passedTests(m.Reader.identity(), m.Publisher.identity()), Stderr: warning},
	)
}

func unreadableVariable(id manifest.NamedResource, prefix string, other ...string) string {
	return fmt.Sprintf(
		"[%s] %ssubstituteFrom %s/%s has unreadable variables: %s; supply a readable document",
		manifest.WarnUnresolvedSubstitution,
		prefix,
		id.Kind,
		id.NamespacedName(),
		strings.Join(append([]string{substitutionKey}, other...), ", "),
	)
}

func (m *substitution) variableOutput(tb testing.TB, r *cliRun, mode uint64) {
	tb.Helper()
	ns, file := m.Reader.Namespace, m.Output+".yaml"
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{}
	object := manifesttest.Document(reader)
	if mode == emptyInline {
		// The typed API omits an empty map, but the parser also accepts an explicit one.
		assert.NoError(
			tb,
			unstructured.SetNestedStringMap(object, map[string]string{}, "spec", "postBuild", "substitute"),
		)
	}
	data := map[string]string{
		providerValue:   "${" + substitutionKey + ":=" + m.Value + "}",
		substitutionKey: "${" + substitutionKey + "}",
	}
	files := map[string]string{
		path.Join(m.Entry, file):           manifesttest.YAML(&unstructured.Unstructured{Object: object}),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
		path.Join(m.Reader.Path, file):     manifesttest.YAML(manifesttest.ConfigMap(ns, m.Output, data)),
	}
	copyFiles(r.plan.Files, repository, files)
	r.build(nil, "", &CLIProperty{Documents: []map[string]any{configMapModel(m.Reader.identity(), m.Output, data)}})
}

func (m *substitution) sealedVariables(tb testing.TB, r *cliRun, mode uint64) {
	tb.Helper()
	ns, name := m.Reader.Namespace, m.Ref.Name
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	post := manifesttest.SubstituteFrom(m.Ref.Kind, name)
	if mode != absentPostBuild {
		reader.Spec.PostBuild = post
	}
	if mode == alwaysVariable {
		post.SubstituteStrategy = kustomizev1.SubstituteStrategyAlways
	}
	if mode == inlineVariable {
		post.Substitute = map[string]string{providerValue: m.Reader.Name}
	}
	data := map[string]string{substitutionKey: encryptedValue([]byte(m.Value), ns, name)}
	if mode == siblingVariable || mode == mixedVariable {
		data[providerValue] = m.Value
	}
	retained := map[string]string{providerValue: m.Value}
	input := &corev1.Secret{
		Name:        name,
		Namespace:   ns,
		Type:        corev1.SecretTypeOpaque,
		StringData:  data,
		Annotations: retained,
	}
	output := manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: "${" + substitutionKey + "}"})
	if mode == disabledVariable {
		output.Annotations = map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue}
	}
	plain := []runtime.Object{input}
	if mode == mixedVariable {
		key := substitutionKey + "_" + providerValue
		data[providerValue+"_"+providerValue] = ""
		output.Data[m.Child.Name] = "${" + key + "}"
		config := manifesttest.ConfigMap(
			ns,
			m.Child.Name,
			map[string]string{key: data[substitutionKey], providerValue: m.Value},
		)
		post.SubstituteFrom = append(
			post.SubstituteFrom,
			kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: m.Child.Name},
		)
		plain = append(plain, config)
	}
	members := make([]runtime.Object, 1, len(plain)+1)
	members[0] = output
	for _, object := range plain {
		members = append(members, opaqueDocument(object, m.Value))
	}
	m.variableFiles(r, reader, members...)
	kept := m.Reader.ownedDocuments(tb, plain...)
	var flags []string
	if mode >= suppliedVariable {
		flags = m.provideVariables(r, post.SubstituteFrom)
		output.Data[providerValue] = m.Reader.Name
		if mode == mixedVariable {
			output.Data[m.Child.Name] = m.Child.Name
		}
	}
	doc := m.Reader.ownedDocument(tb, output)
	if mode >= sealedVariable && mode < disabledVariable {
		doc["data"] = map[string]*string{providerValue: nil}
	}
	docs := append([]map[string]any{modeledObject(reader), doc}, kept...)
	m.variableBuilds(r, mode, docs, flags)
}

func (m *substitution) variableBuilds(r *cliRun, mode uint64, docs []map[string]any, flags []string) {
	warning := persistenceNotice(unreadableVariable(m.inputIdentity(), ""))
	if mode == absentPostBuild || mode >= suppliedVariable {
		warning = persistenceNotice()
	}
	build := func(skip string, visible []map[string]any) *testfixture.Invocation {
		r.command.Skip.Argument = &skip
		inv := r.build(nil, "", &CLIProperty{Documents: visible, Stderr: warning})
		inv.Argv = append(inv.Argv, flags...)
		return inv
	}
	build("", docs)
	if mode >= sealedVariable && mode <= alwaysVariable {
		allowSecret(build("", docs))
	}
	if mode == inlineVariable || mode == alwaysVariable {
		flags = append(flags, strictSubstitutions)
		build("", docs)
		allowSecret(build("", docs))
	}
	if mode == sealedVariable {
		build(m.Ref.Kind, docs[:2])
	}
	if mode == mixedVariable {
		build(m.Ref.Kind+","+manifest.KindConfigMap, docs[:1])
	}
}

func (m *substitution) provideVariables(r *cliRun, refs []kustomizev1.SubstituteReference) []string {
	r.plan.Schema.Inputs = inputsDir
	const flagPair = 2
	flags := make([]string, 0, flagPair*len(refs))
	for _, ref := range refs {
		key, value := substitutionKey, m.Reader.Name
		if ref.Kind == manifest.KindConfigMap {
			key += "_" + providerValue
			value = m.Child.Name
		}
		file := ref.Name + ".yaml"
		r.plan.Files[path.Join(inputsDir, file)] = dataDocuments(
			ref.Kind,
			m.Reader.Namespace,
			map[string]map[string]string{ref.Name: {key: value}},
		)
		flags = append(flags, supplyFlag, path.Join(inputsToken, file))
	}
	return flags
}

func opaqueDocument(obj runtime.Object, marker string) *unstructured.Unstructured {
	return manifesttest.WithSOPS(obj, map[string]any{"mac": marker})
}

func (m *substitution) variableFiles(r *cliRun, reader *kustomizev1.Kustomization, members ...runtime.Object) {
	file := m.Output + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(m.Entry, kustFile):       manifesttest.Resources(file),
		path.Join(m.Entry, file):           manifesttest.YAML(reader),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
		path.Join(m.Reader.Path, file):     manifesttest.Manifests(members...),
	})
}

func (m *substitution) mixedVariables(tb testing.TB, r *cliRun, mode uint64) {
	tb.Helper()
	ns, name := m.Reader.Namespace, m.Ref.Name
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, name)
	data := map[string]string{substitutionKey: encryptedValue([]byte(m.Value), ns, name)}
	input := &corev1.Secret{Name: name, Namespace: ns, Type: corev1.SecretTypeOpaque, StringData: data}
	output := manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: "${" + providerValue + "}"})
	if mode == partialVariable {
		file := m.Output + ".yaml"

		partial := substitutionKey + "_" + providerValue
		remaining := partial + "_" + providerValue
		data[providerValue] = m.Value
		data[partial] = encryptedValue([]byte(m.Reader.Name), ns, name)
		data[remaining] = encryptedValue([]byte(m.Child.Name), ns, name)

		output.Data[m.Child.Name] = "${" + substitutionKey + ":=" + m.Child.Name + "}"

		m.variableFiles(r, reader, output, opaqueDocument(input, m.Value))

		expected := map[string]string{providerValue: m.Value, m.Child.Name: m.Child.Name}
		build := func(keys ...string) *testfixture.Invocation {
			docs := []map[string]any{configMapModel(m.Reader.identity(), m.Output, expected)}
			warning := persistenceNotice(unreadableVariable(m.inputIdentity(), "", keys...))
			return r.build(&m.Reader, "", &CLIProperty{Documents: docs, Stderr: warning})
		}
		build(partial, remaining)
		r.plan.Schema.Inputs = inputsDir
		r.plan.Files[path.Join(inputsDir, file)] = dataDocuments(
			m.Ref.Kind,
			ns,
			map[string]map[string]string{name: {partial: m.Publisher.Name}},
		)
		inv := build(remaining)
		inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, file))
		return
	}

	config := manifesttest.ConfigMap(ns, m.Child.Name, map[string]string{providerValue: m.Value})
	post := reader.Spec.PostBuild
	inlineKey := providerValue + "_" + providerValue
	post.Substitute = map[string]string{inlineKey: m.Publisher.Name}
	post.SubstituteFrom = append(
		post.SubstituteFrom,
		kustomizev1.SubstituteReference{Kind: manifest.KindConfigMap, Name: m.Child.Name},
	)
	output.Data[substitutionKey] = "${" + substitutionKey + "}"
	output.Data[m.Output] = "${" + inlineKey + "}"
	disabled := manifesttest.ConfigMap(
		ns,
		m.Publisher.Name,
		map[string]string{providerValue: "${" + substitutionKey + "[@]}"},
	)
	disabled.Annotations = map[string]string{manifest.SubstituteAnnotationKey: kustomizev1.DisabledValue}
	m.variableFiles(r, reader, output, disabled, config, opaqueDocument(input, m.Value))
	docs := m.Reader.ownedDocuments(tb, config, disabled, output)
	docs[2]["data"] = map[string]*string{providerValue: &m.Value, m.Output: &m.Publisher.Name, substitutionKey: nil}
	r.build(
		&m.Reader,
		"",
		&CLIProperty{Documents: docs, Stderr: persistenceNotice(unreadableVariable(m.inputIdentity(), ""))},
	)
}

func (m *substitution) generatedVariables(r *cliRun, mode uint64) {
	if mode == generatedConfig {
		m.Ref.Kind = manifest.KindConfigMap
	}
	file := m.Output + ".yaml"
	name, ns := m.Ref.Name, m.Reader.Namespace
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, name)
	output := manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: "${" + substitutionKey + "}"})
	if mode != generatedEnvironment {
		output.Data[providerValue] += "\n"
	}
	entry := nativeKustomization([]string{m.Reader.Name})
	entry.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	files := map[string]string{
		path.Join(m.Entry, m.Reader.Name, kustFile): manifesttest.Resources(file),
		path.Join(m.Entry, m.Reader.Name, file):     manifesttest.YAML(reader),
		path.Join(m.Reader.Path, kustFile):          manifesttest.Resources(file),
		path.Join(m.Reader.Path, file):              manifesttest.YAML(output),
	}
	dir, source := m.Entry, name+".yaml"
	marker := encryptedValue([]byte(m.Value), ns, name)
	data := manifesttest.YAML(map[string]string{providerValue: marker})
	expected := configMapModel(m.Reader.identity(), m.Output, map[string]string{providerValue: data})
	warning := persistenceNotice()
	refs := []string{substitutionKey + "=" + source}
	switch mode {
	case generatedEnvironment:
		source = name + ".sops.env"
		dir = path.Join(m.Entry, m.Child.Name)
		entry.Resources = append(entry.Resources, m.Child.Name)
		generator := nativeKustomization(nil)
		generator.GeneratorOptions = entry.GeneratorOptions
		generator.SecretGenerator = []types.SecretArgs{{Name: name, Namespace: ns, EnvSources: []string{source}}}
		files[path.Join(dir, kustFile)] = manifesttest.YAML(generator)
		data = substitutionKey + "=" + marker + "\n"
		expected["data"] = map[string]*string{providerValue: nil}
		warning = persistenceNotice(unreadableVariable(m.inputIdentity(), ""))
	case generatedConfig:
		entry.ConfigMapGenerator = []types.ConfigMapArgs{{Name: name, Namespace: ns, FileSources: refs}}
	case generatedSecret:
		entry.SecretGenerator = []types.SecretArgs{{Name: name, Namespace: ns, FileSources: refs}}
	}
	files[path.Join(dir, source)] = data
	files[path.Join(m.Entry, kustFile)] = manifesttest.YAML(entry)
	copyFiles(r.plan.Files, repository, files)
	r.build(&m.Reader, "", &CLIProperty{Documents: []map[string]any{expected}, Stderr: warning})
}

func (m *substitution) generatedReference(tb testing.TB, r *cliRun) {
	tb.Helper()
	file := m.Output + ".yaml"
	key := m.Reader.Name + ".yaml"
	source := m.Reader.Name + ".sops.yaml"
	input := manifesttest.ConfigMap(m.Reader.Namespace, m.Output, map[string]string{
		providerValue: encryptedValue([]byte(m.Value), m.Reader.Namespace, m.Output),
	})
	data := manifesttest.YAML(opaqueDocument(input, m.Value))
	generator := nativeKustomization([]string{file})
	generator.SecretGenerator = []types.SecretArgs{{Name: m.Ref.Name, FileSources: []string{key + "=" + source}}}
	app := deployment(m.Reader.Workload, "", m.Value)
	ref := &corev1.SecretEnvSource{Name: m.Ref.Name}
	app.Spec.Template.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{SecretRef: ref}}
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(m.Entry, kustFile): manifesttest.YAML(generator),
		path.Join(m.Entry, file):     manifesttest.YAML(app),
		path.Join(m.Entry, source):   data,
	})
	inputData := &corev1.Secret{
		Name: m.Ref.Name,
		Type: corev1.SecretTypeOpaque,
	}
	node, err := yaml.FromMap(manifesttest.Document(inputData))
	assert.NoError(tb, err)
	assert.NoError(tb, node.LoadMapIntoSecretData(map[string]string{key: data}))
	suffix, err := new(hasher.Hasher).Hash(node)
	assert.NoError(tb, err)
	ref.Name += "-" + suffix
	assert.NoError(tb, node.SetName(ref.Name))
	doc, err := node.Map()
	assert.NoError(tb, err)
	r.command.cache = ""
	r.command.Skip.Argument = new("")
	r.build(
		nil,
		"",
		&CLIProperty{
			Documents: []map[string]any{modeledObject(app), doc},
			Stderr:    warningNotice(emptyScanMessage()),
		},
	)
}

func (m *substitution) applicationSettings(tb testing.TB, r *cliRun, shared bool) {
	tb.Helper()
	if m.Reader.Name > m.Child.Name {
		m.Reader, m.Child = m.Child, m.Reader
	}
	ns, name := m.Reader.Namespace, m.Ref.Name
	file := m.Publisher.Name + ".yaml"
	input := path.Join(inputsToken, file)
	settings := map[string]string{}
	for _, app := range []*Owner{&m.Reader, &m.Child} {
		key := strings.ToUpper(strings.ReplaceAll(app.Name, "-", "_"))
		settings[key] = app.Workload.Name + "-" + m.Value
	}
	r.plan.Schema.Inputs = inputsDir
	r.plan.Files[path.Join(inputsDir, file)] = dataDocuments(
		m.Ref.Kind,
		ns,
		map[string]map[string]string{name: settings},
	)
	owner := &corev1.Secret{Name: name, Namespace: ns, StringData: maps.Clone(settings)}
	var overrides []string
	for _, key := range slices.Sorted(maps.Keys(settings)) {
		if shared {
			owner.StringData[key] = encryptedValue([]byte(m.Publisher.Name), ns, key)
		} else {
			overrides = append(overrides, fmt.Sprintf("%s/%s/%s: %s (%s)", m.Ref.Kind, ns, name, key, input))
			settings[key] = m.Publisher.Name + "-" + key
			owner.StringData[key] = settings[key]
		}
	}
	producer := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	source := manifesttest.YAML(owner)
	if shared {
		source = manifesttest.YAML(opaqueDocument(owner, m.Value))
	}
	base := map[string]string{
		path.Join(m.Entry, file):              manifesttest.YAML(producer),
		path.Join(m.Publisher.Path, kustFile): manifesttest.Resources(file),
		path.Join(m.Publisher.Path, file):     source,
	}
	if shared {
		r.command.Skip.Argument = new(manifest.KindCustomResourceDefinition)
		before := m.applicationState(tb, base, settings, m.Publisher.Name)
		after := m.applicationState(tb, base, settings, m.Value)
		route := directoryComparison(r.plan, m.Entry, before.files, after.files)
		for i, state := range []*packageState{&before, &after} {
			r.command.root = []string{baselineToken, repoToken}[i]
			docs := append([]map[string]any{m.Publisher.ownedDocument(tb, owner)}, state.docs...)
			r.build(nil, "", &CLIProperty{Documents: docs})
		}
		deltas := make([]string, len(before.docs))
		for i, app := range []*Owner{&m.Reader, &m.Child} {
			deltas[i] = testutil.UnifiedResource(tb, app.Path, before.docs[i], after.docs[i])
		}
		r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: new(strings.Join(deltas, "\n"))})
	} else {
		after := m.applicationState(tb, base, settings, m.Value)
		copyFiles(r.plan.Files, repository, after.files)
		r.build(nil, "", &CLIProperty{Documents: after.docs, Stderr: persistenceNotice(precedenceWarning(overrides))})
	}
	for _, step := range r.plan.Schema.Case.Steps {
		step.Invoke.Argv = append(step.Invoke.Argv, supplyFlag, input)
	}
}

func (m *substitution) applicationState(
	tb testing.TB,
	base map[string]string,
	settings map[string]string,
	revision string,
) packageState {
	tb.Helper()
	s := packageState{files: maps.Clone(base)}
	for _, app := range []*Owner{&m.Reader, &m.Child} {
		file := app.Name + ".yaml"
		reader := fluxKustomization(app, manifest.BootstrapSourceID)
		reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
		reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: m.Publisher.Name}}
		values := map[string]string{providerValue: revision}
		for key := range settings {
			values[key] = "${" + key + "}"
		}
		output := manifesttest.ConfigMap(app.Namespace, app.Name, values)
		s.files[path.Join(m.Entry, file)] = manifesttest.YAML(reader)
		s.files[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
		s.files[path.Join(app.Path, file)] = manifesttest.YAML(output)
		maps.Copy(values, settings)
		s.docs = append(s.docs, app.ownedDocument(tb, output))
	}
	return s
}
