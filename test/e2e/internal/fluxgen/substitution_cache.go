package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const strictSubstitutions = "--strict-substitutions"

const (
	strictRead = iota
	suppliedConfig
	suppliedSecret
	partialChart
	rawFallback
	producerFile
	producerList
	unreadableName
	unreadableChart
	// ReaderCacheLayouts varies strictness, supplied kind and the stage consuming the variable.
	ReaderCacheLayouts
)

func (m *substitution) readerCheckout(seed, mode uint64) cliRun {
	source := repositorySource(seed)
	if mode >= rawFallback && mode <= producerList {
		source = manifest.BootstrapSourceID
		names := []string{m.Reader.Name, m.Publisher.Name, m.Child.Name}
		slices.Sort(names)
		m.Reader.Name, m.Publisher.Name, m.Child.Name = names[0], names[1], names[2]
		m.Reader.Namespace, m.Publisher.Namespace, m.Child.Namespace = system, system, system
		m.Ref.Name = m.Publisher.Name
		if mode != rawFallback {
			m.Child.Path = path.Join(m.Publisher.Path, m.Child.Name)
		}
	}
	if mode == suppliedSecret || mode == partialChart || mode == unreadableName || mode == unreadableChart {
		m.Ref.Kind = manifest.KindSecret
	}
	command := cliChoice{Entry: m.Entry, Format: jsonFormat, Target: allTarget, cache: m.Reader.Name}
	return newCLIRun(generatedRepository(seed, source), m, &command)
}

// GenerateSubstitutionCache checks strictness and inputs from supplied data, charts and file-backed producers.
func GenerateSubstitutionCache(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	m := substitutionGraph(seed)
	mode := seed % ReaderCacheLayouts
	run := m.readerCheckout(seed, mode)
	if mode == unreadableName || mode == unreadableChart {
		m.offlineReader(&run, seed, mode)
		return run.plan, run.want
	}
	if mode >= rawFallback && mode <= producerList {
		m.fileBackedInput(tb, &run, mode)
		return run.plan, run.want
	}
	owner := &m.Reader
	decl := owner.Name + ".yaml"
	files := map[string]string{}
	ks, _ := m.cacheReader(mode, files)
	files[path.Join(m.Entry, kustFile)] = manifesttest.Resources(decl)
	if mode == partialChart {
		m.partialChart(&run, newReleaseRun(seed), files)
		return run.plan, run.want
	}
	copyFiles(run.plan.Files, repository, files)
	want := func(value string) *CLIProperty {
		doc := configMapModel(owner.identity(), m.Output, map[string]string{providerValue: value})
		if mode == strictRead {
			doc["data"] = map[string]*string{providerValue: nil}
		}
		return &CLIProperty{Documents: []map[string]any{modeledObject(ks), doc}}
	}
	if mode == strictRead {
		run.build(nil, "", want(""))
		reason := fmt.Sprintf(
			"\n  ✗  %s  %s  postBuild: variable not set (strict mode): %q\n",
			manifest.KindKustomization,
			owner.identity().NamespacedName(),
			substitutionKey,
		)
		failed := &CLIProperty{
			Code:      1,
			Documents: []map[string]any{modeledObject(ks)},
			Stderr:    reason + persistenceNotice() + "\n  ✗ 1 failed\n",
		}
		inv := run.build(nil, "", failed)
		inv.Argv = append(inv.Argv, strictSubstitutions)
		run.build(nil, "", want(""))
		fromEnvironment.set(run.build(nil, "", failed), strictSubstitutions, flagTrue)
		fromEnvironment.set(run.build(nil, "", want("")), strictSubstitutions, "false")
		for _, value := range []string{flagTrue, m.Value} {
			inv = run.build(nil, "", want(""))
			fromEnvironment.set(inv, strictSubstitutions, value)
			inv.Argv = append(inv.Argv, strictSubstitutions+"=false")
		}
		ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: ""}}
		run.edit(path.Join(m.Entry, decl), manifesttest.YAML(ks))
		inv = run.build(nil, "", want(""))
		inv.Argv = append(inv.Argv, strictSubstitutions)
		return run.plan, run.want
	}
	input := path.Join(inputsDir, m.Ref.Name+".yaml")
	for i, value := range []string{m.Value, m.Child.Name, m.Child.Name, m.Value} {
		data := dataDocuments(
			m.Ref.Kind,
			owner.Namespace,
			map[string]map[string]string{m.Ref.Name: {substitutionKey: value}},
		)
		if i == 0 {
			run.plan.Files[path.Join(repository, input)] = data
		} else if i%2 != 0 {
			run.edit(input, data)
		}
		inv := run.build(nil, "", want(value))
		inv.Argv = append(inv.Argv, strictSubstitutions, supplyFlag, path.Join(repoToken, input))
	}
	return run.plan, run.want
}

func (m *substitution) partialChart(run *cliRun, r *releaseRun, files map[string]string) {
	id := m.Reader.identity()
	hr := r.id()
	r.bootstrapChart()
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: "${" + substitutionKey + "}"})
	reason := r.requiredValue()
	file := m.Output + ".yaml"
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(r.release)
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	copyFiles(run.plan.Files, repository, files)
	gate := manifest.NamedResource{Name: m.Ref.Name, Namespace: id.Namespace}
	run.invoke(run.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: blockedRoster(id, gate)})
	run.command.cache = m.Child.Name
	report2 := fmt.Sprintf(
		"\n  ✓  %s  %s\n  ✗  %-*s  %s  %s\n\n  ✗ 1 passed · 1 failed   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		len(id.Kind),
		hr.Kind,
		hr.NamespacedName(),
		reason,
	)
	run.plan.Schema.Inputs = inputsDir
	supply := &corev1.Secret{
		Namespace:  id.Namespace,
		Name:       m.Ref.Name,
		StringData: map[string]string{providerValue: m.Value},
	}
	run.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(supply)
	inv := run.invoke(run.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &report2})
	inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, file))
}

func (m *substitution) cacheReader(
	mode uint64,
	files map[string]string,
) (*kustomizev1.Kustomization, *corev1.ConfigMap) {
	owner := &m.Reader
	ks := fluxKustomization(owner, manifest.BootstrapSourceID)
	ks.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	if mode == strictRead {
		ks.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteStrategy: kustomizev1.SubstituteStrategyAlways}
	}
	config := manifesttest.ConfigMap(
		owner.Namespace,
		m.Output,
		map[string]string{providerValue: "${" + substitutionKey + "}"},
	)
	if mode >= rawFallback && mode <= producerList {
		config.Namespace = corev1.NamespaceDefault
	}
	decl, file := owner.Name+".yaml", m.Output+".yaml"
	files[path.Join(m.Entry, decl)] = manifesttest.YAML(ks)
	files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(owner.Path, file)] = manifesttest.YAML(config)
	return ks, config
}

func (m *substitution) fileBackedInput(tb testing.TB, r *cliRun, mode uint64) {
	tb.Helper()
	reader, publisher, child := &m.Reader, &m.Publisher, &m.Child
	source := manifest.BootstrapSourceID
	git := localGitRepository(source)
	cmd := &r.command
	cmd.cache, cmd.Format = "", yamlFormat
	input := m.Ref.Name + ".yaml"
	output := path.Join(reader.Path, m.Output+".yaml")
	files := map[string]string{}
	_, config := m.cacheReader(mode, files)
	setting := manifesttest.ConfigMap(corev1.NamespaceDefault, m.Ref.Name, map[string]string{substitutionKey: m.Value})
	raw := mode == rawFallback
	if raw {
		cmd.Entry = "."
		setting.Namespace = ""
	} else {
		git.Spec.SparseCheckout = []string{"./" + reader.Path, "./" + publisher.Path}
	}
	index := nativeKustomization([]string{relativeTo(tb, publisher.Path, child.Path)})
	index.Namespace = system
	wrap := func() string {
		if mode == producerList {
			return manifesttest.Manifests(manifesttest.List(setting))
		}
		return manifesttest.Manifests(setting)
	}
	files[path.Join(m.Entry, input)] = manifesttest.Manifests(git, fluxKustomization(publisher, source))
	files[path.Join(publisher.Path, kustFile)] = manifesttest.YAML(index)
	files[path.Join(child.Path, kustFile)] = manifesttest.Resources(input)
	files[path.Join(child.Path, input)] = wrap()
	result := func(value string) []map[string]any {
		published := setting.DeepCopy()
		published.Namespace = system
		rendered := config.DeepCopy()
		rendered.Data[providerValue] = value
		return []map[string]any{reader.ownedDocument(tb, rendered), publisher.ownedDocument(tb, published)}
	}
	docs := result(m.Value)
	if raw {
		m.rawReader(tb, r, files, append(docs, child.ownedDocument(tb, setting)))
		return
	}
	route := directoryComparison(r.plan, cmd.Entry, files, files)
	for range 2 {
		r.invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, docs))})
	}
	config.Name += "-" + child.Name
	edits := map[string]string{output: manifesttest.Manifests(config)}
	if mode == producerList {
		setting.Data[substitutionKey] = reader.Name
		edits[path.Join(child.Path, input)] = wrap()
	}
	r.editFiles(nil, edits)
	docs = result(setting.Data[substitutionKey])
	if mode == producerFile {
		docs = docs[:1]
	}
	inv := r.invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, docs))})
	inv.Argv = append(inv.Argv, route.flag)
}

func (m *substitution) rawReader(tb testing.TB, r *cliRun, files map[string]string, docs []map[string]any) {
	tb.Helper()
	reader, child := &m.Reader, &m.Child
	source := manifest.BootstrapSourceID
	alternate := *child
	alternate.Name, alternate.Namespace = m.Value, m.Value
	wrong := fluxKustomization(&alternate, source)
	pointer := "/" + child.Name + "/" + m.Value
	wrong.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap},
			Patch:  string(manifesttest.JSON([]fluxpatch.JSON6902{replaceOperation(pointer, m.Value)}).Raw),
		},
	}
	files[path.Join(m.Entry, child.Name+".yaml")] = manifesttest.Manifests(fluxKustomization(child, source), wrong)
	copyFiles(r.plan.Files, repository, files)
	r.build(reader, "", &CLIProperty{Stdout: new(documentStream(tb, docs[:1]))})

	reason := fmt.Sprintf(
		"kustomize build %s: replace operation does not apply: doc is missing path: %s: missing value",
		wrong.Spec.Path,
		pointer,
	)
	message := fmt.Sprintf(
		"\n  ✗  %s  %s  %s\n\n  ✗ 1 failed\n",
		wrong.Kind,
		alternate.identity().NamespacedName(),
		reason,
	)
	r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(documentStream(tb, docs)), Stderr: message})
}

func (r *releaseRun) bootstrapChart() {
	r.release = testutil.HelmRelease(
		r.release.Name,
		r.release.Namespace,
		r.release.Spec.Chart.Spec.Chart,
		manifest.BootstrapSourceID,
	)
}

func (m *substitution) offlineReader(r *cliRun, seed, mode uint64) {
	owner := &m.Reader
	id := owner.identity()
	ref := manifest.NamedResource{Kind: m.Ref.Kind, Namespace: id.Namespace, Name: m.Ref.Name}
	output, key := owner.Name+".yaml", substitutionKey
	input := m.Ref.Name + ".yaml"
	files := map[string]string{path.Join(m.Entry, kustFile): manifesttest.Resources(output, input)}
	command, field := "ks", "substituteFrom"
	reason := "document 1: ConfigMap missing metadata.name"
	warning := unreadableVariable(ref, "")
	readable := ""
	if mode == unreadableChart {
		chart := newReleaseRun(seed)
		chart.bootstrapChart()
		chart.release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: m.Ref.Kind, Name: m.Ref.Name}}
		id, command, field, key = chart.id(), "hr", "valuesFrom", chartutil.ValuesfileName
		reason = chart.requiredValue()
		writeChart(files, chart.release.Spec.Chart.Spec.Chart, chart.chart)
		files[path.Join(m.Entry, output)] = manifesttest.YAML(chart.release)
		warning = omittedValue(id, m.Ref.Kind, m.Ref.Name, fmt.Sprintf("key %q is SOPS-encrypted and unreadable", key))
		readable = manifesttest.YAML(map[string]string{providerValue: ""})
	} else {
		k := fluxKustomization(owner, manifest.BootstrapSourceID)
		k.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
		files[path.Join(m.Entry, output)] = manifesttest.YAML(k)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(output)
		files[path.Join(owner.Path, output)] = manifesttest.YAML(manifesttest.ConfigMap("", "${"+key+"}", nil))
	}
	encrypted := encryptedValue([]byte(m.Value), id.Namespace, m.Ref.Name)
	inputFile := path.Join(m.Entry, input)
	document := func(value string) string {
		return manifesttest.YAML(
			&corev1.Secret{Namespace: id.Namespace, Name: m.Ref.Name, StringData: map[string]string{key: value}},
		)
	}
	files[inputFile] = document(encrypted)
	copyFiles(r.plan.Files, repository, files)
	r.command.Target = command
	scope := cliScope{Name: id.Name}
	skip := fmt.Sprintf(
		"\n  ‒  %s  %s  cannot render offline: unreadable inputs %s %s %s key %q (reference 1): %s\n\n  ✓ 0 passed · 1 skipped   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		field,
		m.Ref.Kind,
		ref.NamespacedName(),
		key,
		reason,
	)
	fail := fmt.Sprintf("\n  ✗  %s  %s  %s\n\n  ✗ 0 passed · 1 failed   <DUR>\n", id.Kind, id.NamespacedName(), reason)
	for range 2 {
		r.invoke(r.command.step(testVerb, scope), &CLIProperty{Stdout: &skip, Stderr: persistenceNotice(warning)})
	}
	r.edit(inputFile, document(readable))
	for range 2 {
		r.invoke(r.command.step(testVerb, scope), &CLIProperty{Code: 1, Stdout: &fail})
	}
}
