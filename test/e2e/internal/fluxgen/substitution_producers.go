package fluxgen

import (
	"encoding/base64"
	"maps"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	directInput = iota
	inheritedInput
	transformedInput
	publisherLayouts
)

// ProducerLayouts covers direct, inherited and transformed reads of each kind plus bootstrap and image readers.
const ProducerLayouts = publisherLayouts*2 + 2

// GenerateProducer varies how a reader learns its input and where the input acquires its final contents.
func GenerateProducer(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	m := substitutionGraph(seed)
	m.Publisher.Namespace, m.Child.Namespace = m.Reader.Namespace, m.Reader.Namespace
	mode := seed % ProducerLayouts
	role := mode % publisherLayouts
	if mode >= publisherLayouts && mode < 2*publisherLayouts {
		m.Ref.Kind = manifest.KindSecret
	}
	m.Ref.Optional = role != transformedInput
	command := cliChoice{Entry: m.Entry, Target: allTarget, Format: jsonFormat, cache: m.Reader.Name}
	run := newCLIRun(generatedRepository(seed, repositorySource(seed)), &m, &command)
	if mode == 2*publisherLayouts {
		m.bootstrapInputs(&run)
		return run.plan, run.want
	}
	images := mode == ProducerLayouts-1
	if images {
		role = directInput
	}
	old, now := m.producerSnapshot(tb, role, Base, images), m.producerSnapshot(tb, role, Head, images)
	comparison := directoryComparison(run.plan, m.Entry, old.files, old.files)
	run.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	run.plan.Schema.Overlays = []testfixture.Overlay{writeOverlay(run.plan.Files, headCommit, old.files, now.files)}
	run.plan.Schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}, {Overlay: headCommit}}
	base := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	if images {
		delta := testutil.UnifiedResource(tb, m.Reader.Path, old.build.Documents[0], now.build.Documents[0])
		run.invoke(run.command.diff(base, diffVerb), &CLIProperty{Stdout: &delta})
		return run.plan, run.want
	}
	if role != inheritedInput {
		run.concurrentReads(&now.build)
		permitted := run.build(nil, "", &now.build)
		permitted.Argv = append(permitted.Argv, "--allow-missing-kinds", m.Ref.Kind)
	}
	count := 1
	if role == inheritedInput {
		count++
	}
	selected := &CLIProperty{Documents: now.build.Documents[:count]}
	inv := run.build(nil, "", selected)
	inv.Argv = append(inv.Argv, base.flag)
	if role == transformedInput || role == directInput && m.Ref.Kind == manifest.KindConfigMap {
		inv = run.build(nil, "", selected)
		inv.Argv = append(inv.Argv, comparison.flag)
	}
	if role == transformedInput {
		inv = run.build(nil, "", selected)
		inv.Argv = append(inv.Argv, comparison.flag, "--allow-missing-kinds", m.Ref.Kind)
	} else if role == directInput && m.Ref.Kind == manifest.KindConfigMap {
		inv = run.build(nil, "", selected)
		inv.Env[optionKey(baseFlag)] = plumbing.HEAD.String()
	}
	return run.plan, run.want
}

func (r *cliRun) concurrentReads(want *CLIProperty) {
	for _, count := range []string{"2", "8"} {
		inv := r.build(nil, "", want)
		inv.Argv[slices.Index(inv.Argv, concurrencyFlag)+1] = count
	}
}

func (m *substitution) producerSnapshot(tb testing.TB, role uint64, side Side, images bool) substitutionState {
	tb.Helper()
	ns, files := m.Reader.Namespace, map[string]string{}
	reader := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{m.Ref}}
	version := [...]string{Base: m.Publisher.Name, Head: m.Child.Name}[side]
	expression := "${" + substitutionKey + ":=" + m.Publisher.Name + "}"
	output := manifesttest.ConfigMap(ns, m.Output, map[string]string{providerValue: expression})
	output.Labels = map[string]string{providerValue: version}
	file := m.Output + ".yaml"
	files[path.Join(m.Reader.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(output)
	output.Data[providerValue] = m.Value
	output.Labels = ownerLabels(m.Reader.identity())
	output.Labels[providerValue] = version
	docs := []map[string]any{modeledObject(output)}
	if images {
		workload := m.Reader.Workload
		workload.Image += "-" + expression + "-" + version
		resource := deployment(workload, ns, m.Reader.Name)
		files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(resource)
		resource.Spec.Template.Spec.Containers[0].Image = m.Reader.Workload.Image + "-" + m.Value + "-" + version
		resource.Labels = ownerLabels(m.Reader.identity())
		docs[0] = modeledObject(resource)
	}
	pub := fluxKustomization(&m.Publisher, manifest.BootstrapSourceID)
	if role == inheritedInput {
		child := reader
		reader = fluxKustomization(&m.Child, manifest.BootstrapSourceID)
		reader.Spec.PostBuild = child.Spec.PostBuild
		child.Spec.PostBuild = nil
		files[path.Join(m.Child.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(m.Child.Path, file)] = manifesttest.YAML(child)
		child.Spec.PostBuild = reader.Spec.PostBuild
		child.Labels = ownerLabels(m.Child.identity())
		docs = append(docs, modeledObject(child))
		reader.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization},
				Patch:  addPatch("/spec/postBuild", child.Spec.PostBuild),
			},
		}
	}
	if role != transformedInput {
		reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: pub.Name}}
	}
	data := m.publisherData(tb, files, pub, role == transformedInput)
	if m.Ref.Kind == manifest.KindConfigMap {
		docs = append(docs, data)
	}
	files[path.Join(m.Entry, file)] = manifesttest.Manifests(reader, pub)
	if role != transformedInput {
		files[path.Join(m.Entry, kustFile)] = manifesttest.Resources(file)
		other := Owner{Name: m.Reader.Name + "-" + m.Publisher.Name, Namespace: ns, Path: m.Child.Name}
		files[path.Join(m.Entry, other.Name+".yaml")] = manifesttest.YAML(
			fluxKustomization(&other, manifest.BootstrapSourceID),
		)
		files[path.Join(other.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(other.Path, file)] = manifesttest.YAML(deployment(m.Child.Workload, ns, m.Publisher.Name))
		docs = append(docs, modeledObject(reader), modeledObject(pub))
	}
	return substitutionState{files: files, build: CLIProperty{Documents: docs}}
}

func (m *substitution) publisherData(
	tb testing.TB,
	files map[string]string,
	pub *kustomizev1.Kustomization,
	transformed bool,
) map[string]any {
	tb.Helper()
	k := nativeKustomization(nil)
	k.Namespace = pub.Namespace
	name := m.Ref.Name
	data := manifesttest.ConfigMap(pub.Namespace, name, map[string]string{substitutionKey: m.Value})
	if transformed {
		file := name + ".yaml"
		k.Resources = []string{file}
		object := manifesttest.YAML(manifesttest.ConfigMap(m.Child.Name, name, data.Data))
		if m.Ref.Kind == manifest.KindSecret {
			object = manifesttest.YAML(
				&corev1.Secret{
					Name:      name,
					Namespace: m.Child.Name,
					Data:      map[string][]byte{substitutionKey: []byte(m.Value)},
				},
			)
		}
		files[path.Join(m.Publisher.Path, file)] = object
	} else {
		file := name + ".env"
		k.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		value := m.Value
		if m.Ref.Kind == manifest.KindSecret {
			k.SecretGenerator = make([]types.SecretArgs, 1)
			k.SecretGenerator[0].Name, k.SecretGenerator[0].EnvSources = name, []string{file}
			value = base64.StdEncoding.EncodeToString([]byte(value))
		} else {
			k.ConfigMapGenerator = []types.ConfigMapArgs{{Name: name, EnvSources: []string{file}}}
			data.Annotations = generatorOrigin(
				tb,
				kustFile,
				manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}),
			)
		}
		files[path.Join(m.Publisher.Path, file)] = substitutionKey + "=" + pub.Name + "\n"
		op := replaceOperation("/data/"+substitutionKey, value)
		pub.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: m.Ref.Kind, Name: name},
				Patch:  string(manifesttest.JSON([]fluxpatch.JSON6902{op}).Raw),
			},
		}
	}
	files[path.Join(m.Publisher.Path, kustFile)] = manifesttest.YAML(k)
	return m.Publisher.ownedDocument(tb, data)
}

func (m *substitution) bootstrapInputs(r *cliRun) {
	r.command.cache = ""
	m.Ref.Optional = false
	app := fluxKustomization(&m.Reader, manifest.BootstrapSourceID)
	app.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{m.Ref}}
	env, file, decl := m.Reader.Name+".env", m.Publisher.Name+".txt", m.Output+".yaml"
	data := map[string]string{substitutionKey: m.Value, providerValue: m.Reader.Name, appName: m.Child.Name}
	config := nativeKustomization([]string{decl})
	config.Namespace = m.Reader.Namespace
	config.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	config.ConfigMapGenerator = []types.ConfigMapArgs{
		{
			Name:           m.Ref.Name,
			EnvSources:     []string{env},
			FileSources:    []string{providerValue + "=" + file},
			LiteralSources: []string{appName + "=" + m.Child.Name},
		},
	}
	expressions := map[string]string{}
	for key := range data {
		expressions[key] = "${" + key + "}"
	}
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(m.Entry, env):            substitutionKey + "=" + m.Value + "\n",
		path.Join(m.Entry, file):           m.Reader.Name,
		path.Join(m.Entry, decl):           manifesttest.YAML(app),
		path.Join(m.Entry, kustFile):       manifesttest.YAML(config),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(decl),
		path.Join(m.Reader.Path, decl): manifesttest.YAML(
			manifesttest.ConfigMap(m.Reader.Namespace, m.Output, expressions),
		),
	})
	r.concurrentReads(
		&CLIProperty{
			Documents: []map[string]any{
				modeledObject(app),
				modeledObject(manifesttest.ConfigMap(m.Reader.Namespace, m.Ref.Name, data)),
				configMapModel(m.Reader.identity(), m.Output, data),
			},
		},
	)
}

func (m *substitution) publishedVersion(tb testing.TB, r *cliRun) {
	tb.Helper()
	seed := *r.plan.Schema.Source.Seed
	source := manifest.BootstrapSourceID
	if seed/VariableInputs%2 != 0 {
		source = repositorySource(seed)
	}
	files := m.versionOwners(source)
	file := path.Join(m.Reader.Path, m.Ref.Name+".env")
	series := "1." + strconv.FormatUint(seed, 10) + "."
	versions := [2]string{series + "0", series + "1"}
	changes := m.versionOutputs(tb, files, source, versions)
	report := diffReport{Changes: changes, Suppressed: []diff.Suppression{}}
	route := writeComparison(r.plan, Committed, m.Entry, func(side Side) map[string]string {
		tree := maps.Clone(files)
		tree[file] = substitutionKey + "=" + versions[side-Base] + "\n"
		return tree
	})
	scenario := &r.plan.Schema.Case
	scenario.Setup = []testfixture.Operation{*route.prepare}
	for _, revision := range []string{baseCommit, headCommit} {
		if revision == headCommit {
			scenario.Steps = append(scenario.Steps, testfixture.Step{ID: baseCommit, Edit: route.restore})
			route.flag = baseFlag + "=@@commit:" + headCommit + "@@"
			for i := range changes {
				changes[i].Old, changes[i].New = changes[i].New, changes[i].Old
			}
		}
		r.command.cache = revision
		r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
	}
}

func (m *substitution) versionOwners(source manifest.NamedResource) map[string]string {
	files := map[string]string{}
	env := func(dir, name string, inline bool) {
		generator := types.ConfigMapArgs{Name: name, EnvSources: []string{path.Join("..", name+".env")}}
		opts := &types.GeneratorOptions{DisableNameSuffixHash: true}
		recipe := nativeKustomization(nil)
		if inline {
			generator.Namespace = m.Reader.Namespace
			generator.Options = opts
		} else {
			recipe.Namespace = m.Reader.Namespace
			recipe.GeneratorOptions = opts
		}
		recipe.ConfigMapGenerator = []types.ConfigMapArgs{generator}
		files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	}
	entryFile := m.Child.Name + ".yaml"
	entry := nativeKustomization([]string{entryFile, m.Publisher.Name})
	if source != manifest.BootstrapSourceID {
		key := source.Name + ".yaml"
		files[path.Join(m.Entry, key)] = manifesttest.YAML(localGitRepository(source))
		entry.Resources = append(entry.Resources, key)
	}
	files[path.Join(m.Entry, kustFile)] = manifesttest.YAML(entry)
	env(path.Join(m.Entry, m.Publisher.Name), m.Child.Name, true)
	files[path.Join(m.Entry, m.Child.Name+".env")] = substitutionKey + "=" + source.Kind + "\n"
	wrapper := fluxKustomization(&m.Child, source)
	wrapper.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Child.Name)
	files[path.Join(m.Entry, entryFile)] = manifesttest.YAML(wrapper)
	source.Kind = "${" + substitutionKey + "}"
	publisher := fluxKustomization(&m.Publisher, source)
	reader := fluxKustomization(&m.Reader, source)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: publisher.Name}}
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(m.Ref.Kind, m.Ref.Name)
	files[path.Join(m.Child.Path, kustFile)] = manifesttest.Resources(entryFile)
	files[path.Join(m.Child.Path, entryFile)] = manifesttest.Manifests(publisher, reader)
	env(m.Publisher.Path, m.Ref.Name, false)
	return files
}

func (m *substitution) versionOutputs(
	tb testing.TB,
	files map[string]string,
	source manifest.NamedResource,
	versions [2]string,
) []diff.Change {
	tb.Helper()
	ns := m.Reader.Namespace
	chartDir := path.Join(chartutil.ChartsDir, m.Output)
	release := testutil.HelmRelease(m.Child.Name, ns, chartDir, source)
	release.Spec.TargetNamespace = m.Publisher.Name
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: inputValue})
	image, _, _ := strings.Cut(m.Reader.Workload.Image, ":")
	app := deployment(m.Reader.Workload, release.Spec.TargetNamespace, m.Value)
	app.Spec.Template.Spec.Containers[0].Image = image + ":" + valueExpression
	writeChart(files, chartDir, manifestChart(m.Output, "1.0.0", app))

	set := operatorSetObject(m.Output, "")
	set.Spec.ResourcesTemplate = manifesttest.YAML(release)
	input := func(value string) []fluxopv1.ResourceSetInput {
		return []fluxopv1.ResourceSetInput{manifesttest.SetInput(map[string]any{providerValue: value})}
	}
	set.Spec.Inputs = input("${" + substitutionKey + "}")
	file := set.Name + ".yaml"
	recipe := nativeKustomization([]string{file})
	recipe.Namespace = ns
	files[path.Join(m.Reader.Path, kustFile)] = manifesttest.YAML(recipe)
	files[path.Join(m.Reader.Path, file)] = manifesttest.YAML(set)

	set.Namespace = ns
	set.Labels = ownerLabels(m.Reader.identity())
	release.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Name: set.Name, Namespace: ns},
	)
	hr := diff.Parent{NamedResource: testutil.HelmReleaseID(ns, release.Name)}
	app.Labels = ownerLabels(hr.NamedResource)
	cm := manifesttest.ConfigMap(ns, m.Ref.Name, nil)
	cm.Annotations = generatorOrigin(tb, kustFile, manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}))
	cm.Labels = ownerLabels(m.Publisher.identity())
	reader := diff.Parent{NamedResource: m.Reader.identity(), Path: m.Reader.Path}
	publisher := diff.Parent{NamedResource: m.Publisher.identity(), Path: m.Publisher.Path}
	project := func(value string) []map[string]any {
		cm.Data = map[string]string{substitutionKey: value}
		set.Spec.Inputs = input(value)
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
		app.Spec.Template.Spec.Containers[0].Image = image + ":" + value
		return []map[string]any{modeledObject(app), modeledObject(cm), modeledObject(release), modeledObject(set)}
	}
	left, right := project(versions[0]), project(versions[1])
	parents := []*diff.Parent{&hr, &publisher, &reader, &reader}
	rows := make([]diff.Change, len(parents))
	for i, p := range parents {
		rows[i] = documentChange(p, left[i], right[i])
	}
	sort.SliceStable(
		rows,
		func(i, j int) bool { return rows[i].Parent.NamedResource.Compare(rows[j].Parent.NamedResource) < 0 },
	)
	return rows
}
