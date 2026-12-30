package fluxgen

import (
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type generatorRevision struct {
	recipe                                               *types.Kustomization
	sibling                                              map[string]any
	files                                                map[string]string
	dir                                                  string
	output, config, substituted, static, release, secret map[string]any
}

func (g *generatorRevision) add(name string, obj runtime.Object) {
	file := name + ".yaml"
	g.recipe.Resources = append(g.recipe.Resources, file)
	g.files[path.Join(g.dir, file)] = manifesttest.YAML(obj)
}

func (g *generatorRevision) chartReader(tb testing.TB, r *entryScope, value string, revision int) {
	tb.Helper()
	app, peer := &r.app, &r.peer
	file := r.value + "-" + app.Name + ".yaml"
	g.recipe.Configurations = []string{file}
	g.files[path.Join(g.dir, file)] = testutil.ValuesReferences(manifest.KindConfigMap, manifest.KindSecret)
	chartDir := path.Join(chartutil.ChartsDir, r.value)
	hr := testutil.HelmRelease(peer.Name, peer.Namespace, chartDir, manifest.BootstrapSourceID)
	hr.Spec.ValuesFrom = []helmv2.ValuesReference{
		{Kind: manifest.KindConfigMap, Name: app.Name, ValuesKey: chartutil.ValuesfileName},
		{Kind: manifest.KindSecret, Name: peer.Name, ValuesKey: chartutil.ValuesfileName},
	}
	g.add(r.value, hr)
	hr.Spec.ValuesFrom[0].Name = manifest.DocIdentity(g.config).Name
	hr.Spec.ValuesFrom[1].Name = manifest.DocIdentity(g.secret).Name
	g.release = app.ownedDocument(tb, hr)
	data := map[string]string{providerValue: value, "image": app.Workload.Image, replicaField: strconv.Itoa(revision)}
	expressions := map[string]string{}
	for key := range data {
		expressions[key] = "{{ .Values." + key + " }}"
	}
	chart := configMapChart(
		r.value,
		peer.Namespace,
		"1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10),
		expressions,
	)
	chart.Values = map[string]any{providerValue: app.Name}
	writeChart(g.files, chartDir, chart)
	g.output = configMapModel(testutil.HelmReleaseID(peer.Namespace, hr.Name), chart.Name(), data)
}

func (g *generatorRevision) valuesFile(name, body string) []string {
	file := name + ".yaml"
	g.files[path.Join(g.dir, file)] = body
	return []string{chartutil.ValuesfileName + "=" + file}
}

func (g *generatorRevision) configInput(tb testing.TB, namespace, name string, data map[string]any) *corev1.ConfigMap {
	tb.Helper()
	body := manifesttest.YAML(data)
	g.recipe.ConfigMapGenerator = append(
		g.recipe.ConfigMapGenerator,
		types.ConfigMapArgs{Name: name, FileSources: g.valuesFile(name, body)},
	)
	cm := manifesttest.ConfigMap(namespace, name, map[string]string{chartutil.ValuesfileName: body})
	appendGeneratorHash(tb, cm)
	return cm
}

func (r *entryScope) generatedDependents(tb testing.TB, seed uint64) {
	tb.Helper()
	app, peer := &r.app, &r.peer
	app.Namespace = peer.Namespace
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	g := generatorRevision{files: map[string]string{}, dir: app.Path, recipe: nativeKustomization(nil)}
	g.recipe.Namespace = peer.Namespace
	key := r.value + ".yaml"
	g.recipe.Configurations = []string{key}
	g.files[path.Join(app.Path, key)] = testutil.ValuesReferences(manifest.KindConfigMap)
	n := len(r.allOwners)
	values := map[string]any{providerValue: r.value, replicaField: n}
	generated := g.configInput(tb, peer.Namespace, app.Name, values)
	// The owner's own input must be promoted before Kustomize rewrites the generated values reference.
	input := manifesttest.ConfigMap(app.Namespace, r.value, map[string]string{substitutionKey: app.Name})
	g.add(app.Name+"-"+peer.Name, input)
	owner := fluxKustomization(app, source)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, input.Name)
	dir := path.Join(chartutil.ChartsDir, r.value)
	first := testutil.HelmRelease(peer.Name, peer.Namespace, dir, source)
	first.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: app.Name}}
	g.add(peer.Name, first)
	first.Spec.ValuesFrom[0].Name = generated.Name
	second := testutil.HelmRelease(app.Name, app.Namespace, dir, source)
	second.Spec.DependsOn = []helmv2.DependencyReference{{Name: first.Name}}
	second.Spec.Values = manifesttest.JSON(values)
	g.files[path.Join(app.Path, kustFile)] = manifesttest.YAML(g.recipe)
	g.files[path.Join(r.command.Entry, key)] = manifesttest.Manifests(localGitRepository(source), owner, second)
	output := manifesttest.ConfigMap(
		peer.Namespace,
		"{{ .Release.Name }}-"+r.value,
		map[string]string{providerValue: valueExpression, replicaField: "{{ .Values." + replicaField + " }}"},
	)
	writeChart(g.files, dir, manifestChart(r.value, "1.0."+strconv.FormatUint(seed, 10), output))
	copyFiles(r.plan.Files, repository, g.files)
	cmd := &r.command
	cmd.Format = jsonFormat
	probe := func(target string, id manifest.NamedResource, docs []map[string]any) {
		cmd.Target, cmd.Scope = target, cliScope{Name: id.Name, Namespace: id.Namespace}
		r.build(nil, "", &CLIProperty{Documents: docs})
		r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(id)})
	}
	for _, hr := range []*helmv2.HelmRelease{first, second} {
		id := testutil.HelmReleaseID(hr.Namespace, hr.Name)
		data := map[string]string{providerValue: r.value, replicaField: strconv.Itoa(n)}
		probe("hr", id, []map[string]any{configMapModel(id, id.Name+"-"+r.value, data)})
	}
	probe("ks", app.identity(), app.ownedDocuments(tb, input, generated, first))
	workers := [...]string{"1", "2", "4"}
	for _, step := range r.plan.Schema.Case.Steps {
		args := step.Invoke.Argv
		args[slices.Index(args, concurrencyFlag)+1] = workers[(seed/InputCoverageLayouts)%uint64(len(workers))]
	}
}

func (g *generatorRevision) dataFiles(tb testing.TB, r *entryScope, mode uint64, revision int) {
	tb.Helper()
	app, peer := &r.app, &r.peer
	owned := mode == chartGenerators || mode == expandedGenerators
	document := func(obj runtime.Object) map[string]any {
		if owned {
			return app.ownedDocument(tb, obj)
		}
		return manifesttest.Document(obj)
	}
	image := app.Workload.Image
	if mode != standaloneSecret {
		data := map[string]any{replicaField: revision}
		if mode != expandedGenerators {
			data["image"] = image
		}
		g.config = document(g.configInput(tb, peer.Namespace, app.Name, data))
	}
	value := r.value + "-" + strconv.Itoa(revision)
	if mode != standaloneConfig {
		data := map[string]string{providerValue: value}
		if mode != expandedGenerators {
			data["image"] = image
		}
		body := manifesttest.YAML(data)
		g.recipe.SecretGenerator = []types.SecretArgs{{Name: peer.Name, FileSources: g.valuesFile(peer.Name, body)}}
		secret := &corev1.Secret{Name: peer.Name, Namespace: peer.Namespace, Type: corev1.SecretTypeOpaque}
		if owned {
			secret.Labels = ownerLabels(app.identity())
		}
		g.secret = generatorSecretDocument(tb, secret, map[string]string{chartutil.ValuesfileName: body})
	}
	switch mode {
	case chartGenerators:
		g.chartReader(tb, r, value, revision)
	case expandedGenerators:
		g.add(r.value, app.customDefinition())
		data := map[string]any{
			replicaField:  revision,
			providerValue: "${" + substitutionKey + "}",
			"fallback":    "${MISSING:=" + r.value + "}",
		}
		expanded := g.configInput(tb, peer.Namespace, "b-"+app.Name, data)
		data[providerValue], data["fallback"] = r.value, r.value
		expanded.Data[chartutil.ValuesfileName] = manifesttest.YAML(data)
		g.substituted = document(expanded)
		const suffixSize = 10
		suffix := strings.Repeat(string("bc"[revision-1]), suffixSize)
		unrelated := manifesttest.ConfigMap(
			peer.Namespace,
			"z-"+peer.Name+"-"+suffix,
			map[string]string{providerValue: value},
		)
		g.add("z-"+peer.Name, unrelated)
		g.static = document(unrelated)
	}
}

func (r *entryScope) fileGenerators(tb testing.TB, mode uint64, side Side) *generatorRevision {
	tb.Helper()
	app, peer := &r.app, &r.peer
	source := manifest.BootstrapSourceID
	revision := int(side)
	input := &generatorRevision{recipe: nativeKustomization(nil), files: map[string]string{}, dir: r.command.Entry}
	owned := mode == chartGenerators || mode == expandedGenerators
	recipe := input.recipe
	recipe.Namespace = peer.Namespace
	if owned {
		input.dir = app.Path
		ks := fluxKustomization(app, source)
		member := app.Name + ".yaml"
		if mode == expandedGenerators {
			ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: r.value}}
			input.files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(member)
		}
		input.files[path.Join(r.command.Entry, member)] = manifesttest.Manifests(localGitRepository(source), ks)
	}
	if !owned {
		sibling := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: r.value})
		input.add(r.value, sibling)
		sibling.Namespace = peer.Namespace
		input.sibling = manifesttest.Document(sibling)
	}

	input.dataFiles(tb, r, mode, revision)

	input.files[path.Join(input.dir, kustFile)] = manifesttest.YAML(recipe)
	return input
}

func (g *generatorRevision) unified(tb testing.TB, right *generatorRevision) *string {
	tb.Helper()
	var changes []string
	add := func(dir string, before, after map[string]any, paired bool) {
		if before == nil {
			return
		}
		if !paired {
			changes = append(changes, testutil.UnifiedResource(tb, dir, before, after))
			return
		}
		id := manifest.DocIdentity(after)
		label := id.Kind + " " + id.NamespacedName() + " (" + dir + ")"
		changes = append(
			changes,
			testutil.UnifiedChange(tb, label, manifesttest.YAML(before), manifesttest.YAML(after)),
		)
	}
	add("", g.output, right.output, false)
	add(g.dir, g.config, right.config, true)
	add(g.dir, g.substituted, right.substituted, true)
	add(g.dir, g.static, right.static, false)
	add(g.dir, g.release, right.release, false)
	add(g.dir, g.secret, right.secret, true)
	return new(strings.Join(changes, "\n"))
}

func (r *entryScope) generatorEdits(tb testing.TB, mode uint64) {
	tb.Helper()
	schema := &r.plan.Schema
	schema.Repositories[0] = fixtureRepository(manifest.BootstrapSourceID)
	schema.Commits = nil
	cmd := &r.command
	cmd.root = "."
	r.app.Namespace = system
	before := r.fileGenerators(tb, mode, Base)
	after := r.fileGenerators(tb, mode, Head)
	routes := r.snapshotRoutes(before.files, after.files, true)
	original := syncCommit(r.value, "", "", 0)
	original.Repository = baseline
	schema.Commits = append(schema.Commits, original)
	test := &schema.Case
	test.Setup = append(test.Setup, testfixture.Operation{Commit: original.Name})
	test.ReuseCache = true
	test.Directory = repoToken
	run := func(command cliChoice, route comparisonInput, format string, want *CLIProperty) {
		step := command.diff(route, format)
		if mode == expandedGenerators {
			step.Invoke.ProbeGeneratorPath = relativeTo(tb, cmd.Entry, r.app.Path)
		}
		step.Invoke.Argv = append(step.Invoke.Argv, "--"+skipKindsFlag+"="+manifest.KindCustomResourceDefinition)
		r.invoke(step, want)
	}
	want := CLIProperty{Stdout: before.unified(tb, after)}
	if mode == expandedGenerators {
		want.Work = &PackageWork{Cached: r.app.identity()}
	}
	run(*cmd, routes[0], diffVerb, &want)
	committed := *cmd
	committed.cache = r.peer.Name
	if mode != expandedGenerators {
		committed.Target = ""
	}
	run(committed, routes[1], diffVerb, &want)
	if mode == standaloneConfig {
		left := presentation{paired: true, documents: []map[string]any{before.config, before.sibling}}
		right := presentation{documents: []map[string]any{after.config, after.sibling}}
		run(
			*cmd,
			routes[0],
			string(diff.FormatHuman),
			&CLIProperty{Stdout: left.nativeReport(tb, diff.FormatHuman, &right, false)},
		)
		change := documentChange(&diff.Parent{Path: cmd.Entry}, before.config, after.config)
		run(
			*cmd,
			routes[0],
			jsonFormat,
			&CLIProperty{
				Stdout: jsonOutput(tb, diffReport{Changes: []diff.Change{change}, Suppressed: []diff.Suppression{}}),
			},
		)
	}
}
