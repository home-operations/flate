package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateHelmValues predicts chart values independently of the source that supplies them.
func GenerateHelmValues(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		schema = iota
		target
		opaque
		ordered
		required
		indirect
		modes
	)
	r := newReleaseRun(seed)
	switch seed % modes {
	case schema:
		r.schemaEdit(tb)
	case target:
		r.listValue()
	case opaque:
		r.staleValues()
	case ordered:
		r.orderedReleases(true)
	case required:
		r.unreadable(tb)
	case indirect:
		r.templatedValue(seed/modes&1 != 0)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, seed % modes}).Raw
	return r.plan, r.want
}

func (r *releaseRun) schemaEdit(tb testing.TB) {
	tb.Helper()
	id := r.id()
	peer := r.peer
	number, flag := peer.Name, providerValue
	const maxCount = 100
	count := int(*r.plan.Schema.Source.Seed%maxCount) + 1
	r.chart.Schema = manifesttest.JSON(apix.JSONSchemaProps{
		Type:       schemaObject,
		Required:   []string{number},
		Properties: map[string]apix.JSONSchemaProps{number: {Type: "integer"}, flag: {Type: "boolean"}},
	}).Raw
	field := fmt.Sprintf("{{ index .Values %q }}", number)
	template := manifesttest.ConfigMap(id.Namespace, id.Name, map[string]string{providerValue: field})
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	r.release.Spec.Values = manifesttest.JSON(map[string]int{number: count})
	base := r.files()
	base[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&peer, r.source))
	file := path.Join(peer.Path, peer.Name+".yaml")
	before := manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{providerValue: r.value})
	base[file] = manifesttest.YAML(before)
	copyFiles(r.plan.Files, repository, base)
	before.Labels = ownerLabels(peer.identity())
	original := modeledObject(before)
	r.command.Target = allTarget
	r.build(
		nil,
		manifest.KindConfigMap,
		&CLIProperty{
			Documents: []map[string]any{
				original,
				configMapModel(id, id.Name, map[string]string{providerValue: strconv.Itoa(count)}),
			},
		},
	)
	r.release.Spec.Values = manifesttest.JSON(common.Values{number: r.value, flag: []bool{true}})
	changed := r.files()
	after := manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{providerValue: id.Name})
	changed[file] = manifesttest.YAML(after)
	after.Labels = ownerLabels(peer.identity())
	updated := modeledObject(after)
	s := &r.plan.Schema
	s.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, headCommit, nil, changed)}
	s.Commits = append(s.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	scenario := &s.Case
	scenario.Steps = append(
		scenario.Steps,
		testfixture.Step{ID: headCommit, Edit: &testfixture.Operation{Commit: headCommit}},
	)
	reason := fmt.Sprintf(
		"helm template: values don't meet the specifications of the schema(s) in the following chart(s):\n         %s:\n         - at '/%s': got string, want integer\n         - at '/%s': got array, want boolean",
		r.chart.Name(),
		number,
		flag,
	)
	failure := r.failure(reason)
	failure.Documents = []map[string]any{updated}
	r.build(nil, manifest.KindConfigMap, failure)
	report := fmt.Sprintf(
		"\n  ✓  %s  %s\n  ✗  %s    %s  %s\n  ✓  %s  %s\n\n  ✗ 2 passed · 1 failed   <DUR>\n",
		peer.identity().Kind,
		peer.identity().NamespacedName(),
		id.Kind,
		id.NamespacedName(),
		reason,
		r.source.Kind,
		r.source.NamespacedName(),
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &report})
	diff := testutil.UnifiedResource(tb, peer.Path, original, updated)
	warning := fmt.Sprintf(
		"[%s] %s %s: 1 object not rendered on the current side; diff suppressed (%s)",
		manifest.WarnDiffSuppressed,
		id.Kind,
		id.NamespacedName(),
		strings.Join(strings.Fields(reason), " "),
	)
	stderr := fmt.Sprintf(
		"\n  ✗  current snapshot: %s  %s  %s\n%s\n  ✗ 1 failed\n",
		id.Kind,
		id.NamespacedName(),
		reason,
		persistenceNotice(warning),
	)
	for _, baseRef := range []string{"@@commit:" + baseCommit + "@@", "HEAD"} {
		if baseRef == "HEAD" {
			scenario.Steps = append(
				scenario.Steps,
				testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
				overlayStep(peer.Name, headCommit),
			)
		}
		step := r.command.diff(comparisonInput{flag: baseFlag + "=" + baseRef}, diffVerb)
		step.Invoke.ProbeExits = [2]int{0, 1}
		r.invoke(step, &CLIProperty{Code: 1, Stdout: &diff, Stderr: stderr})
	}
}

func (r *releaseRun) listValue() {
	id := r.id()
	group := strings.ReplaceAll(id.Name, "-", "")
	list := strings.ReplaceAll(r.chart.Name(), "-", "")
	const maxIndex = 3
	index := 1 + int(*r.plan.Schema.Source.Seed%maxIndex)
	entries := make([]map[string]string, index+1)
	for i := range entries {
		entries[i] = map[string]string{r.peer.Name: strconv.Itoa(i), r.source.Name: id.Name, providerValue: r.peer.Name}
	}
	delete(entries[index], providerValue)
	r.release.Spec.Values = manifesttest.JSON(common.Values{group: common.Values{list: entries}})
	r.release.Spec.ValuesFrom = []helmv2.ValuesReference{
		{
			Kind:       manifest.KindConfigMap,
			Name:       r.peer.Name,
			ValuesKey:  providerValue,
			TargetPath: fmt.Sprintf("%s.%s[%d].%s", group, list, index, providerValue),
		},
	}
	minimum := int64(1)
	entry := apix.JSONSchemaProps{
		Type:       schemaObject,
		Required:   []string{providerValue},
		Properties: map[string]apix.JSONSchemaProps{providerValue: {Type: "string", MinLength: &minimum}},
	}
	locations := apix.JSONSchemaProps{
		Type:     "array",
		MinItems: new(int64(len(entries))),
		Items:    &apix.JSONSchemaPropsOrArray{Schema: &entry},
	}
	inner := apix.JSONSchemaProps{
		Type:       schemaObject,
		Required:   []string{list},
		Properties: map[string]apix.JSONSchemaProps{list: locations},
	}
	r.chart.Schema = manifesttest.JSON(
		apix.JSONSchemaProps{
			Type:       schemaObject,
			Required:   []string{group},
			Properties: map[string]apix.JSONSchemaProps{group: inner},
		},
	).Raw
	template := fmt.Sprintf("{{- toYaml .Values.%s.%s | nindent 4 }}\n", group, list)
	r.chart.Templates[0].Data = []byte(
		manifesttest.YAML(
			manifesttest.ConfigMap(id.Namespace, id.Name, map[string]string{chartutil.ValuesfileName: template}),
		),
	)
	files := r.files()
	files[path.Join(r.command.Entry, r.peer.Name+".yaml")] = manifesttest.YAML(
		manifesttest.ConfigMap(id.Namespace, r.peer.Name, map[string]string{providerValue: r.value}),
	)
	copyFiles(r.plan.Files, repository, files)
	entries[index][providerValue] = r.value
	r.build(
		nil,
		"",
		&CLIProperty{
			Documents: []map[string]any{
				configMapModel(id, id.Name, map[string]string{chartutil.ValuesfileName: manifesttest.YAML(entries)}),
			},
		},
	)
}

func (r *releaseRun) staleValues() {
	id := r.id()
	values := common.Values{providerValue: r.value, r.source.Name: true}
	r.release.Spec.Values = manifesttest.JSON(values)
	files := r.files()
	peer := r.peer
	other := testutil.HelmRelease(peer.Name, id.Namespace, path.Join(chartutil.ChartsDir, id.Name), r.source)
	other.Spec.Values = r.release.Spec.Values.DeepCopy()
	files[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.YAML(other)
	chart := valueChart(id.Name, id.Namespace, r.chart.Metadata.Version, false)
	chart.Templates[0].Data = []byte(
		manifesttest.YAML(
			manifesttest.ConfigMap(
				id.Namespace,
				id.Name,
				map[string]string{chartutil.ValuesfileName: "{{- toYaml .Values | nindent 4 }}\n"},
			),
		),
	)
	writeChart(files, other.Spec.Chart.Spec.Chart, chart)
	copyFiles(r.plan.Files, repository, files)
	secondary := testutil.HelmReleaseID(id.Namespace, peer.Name)
	stderr := persistenceNotice(
		fmt.Sprintf(
			"[%s] %s %s: values not used by the chart\n      %s",
			manifest.WarnStaleValues,
			id.Kind,
			id.NamespacedName(),
			r.source.Name,
		),
	)
	r.build(nil, "", &CLIProperty{Stderr: stderr, Documents: []map[string]any{
		configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value}),
		configMapModel(secondary, id.Name, map[string]string{chartutil.ValuesfileName: manifesttest.YAML(values)}),
	}})
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(id, secondary), Stderr: stderr})
}

func (r *releaseRun) templatedValue(grouped bool) {
	id := r.id()
	config := func(text string) map[string]string { return map[string]string{"service": text} }
	r.chart.Values = map[string]any{"config": config("{{ .Values.value }}"), providerValue: r.peer.Name}
	template := map[string]string{providerValue: "{{ tpl .Values.config.service $ }}"}
	if grouped {
		template[providerValue] = "{{ tpl (.Values.config.service) $ }}"
	}
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(manifesttest.ConfigMap(id.Namespace, id.Name, template)))
	copyFiles(r.plan.Files, repository, r.files())
	check := func(value string, warnings ...string) {
		stderr := persistenceNotice(warnings...)
		doc := configMapModel(id, id.Name, map[string]string{providerValue: value})
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{doc}, Stderr: stderr})
		r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(id), Stderr: stderr})
	}
	check(r.value)
	override := func(text string) {
		r.release.Spec.Values = manifesttest.JSON(common.Values{providerValue: r.value, "config": config(text)})
		file := path.Join(r.command.Entry, id.Name+".yaml")
		r.edit(file, manifesttest.Manifests(localGitRepository(r.source), r.release))
	}
	override("{{ .Values.value }}-" + id.Name)
	check(r.value + "-" + id.Name)
	override(r.peer.Name)
	check(r.peer.Name, fmt.Sprintf(
		"[%s] %s %s: values not used by the chart\n      %s",
		manifest.WarnStaleValues, id.Kind, id.NamespacedName(), providerValue,
	))
}

func (r *releaseRun) orderedReleases(expand bool) {
	id := r.id()
	prerequisite := r.peer
	reader := Owner{Name: id.Name, Namespace: id.Namespace, Path: path.Join(prerequisite.Name, id.Name)}
	parent := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.source.Name}
	root := fluxKustomization(&parent, r.source)
	dependency := fluxKustomization(&prerequisite, r.source)
	dependency.Spec.TargetNamespace = r.source.Name
	dependency.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: r.source.Name}},
	}
	app := fluxKustomization(&reader, r.source)
	app.Spec.TargetNamespace = r.source.Name
	app.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: prerequisite.Name}}
	r.release.Namespace = ""
	r.release.Spec.DependsOn = []helmv2.DependencyReference{{Name: prerequisite.Name}}
	dep := testutil.HelmRelease("${"+providerValue+"}", "", r.release.Spec.Chart.Spec.Chart, r.source)
	if !expand {
		app.Spec.DependsOn = nil
		dependency.Spec.PostBuild = nil
		dep.Name = prerequisite.Name
	}
	filename := reader.Name + ".yaml"
	decl := path.Join(reader.Path, filename)
	files := map[string]string{
		path.Join(r.command.Entry, filename): manifesttest.YAML(root),
		path.Join(parent.Path, kustFile):     manifesttest.Resources(filename),
		path.Join(parent.Path, filename): manifesttest.Manifests(
			app,
			dependency,
			manifesttest.ConfigMap(parent.Namespace, parent.Name, map[string]string{providerValue: prerequisite.Name}),
		),
		decl:                                   manifesttest.YAML(r.release),
		path.Join(prerequisite.Path, filename): manifesttest.YAML(dep),
	}
	r.chart.Templates[0].Data = []byte(
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"{{ .Release.Name }}",
				map[string]string{providerValue: "{{ .Values.value | default .Release.Name }}"},
			),
		),
	)
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	copyFiles(r.plan.Files, repository, files)
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: id.Name})
	r.edit(decl, manifesttest.YAML(r.release))
	r.command.cache = ""
	diff := r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, "")
	stdout := fmt.Sprintf("\ndata.%s\n  ± value change\n    - %s\n    + %s\n\n", providerValue, r.value, id.Name)
	r.invoke(diff, &CLIProperty{Stdout: &stdout})
	if expand {
		return
	}
	r.checkSkippedRelease(&reader, &parent)
}

func (r *releaseRun) checkSkippedRelease(reader, parent *Owner) {
	id, prerequisite := r.id(), r.peer
	r.command.Target = allTarget
	r.command.cache = repository
	owners := []string{reader.Name, prerequisite.Name, parent.Name}
	slices.Sort(owners)
	var report strings.Builder
	for _, name := range owners {
		mark, suffix := "✓", ""
		if name == prerequisite.Name {
			mark, suffix = "‒", "  unchanged"
		}
		fmt.Fprintf(&report, "\n  %s  %s  %s/%s%s", mark, manifest.KindKustomization, reader.Namespace, name, suffix)
	}
	fmt.Fprintf(
		&report,
		"\n  ✓  %s    %s/%s\n  ✓  %s  %s\n\n  ✓ 4 passed · 1 skipped   <DUR>\n",
		id.Kind,
		r.source.Name,
		id.Name,
		r.source.Kind,
		r.source.NamespacedName(),
	)
	run := r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: new(report.String())})
	run.Argv = append(run.Argv, baseFlag+"=HEAD")
}
