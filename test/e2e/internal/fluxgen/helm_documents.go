package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type releaseRun struct {
	cliRun

	chart   *chartv2.Chart
	release *helmv2.HelmRelease
	peer    Owner
	source  manifest.NamedResource
	value   string
}

func newReleaseRun(seed uint64) *releaseRun {
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	app, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source := repositorySource(seed)
	source.Namespace = app.Namespace
	chart := valueChart(peer.Name, app.Namespace, "1.0."+strconv.FormatUint(seed, 10), false)
	hr := testutil.HelmRelease(app.Name, app.Namespace, path.Join(chartutil.ChartsDir, chart.Name()), source)
	hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: c.Graph.Value})
	command := cliChoice{Entry: c.Graph.Entry, Target: "hr", Format: c.Format, cache: repository}
	run := newCLIRun(generatedCheckout(seed, source), hr, &command)
	run.plan.Schema.Case = syncCase()
	return &releaseRun{cliRun: run, chart: chart, release: hr, peer: peer, source: source, value: c.Graph.Value}
}

func (r *releaseRun) files() map[string]string {
	hr := r.release
	files := map[string]string{
		path.Join(r.command.Entry, hr.Name+".yaml"): manifesttest.Manifests(localGitRepository(r.source), hr),
	}
	writeChart(files, hr.Spec.Chart.Spec.Chart, r.chart)
	return files
}

func (r *releaseRun) id() manifest.NamedResource {
	return testutil.HelmReleaseID(r.release.Namespace, r.release.Name)
}

func (r *releaseRun) failure(reason string, warnings ...string) *CLIProperty {
	id := r.id()
	stderr := fmt.Sprintf("\n  ✗  %s  %s  %s\n", id.Kind, id.NamespacedName(), reason)
	if r.command.cache != "" {
		stderr += persistenceNotice(warnings...)
	}
	return &CLIProperty{Code: 1, Stderr: stderr + "\n  ✗ 1 failed\n"}
}

// GenerateHelmDocuments varies a release's template, post-renderer and invalid document boundary.
func GenerateHelmDocuments(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		list = iota
		missingKind
		secret
		postRender
		helpers
		panicTarget
		duplicate
		invalidChild
		crd
		isolated
		modes
	)
	mode := seed % modes
	r := newReleaseRun(seed)
	switch mode {
	case list, missingKind, secret:
		r.list(mode == missingKind, mode == secret)
	case duplicate, invalidChild:
		r.invalidChild(tb, mode == duplicate)
	case crd:
		r.invalidCRD()
	case isolated:
		r.isolatedRelease()
	default:
		r.postRender(mode == helpers, mode == panicTarget)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, mode}).Raw
	return r.plan, r.want
}

func (r *releaseRun) list(malformed, secret bool) {
	id := r.id()
	item := manifesttest.ConfigMap("", r.chart.Name(), map[string]string{providerValue: r.value})
	list := &corev1.ConfigMapList{Items: []corev1.ConfigMap{*item}}
	file := r.chart.Templates[0]
	if secret {
		item.Data[providerValue] = valueExpression
		file.Data = []byte(manifesttest.YAML(list))
		s := &corev1.Secret{Name: id.Name, StringData: map[string]string{providerValue: r.peer.Name}}
		r.chart.Templates = append(
			r.chart.Templates,
			&common.File{Name: path.Join(chartutil.TemplatesDir, s.Name+".yaml"), Data: []byte(manifesttest.YAML(s))},
		)
		copyFiles(r.plan.Files, repository, r.files())
		s.Namespace, s.Labels = id.Namespace, ownerLabels(id)
		docs := []map[string]any{
			configMapModel(id, item.Name, map[string]string{providerValue: r.value}),
			modeledObject(s),
		}
		r.command.Skip.Argument = new(manifest.KindSecret)
		r.build(nil, "", &CLIProperty{Documents: docs[:1]})
		r.command.Skip.Argument = new("")
		r.build(nil, "", &CLIProperty{Documents: docs})
		return
	}
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value, r.peer.Name: id.Name})
	warning := func(snapshot string) string {
		return fmt.Sprintf(
			"[%s] %s%s %s: values not used by the chart\n      %s, %s",
			manifest.WarnStaleValues,
			snapshot,
			id.Kind,
			id.NamespacedName(),
			r.peer.Name,
			providerValue,
		)
	}
	if malformed {
		list.Items[0].APIVersion = corev1.SchemeGroupVersion.String()
		file.Data = []byte(manifesttest.YAML(list))
		copyFiles(r.plan.Files, repository, r.files())
		want := r.failure(
			"document 1: normalize helm list: unable to get type info from the object \"*unstructured.Unstructured\": Object 'Kind' is missing in 'object has no kind field '",
			warning(""),
		)
		want.Documents = []map[string]any{modeledObject(list)}
		r.build(nil, "", want)
		r.command.Skip.Argument = new(manifest.KindConfigMap + "List")
		want.Documents = nil
		r.build(nil, "", want)
		return
	}
	file.Data = []byte(manifesttest.YAML(list))
	base := r.files()
	extra := manifesttest.ConfigMap("", id.Name, map[string]string{providerValue: id.Name})
	list.Items = append(list.Items, *extra)
	file.Data = []byte(manifesttest.YAML(list))
	comparison := directoryComparison(r.plan, r.command.Entry, base, r.files())
	r.command.Target = allTarget
	snapshots := [2][]map[string]any{{}, {configMapModel(id, extra.Name, extra.Data)}}
	stderr := persistenceNotice(warning(origSnapshot), warning(currentSnapshot))
	for i, root := range []string{repoToken, baselineToken} {
		r.command.root = root
		r.invoke(
			r.command.diff(comparison, jsonFormat),
			&CLIProperty{Before: snapshots[i], Documents: snapshots[1-i], Stderr: stderr},
		)
		comparison.flag = "--path-orig=" + path.Join(repoToken, r.command.Entry)
	}
}

func (r *releaseRun) invalidChild(tb testing.TB, duplicate bool) {
	tb.Helper()
	id := r.id()
	sibling := manifesttest.ConfigMap("", id.Name, nil)
	docs := []map[string]any{
		configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value}),
		configMapModel(id, id.Name, nil),
	}
	var raw, reason string
	if duplicate {
		malformed := manifesttest.ConfigMap("", id.Name, map[string]string{providerValue: id.Name})
		raw = manifesttest.Manifests(nil, malformed, sibling)
		field := providerValue + ": " + id.Name
		raw = strings.Replace(raw, field, field+"\n  "+providerValue+": "+r.value, 1)
		// Helm inserts a document separator and source comment ahead of both templates.
		const headerLines = 4
		prefix, _, _ := strings.Cut(raw, field)
		first := headerLines + strings.Count(string(r.chart.Templates[0].Data), "\n") + strings.Count(prefix, "\n")
		reason = fmt.Sprintf(
			"document 2: yaml: construct errors: line %d: mapping key %q already defined at line %d",
			first+1, providerValue, first,
		)
	} else {
		external := r.source
		external.Kind = sourcev1.HelmRepositoryKind
		child := testutil.HelmRelease(r.peer.Name, "", r.chart.Name(), external)
		child.Spec.Suspend = true
		invalid := manifesttest.Document(child)
		assert.NoError(tb, unstructured.SetNestedSlice(invalid, []any{}, "spec", "interval"))
		raw = manifesttest.Manifests(nil, &unstructured.Unstructured{Object: invalid}, sibling)
		assert.NoError(tb, unstructured.SetNestedStringMap(invalid, ownerLabels(id), "metadata", "labels"))
		docs = append(docs, invalid)
		kind := testutil.HelmReleaseID("", child.Name)
		reason = fmt.Sprintf(
			"document 4 (%s): %s decode: json: cannot unmarshal array into Go value of type string",
			kind,
			kind.Kind,
		)
	}

	r.chart.Templates = append(
		r.chart.Templates,
		&common.File{Name: path.Join(chartutil.TemplatesDir, r.chart.Name(), id.Name+".yaml"), Data: []byte(raw)},
	)
	copyFiles(r.plan.Files, repository, r.files())
	want := r.failure(reason)
	want.Documents = docs
	for range 2 {
		r.build(nil, "", want)
	}
}

func (r *releaseRun) invalidCRD() {
	crd := r.peer.customDefinition()
	header, _, _ := strings.Cut(manifesttest.YAML(crd), ":")
	r.chart.Files = []*common.File{{Name: path.Join("crds", r.peer.Name+".yaml"), Data: []byte(header + ": [\n")}}
	copyFiles(r.plan.Files, repository, r.files())
	r.command.Target = allTarget
	for _, skip := range []string{manifest.KindSecret, manifest.KindSecret + "," + crd.Kind} {
		r.command.Skip.Argument = &skip
		r.build(nil, "", r.failure("document 1: yaml: line 5: did not find expected node content"))
	}
}

func (r *releaseRun) isolatedRelease() {
	r.command.cache = ""
	id := r.id()
	files := r.files()
	ks := fluxKustomization(&r.peer, r.source)
	file := r.peer.Name + ".yaml"
	files[path.Join(r.command.Entry, file)] = manifesttest.YAML(ks)
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file)
	copyFiles(r.plan.Files, repository, files)
	missing := path.Join(r.peer.Path, file)
	cause := fmt.Sprintf("resolve %[1]s: stat %[1]s: file does not exist", missing)
	stderr := fmt.Sprintf(
		"\n  ✗  %s  %s  kustomize build %s: accumulating resources: accumulation err='accumulating resources from '%s': %s': must build at directory: not a valid directory: %s\n\n  ✗ 1 failed\n",
		ks.Kind,
		r.peer.identity().NamespacedName(),
		ks.Spec.Path,
		file,
		cause,
		cause,
	)
	docs := []map[string]any{configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value})}
	r.command.Target = allTarget
	r.build(nil, "", &CLIProperty{Code: 1, Stderr: stderr, Documents: docs})
	r.command.Target, r.command.Scope.Name = "hr", id.Name
	r.build(nil, "", &CLIProperty{Documents: docs})
}

func (r *releaseRun) postRender(helpers, invalid bool) {
	id := r.id()
	r.command.cache, r.command.Scope.Name = "", id.Name
	item := manifesttest.ConfigMap(
		id.Namespace,
		r.chart.Name(),
		map[string]string{providerValue: valueExpression},
	)
	output := map[string]string{providerValue: r.peer.Name}
	target := &fluxpatch.Selector{Kind: manifest.KindConfigMap, Name: item.Name}
	patch := manifesttest.YAML([]fluxpatch.JSON6902{replaceOperation("/data/"+providerValue, r.peer.Name)})
	if helpers {
		item.Data["sorted"] = fmt.Sprintf("{{ keys (dict %q 1) (dict %q 2) | first }}", r.value, r.peer.Name)
		output["sorted"] = r.peer.Name
		item.Data["clock"] = "{{ now | date \"2006-01-02T15:04:05Z07:00\" }}"
		output["clock"] = "2020-01-01T00:00:00Z"
		item.Data["durations"] = "{{ now | durationRound }} {{ now | dateModify \"-2h\" | durationRound }}"
		output["durations"] = "0s 2h"
		item.Data["hashes"] = `{{ $h := bcrypt .Values.value }}{{ $u := htpasswd .Release.Name .Values.value }}{{ and (hasPrefix "$2a$10$" $h) (eq (len $h) 60) (hasPrefix (printf "%s:$2a$10$" .Release.Name) $u) (ne $u (printf "%s:%s" .Release.Name $h)) }}`
		output["hashes"] = flagTrue
	}
	if invalid {
		bad := fmt.Sprintf("%s[%s,%s]", id.Name, r.peer.Name, r.value)
		item.APIVersion, item.Kind = bad, bad
		target.Kind = ""
		patch = addPatch(objectLabelsPath, map[string]string{providerValue: r.value})
	}
	r.release.Spec.PostRenderers = []helmv2.PostRenderer{
		{Kustomize: &helmv2.Kustomize{Patches: []fluxpatch.Patch{{Target: target, Patch: patch}}}},
	}
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(item))
	copyFiles(r.plan.Files, repository, r.files())
	if invalid {
		r.build(
			nil,
			"",
			r.failure(
				"helm template: error while running post render on files: postRenderer: kustomize build: recovered from kustomize build panic: number of previous names, number of previous namespaces, number of previous kinds not equal",
			),
		)
	} else {
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{configMapModel(id, item.Name, output)}})
	}
}
