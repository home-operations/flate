package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

// GenerateChartInputs varies which source-relative values files a chart reads and which revision supplies them.
func GenerateChartInputs(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		edit = iota
		add
		remove
		required
		inside
		optional
		outside
		ownerRemoval
		modes
	)
	mode := (seed >> 1) % modes
	r := newReleaseRun(seed)
	r.release.Spec.Values = nil
	if mode == ownerRemoval {
		r.removedOwner(tb)
		return r.plan, r.want
	}
	chart := &r.release.Spec.Chart.Spec
	r.source.Namespace = system
	r.command.Entry = r.source.Name
	chart.SourceRef.Namespace = r.source.Namespace
	file := path.Join(r.release.Name, r.source.Name+".yaml")
	if mode == inside || mode == optional {
		file = path.Join(chart.Chart, path.Base(file))
		chart.ValuesFiles = []string{"./" + path.Join(chart.Chart, chartutil.ValuesfileName)}
	}
	chart.ValuesFiles = append(chart.ValuesFiles, "./"+file)
	chart.IgnoreMissingValuesFiles = mode != required && mode != inside && mode != outside
	files := r.valueReaders(seed&1 != 0)
	values := func(revision string) string { return manifesttest.YAML(map[string]string{providerValue: revision}) }
	if mode != add {
		files[file] = values(r.value)
	}
	copyFiles(r.plan.Files, repository, files)
	value := r.value
	if mode <= required {
		after := maps.Clone(files)
		value = r.source.Name
		switch mode {
		case edit, add:
			after[file] = values(value)
		case remove, required:
			delete(after, file)
			value = r.peer.Name
		}
		s := &r.plan.Schema
		s.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, headCommit, files, after)}
		s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Overlay: headCommit})
		r.checkFileEdit(file, value, mode == required)
	} else {
		id := r.id()
		docs := []map[string]any{
			configMapModel(id, id.Name, map[string]string{providerValue: value}),
			configMapModel(
				testutil.HelmReleaseID(id.Namespace, r.peer.Name),
				r.peer.Name,
				map[string]string{providerValue: r.peer.Name},
			),
		}
		for range 2 {
			r.build(nil, "", &CLIProperty{Documents: docs})
		}
		if seed&1 != 0 {
			r.command.Scope.Name = id.Name
			r.command.cache = ""
			r.build(nil, "", &CLIProperty{Documents: docs[:1]})
		}
	}
	return r.plan, r.want
}

func (r *releaseRun) valueReaders(explicit bool) map[string]string {
	id := r.id()
	files := map[string]string{}
	dir := r.release.Spec.Chart.Spec.Chart
	r.chart.Values = map[string]any{providerValue: r.peer.Name}
	template := manifesttest.ConfigMap("", "{{ .Release.Name }}", map[string]string{providerValue: valueExpression})
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(template))
	writeChart(files, dir, r.chart)
	sibling := testutil.HelmRelease(r.peer.Name, id.Namespace, dir, r.source)
	releases := []*helmv2.HelmRelease{r.release, sibling}
	sibling.Spec.Chart.Spec.IgnoreMissingValuesFiles = r.release.Spec.Chart.Spec.IgnoreMissingValuesFiles
	apps := make([]Owner, len(releases))
	for i, release := range releases {
		apps[i] = Owner{
			Name:      release.Name,
			Namespace: id.Namespace,
			Path:      path.Join(id.Namespace, release.Name, r.source.Name),
		}
		if !explicit {
			continue
		}
		reader := declareChart(release)
		files[path.Join(r.command.Entry, reader.Name+".yaml")] = manifesttest.YAML(reader)
	}
	releaseOwners(files, r.source, apps, releases)
	r.plan.Schema.Source.Choices = manifesttest.JSON(releases).Raw
	return files
}

func declareChart(release *helmv2.HelmRelease) *sourcev1.HelmChart {
	template := &release.Spec.Chart.Spec
	reader := &sourcev1.HelmChart{
		Name:      release.Name,
		Namespace: template.SourceRef.Namespace,
		Spec: sourcev1.HelmChartSpec{
			Interval: release.Spec.Interval,
			Chart:    template.Chart,
			SourceRef: sourcev1.LocalHelmChartSourceReference{
				Kind: template.SourceRef.Kind,
				Name: template.SourceRef.Name,
			},
			ValuesFiles:              template.ValuesFiles,
			IgnoreMissingValuesFiles: template.IgnoreMissingValuesFiles,
		},
	}
	release.Spec.Chart = nil
	release.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
		Kind:      sourcev1.HelmChartKind,
		Name:      reader.Name,
		Namespace: reader.Namespace,
	}
	return reader
}

func (r *releaseRun) checkFileEdit(file, value string, required bool) {
	id := r.id()
	r.command.Target = allTarget
	r.release.Labels = ownerLabels(testutil.KustomizationID(id.Namespace, id.Name))
	want := &CLIProperty{}
	if required {
		want = r.failure(
			fmt.Sprintf("chart valuesFiles: read values file %q: stat %s: file does not exist", "./"+file, file),
		)
	} else {
		want.Documents = []map[string]any{configMapModel(id, id.Name, map[string]string{providerValue: value})}
	}
	want.Documents = append(want.Documents, modeledObject(r.release))
	build := r.build(nil, "", want)
	build.Argv = append(build.Argv, baseFlag, "HEAD")
	if required {
		return
	}
	root := testutil.KustomizationID(r.source.Namespace, r.source.Name)
	owners := []string{root.NamespacedName(), id.NamespacedName(), id.Namespace + "/" + r.peer.Name}
	slices.Sort(owners)
	var report strings.Builder
	report.WriteByte('\n')
	for _, name := range owners {
		mark, status := "✓", ""
		if name == id.Namespace+"/"+r.peer.Name {
			mark, status = "‒", "  unchanged"
		}
		fmt.Fprintf(&report, "  %s  %s  %s%s\n", mark, root.Kind, name, status)
	}
	fmt.Fprintf(&report,
		"  ✓  %s    %s\n  ✓  %s  %s\n\n  ✓ 4 passed · 1 skipped   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		r.source.Kind,
		r.source.NamespacedName(),
	)
	test := r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: new(report.String())})
	test.Argv = append(test.Argv, baseFlag, "HEAD")
}

func (r *releaseRun) removedOwner(tb testing.TB) {
	tb.Helper()
	r.command.Target, r.command.cache = allTarget, ""
	id := r.id()
	peer := r.peer
	peer.Namespace = id.Namespace
	peer.Path = path.Join(peer.Name, id.Name)
	r.release.Spec.Chart.Spec.SourceRef.Namespace = ""
	config := manifesttest.ConfigMap(peer.Namespace, r.source.Name, nil)
	base := map[string]string{
		path.Join(r.command.Entry, id.Name+".yaml"): manifesttest.YAML(r.release),
		path.Join(peer.Path, peer.Name+".yaml"):     manifesttest.YAML(config),
		path.Join(peer.Path, kustFile):              manifesttest.Resources(peer.Name + ".yaml"),
	}
	dir := r.release.Spec.Chart.Spec.Chart
	r.chart.Values = map[string]any{providerValue: r.value}
	writeChart(base, dir, r.chart)
	head := maps.Clone(base)
	r.chart.Values[providerValue] = id.Name
	writeChart(head, dir, r.chart)
	base[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&peer, r.source))
	comparison := directoryComparison(r.plan, r.command.Entry, base, head)
	old := configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value})
	current := configMapModel(id, r.chart.Name(), map[string]string{providerValue: id.Name})
	config.Labels = ownerLabels(peer.identity())
	owned := modeledObject(config)
	docs := [2][]map[string]any{{current}, {old, owned}}
	for i, root := range []string{repoToken, baselineToken} {
		r.command.root = root
		want := &CLIProperty{Documents: docs[i]}
		r.build(nil, "", want)
		selected := r.build(nil, "", want)
		selected.Argv = append(selected.Argv, comparison.flag)
		from, to := owned, map[string]any(nil)
		if i != 0 {
			from, to = to, from
		}
		delta := testutil.UnifiedResource(
			tb,
			"",
			docs[1-i][0],
			docs[i][0],
		) + "\n" + testutil.UnifiedResource(
			tb,
			peer.Path,
			from,
			to,
		)
		r.invoke(r.command.diff(comparison, diffVerb), &CLIProperty{Stdout: &delta})
		comparison.flag = "--path-orig=" + path.Join(repoToken, r.command.Entry)
	}
}
