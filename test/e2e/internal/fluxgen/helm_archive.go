package fluxgen

import (
	"fmt"
	"path"
	"testing"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

// GenerateChartArchive checks chartRef packaging, version tracking, and which controller reports an invalid file.
func GenerateChartArchive(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const (
		directory = iota
		flat
		malformed
		kustomize
		layouts
	)
	mode := seed % layouts
	r := newReleaseRun(seed)
	id, owner := r.id(), r.peer
	owner.Namespace = r.source.Name
	ref := artifactSource(&owner)
	root := r.release.Spec.Chart.Spec.Chart
	r.release = testutil.HelmRelease(id.Name, id.Namespace, "", ref)
	g := artifactGenerator(ref, r.source, root+"/**")
	destination := "@" + watcherv1.ArtifactAlias + "/"
	if mode != flat && mode != kustomize {
		destination += r.chart.Name() + "/"
	}
	g.Spec.OutputArtifacts[0].Copy[0].To = destination
	input := r.chartRead(chartTemplate, Base)
	reader := manifesttest.YAML(r.release)
	var problem string
	switch mode {
	case flat:
		problem = fmt.Sprintf(
			"load chart .: chart illegally contains content outside the base directory: %q",
			chartutil.ChartfileName,
		)
	case malformed:
		r.chart.Metadata.Version = r.source.Name
		input.files[path.Join(root, chartutil.ChartfileName)] = manifesttest.YAML(r.chart.Metadata)
		problem = fmt.Sprintf(
			"load chart .: validation: chart.metadata.version %q is invalid",
			r.chart.Metadata.Version,
		)
	case kustomize:
		owner.Path = ""
		reader = manifesttest.YAML(fluxKustomization(&owner, ref))
		file := r.chart.Templates[0].Name
		input.files = map[string]string{
			path.Join(root, file): manifesttest.Truncated(manifesttest.ConfigMap(owner.Namespace, owner.Name, nil)),
		}
		reason := "flux kustomize generator: failed to decode Kubernetes YAML from /flate-source/" + file + ": MalformedYAMLError: yaml: line 1: did not find expected ',' or '}'"
		r.command.Target = "ks"
		problem = fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n%s\n  ✗ 1 failed\n",
			owner.identity().Kind,
			owner.identity().NamespacedName(),
			reason,
			persistenceNotice(),
		)
	}
	input.files[path.Join(r.command.Entry, r.source.Name+".yaml")] = manifesttest.Manifests(
		localGitRepository(r.source),
		g,
	)
	input.files[path.Join(r.command.Entry, id.Name+".yaml")] = reader
	copyFiles(r.plan.Files, repository, input.files)
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, g, mode}).Raw
	switch mode {
	case kustomize:
		r.build(nil, "", &CLIProperty{Code: 1, Stderr: problem})
	case flat, malformed:
		r.build(nil, "", r.failure(problem))
	case directory:
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{input.resource}})
		next := r.chartRead(chartTemplate, Head)
		file := path.Join(root, r.chart.Templates[0].Name)
		r.edit(file, next.files[file])
		delta := testutil.UnifiedResource(tb, "", input.resource, next.resource)
		r.invoke(
			r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb),
			&CLIProperty{Stdout: &delta},
		)
	}
	return r.plan, r.want
}
