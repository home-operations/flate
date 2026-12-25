package fluxgen

import (
	"fmt"
	"path"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

const (
	siblingSource = iota
	siblingVendored
	siblingMissing
	siblingEscape
	siblingLink
	// DependencyLayouts spans file and vendored dependency resolution.
	DependencyLayouts
)

func localDependency(name, version string) *chartv2.Dependency {
	return &chartv2.Dependency{Name: name, Version: version, Repository: "file://../" + name}
}

// GenerateDependencies varies two chart dependencies independently of the parent's templates.
func GenerateDependencies(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % DependencyLayouts
	r := newReleaseRun(seed)
	r.release.Spec.Values = nil
	r.chart.Templates = nil
	root, id, version := r.release.Spec.Chart.Spec.Chart, r.id(), r.chart.Metadata.Version
	first := localDependency(id.Name, "^"+version)
	second := localDependency(r.source.Name, version)
	r.chart.Metadata.Dependencies = []*chartv2.Dependency{first, second}
	files := r.files()
	output := make([]map[string]any, 0, len(r.chart.Metadata.Dependencies))
	for _, dep := range r.chart.Metadata.Dependencies {
		child := valueChart(dep.Name, id.Namespace, version, false)
		child.Values = map[string]any{providerValue: r.value}
		dir := path.Join(chartutil.ChartsDir, dep.Name)
		if mode == siblingVendored {
			dir = path.Join(root, dir)
		}
		writeChart(files, dir, child)
		output = append(output, configMapModel(id, dep.Name, map[string]string{providerValue: r.value}))
	}
	copyFiles(r.plan.Files, repository, files)
	if mode == siblingSource || mode == siblingVendored {
		r.build(nil, "", &CLIProperty{Documents: output})
		target := path.Join(chartutil.ChartsDir, first.Name, chartutil.ValuesfileName)
		if mode == siblingVendored {
			target = path.Join(root, target)
		}
		data := map[string]string{providerValue: r.source.Name}
		r.edit(target, manifesttest.YAML(data))
		changed := configMapModel(id, first.Name, data)
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{changed, output[1]}})
		delta := testutil.UnifiedResource(tb, "", output[0], changed)
		r.invoke(
			r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb),
			&CLIProperty{Stdout: &delta},
		)
	} else {
		r.missingDependency(mode, first, root)
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, r.chart.Metadata, mode}).Raw
	return r.plan, r.want
}

func (r *releaseRun) missingDependency(mode uint64, dep *chartv2.Dependency, root string) {
	scenario := &r.plan.Schema.Case
	id := r.id()
	folder := path.Join(chartutil.ChartsDir, dep.Name)
	reason := "stat " + folder + ": file does not exist"
	var link testfixture.Symlink
	switch mode {
	case siblingMissing:
		scenario.Setup = append(scenario.Setup, testfixture.Operation{Delete: path.Join(repository, folder)})
	case siblingEscape:
		escaped := path.Join("..", dep.Name)
		dep.Repository = "file://../../" + escaped
		reason = fmt.Sprintf("invalid archive name %q: invalid argument", escaped)
	case siblingLink:
		name := r.peer.Name + "-" + dep.Name
		dep.Repository = "file://../" + name
		target := path.Join(chartutil.ChartsDir, name)
		reason = "stat " + target + ": file does not exist"
		link = testfixture.Symlink{Path: path.Join(repository, target), Target: dep.Name}
		scenario.Setup = append(scenario.Setup, testfixture.Operation{Symlink: &link})
	}
	if mode != siblingMissing {
		r.edit(path.Join(root, chartutil.ChartfileName), manifesttest.YAML(r.chart.Metadata))
	}
	problem := fmt.Sprintf(
		"load chart %s: dependency %s (%s): %s",
		path.Join(repoToken, root),
		dep.Name,
		dep.Repository,
		reason,
	)
	r.build(nil, "", r.failure(problem))
	if mode != siblingLink {
		return
	}
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: id},
		Side:   sideCurrent,
		Count:  len(r.chart.Metadata.Dependencies),
		Reason: problem,
	}
	step := r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb)
	step.Invoke.ProbeExits = [2]int{0, 1}
	failed := fmt.Sprintf("\n  ✗  %s snapshot: %s  %s  %s\n", sideCurrent, id.Kind, id.NamespacedName(), problem)
	r.invoke(
		step,
		&CLIProperty{
			Code:   1,
			Stdout: new(""),
			Stderr: failed + persistenceNotice(suppressionMessage(&note)) + "\n  ✗ 1 failed\n",
		},
	)
	outside := link
	outside.Target = path.Join("..", "..", baseline, id.Name)
	r.plan.Schema.Repositories = append(
		r.plan.Schema.Repositories,
		testfixture.Repository{Name: baseline, Directory: baseline},
	)
	child := valueChart(id.Name, id.Namespace, r.chart.Metadata.Version, false)
	child.Values = map[string]any{providerValue: r.peer.Name}
	writeChart(r.plan.Files, path.Join(baseline, id.Name), child)
	overlay := testfixture.Overlay{
		Name:       id.Name,
		Operations: []testfixture.Operation{{Delete: link.Path}, {Symlink: &outside}},
	}
	r.plan.Schema.Overlays = append(r.plan.Schema.Overlays, overlay)
	scenario.Steps = append(scenario.Steps, overlayStep(id.Name, id.Name))
	r.build(nil, "", r.failure(problem))
}
