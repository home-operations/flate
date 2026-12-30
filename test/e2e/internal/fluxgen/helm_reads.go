package fluxgen

import (
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	chartDefaults = iota
	chartTemplate
	chartLibrary
	chartSettings
	chartNeighbor
	chartChanges
)

const (
	emittedChart = iota
	mountedChart
	artifactChart
)

// ChartReadLayouts combines the emitting package with each chart input.
const ChartReadLayouts = (artifactChart + 1) * chartChanges

// GenerateChartReads puts a ResourceSet's chart and its inputs on separate source edges.
func GenerateChartReads(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	r.peer.Namespace = r.source.Namespace
	layout, change := seed%ChartReadLayouts/chartChanges, seed%chartChanges
	files := make(map[string]string)
	r.release.Spec.Values = nil
	settings := r.source.Name + ".yaml"
	if layout == artifactChart {
		r.release = testutil.HelmRelease(r.release.Name, r.release.Namespace, "", artifactSource(&r.peer))
	} else if change == chartSettings {
		r.release.Spec.Chart.Spec.ValuesFiles = []string{settings}
	}
	docs := r.chartPublication(files, layout)
	before, after := r.chartRead(change, Base), r.chartRead(change, Head)
	maps.Copy(files, before.files)
	copyFiles(r.plan.Files, repository, files)
	r.command.Target = allTarget
	r.build(nil, "", &CLIProperty{Documents: append(slices.Clip(docs), before.resource)})
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	if layout == mountedChart {
		s := &r.plan.Schema
		s.Overlays = append(s.Overlays, writeOverlay(r.plan.Files, headCommit, before.files, after.files))
		s.Commits = append(s.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
		s.Case.Steps = append(
			s.Case.Steps,
			testfixture.Step{ID: headCommit, Edit: &testfixture.Operation{Commit: headCommit}},
		)
		route.flag = baseFlag + "=@@commit:" + baseCommit + "@@"
	} else {
		for _, name := range changedFiles(before.files, after.files) {
			r.edit(name, after.files[name])
		}
	}
	if layout == mountedChart {
		r.build(nil, "", &CLIProperty{Documents: append(docs, after.resource)})
	} else {
		r.command.Target = "hr"
	}
	work := pairedWork(manifest.WorkHelm)
	if change != chartNeighbor {
		work.paired(manifest.WorkHelm, r.id(), 1)
	}
	delta := testutil.UnifiedResource(tb, "", before.resource, after.resource)
	r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta, Work: work}).Cache.Reset = true
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{r.release, r.peer, layout, change}).Raw
	return r.plan, r.want
}

func (r *releaseRun) chartPublication(files map[string]string, layout uint64) []map[string]any {
	id, owner := r.id(), r.peer
	set := operatorSetObject(owner.Name, id.Namespace)
	input := manifesttest.SetInput(map[string]any{tenantField: r.chart.Name()})
	provider := staticProvider(id.Name, id.Namespace, input)
	provider.Labels = map[string]string{r.source.Name: id.Name}
	set.Spec.InputsFrom = []fluxopv1.InputProviderReference{selectedProviders(maps.Clone(provider.Labels))}
	release := r.release.DeepCopy()
	if release.Spec.Chart != nil {
		release.Spec.Chart.Spec.Chart = path.Join(chartutil.ChartsDir, tenantVar)
	}
	set.Spec.ResourcesTemplate = "<< if inputs >>\n" + manifesttest.YAML(release) + "<< end >>\n"
	release = r.release.DeepCopy()
	release.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Namespace: id.Namespace, Name: set.Name},
	)
	docs := []map[string]any{modeledObject(release)}
	entry := path.Join(r.command.Entry, id.Name+".yaml")
	if layout != mountedChart {
		files[entry] = manifesttest.Manifests(set, provider)
		docs = append(docs, modeledObject(provider))
		if layout == emittedChart {
			return docs
		}
	}
	ref := artifactSource(&owner)
	if layout == mountedChart {
		base := path.Join(path.Dir(owner.Path), r.source.Name)
		setFile, providerFile := set.Name+".yaml", id.Name+".yaml"
		files[path.Join(base, kustFile)] = manifesttest.Resources(setFile)
		files[path.Join(base, setFile)] = manifesttest.YAML(set)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(path.Join("..", r.source.Name), providerFile)
		files[path.Join(owner.Path, providerFile)] = manifesttest.YAML(provider)
		producer := artifactGenerator(ref, r.source, base+"/**", owner.Path+"/**")
		files[entry] = manifesttest.Manifests(producer, fluxKustomization(&owner, ref))
		set.Labels = ownerLabels(owner.identity())
		maps.Copy(provider.Labels, ownerLabels(owner.identity()))
		return append(docs, modeledObject(provider), modeledObject(set), publishedArtifact(producer, ref, nil, nil))
	}
	root := path.Join(chartutil.ChartsDir, r.chart.Name())
	producer := artifactGenerator(ref, r.source, root+"/**")
	producer.Spec.OutputArtifacts[0].Copy[0].To = "@" + watcherv1.ArtifactAlias + "/" + ref.Name + "/"
	other := ref
	other.Name = id.Name
	extra := artifactGenerator(other, r.source, path.Join(chartutil.ChartsDir, id.Name)+"/**")
	producer.Spec.OutputArtifacts = append(producer.Spec.OutputArtifacts, extra.Spec.OutputArtifacts...)
	files[path.Join(r.command.Entry, r.source.Name+".yaml")] = manifesttest.YAML(producer)
	return append(docs, publishedArtifact(producer, ref, nil, nil), publishedArtifact(producer, other, nil, nil))
}

func (r *releaseRun) chartRead(change uint64, side Side) packageState {
	id, root := r.id(), path.Join(chartutil.ChartsDir, r.chart.Name())
	value := func(which uint64) string {
		if side == Head && which == change {
			return id.Name
		}
		return r.value
	}
	library := r.source.Name
	data := map[string]string{
		providerValue: valueExpression,
		id.Name:       value(chartTemplate),
		library:       fmt.Sprintf("{{ include %q . }}", library),
	}
	if r.release.Spec.ChartRef != nil {
		data[chartVersionKey] = "{{ .Chart.Version }}"
		r.chart.Metadata.Annotations = map[string]string{library: value(chartSettings)}
	}
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(manifesttest.ConfigMap(id.Namespace, r.chart.Name(), data)))
	r.chart.Values = map[string]any{providerValue: value(chartDefaults)}
	version := r.chart.Metadata.Version
	dep := localDependency(library, version)
	folder := path.Join(chartutil.ChartsDir, library)
	if r.release.Spec.ChartRef != nil {
		dep.Repository = ""
		folder = path.Join(root, folder)
	}
	r.chart.Metadata.Dependencies = []*chartv2.Dependency{dep}
	tpl := fmt.Sprintf("{{ define %q }}%s{{ end }}", library, value(chartLibrary))
	lib := &chartv2.Chart{
		Metadata: &chartv2.Metadata{
			APIVersion: chartv2.APIVersionV2,
			Name:       library,
			Version:    version,
			Type:       "library",
		},
		Templates: []*common.File{{Name: path.Join(chartutil.TemplatesDir, "_"+library+".tpl"), Data: []byte(tpl)}},
	}
	state := packageState{files: make(map[string]string)}
	writeChart(state.files, root, r.chart)
	writeChart(state.files, folder, lib)
	state.files[path.Join(chartutil.ChartsDir, id.Name, chartutil.ValuesfileName)] = manifesttest.YAML(
		map[string]string{providerValue: value(chartNeighbor)},
	)
	data[library], data[providerValue] = value(chartLibrary), value(chartDefaults)
	if r.release.Spec.ChartRef != nil {
		data[chartVersionKey] = version + "+" + chartFingerprint(root, state.files)[:digestPrefix]
	} else if change == chartSettings {
		data[providerValue] = value(chartSettings)
		state.files[library+".yaml"] = manifesttest.YAML(map[string]string{providerValue: value(chartSettings)})
	}
	state.resource = configMapModel(id, r.chart.Name(), data)
	return state
}

// The model knows the mounted chart directory, including implicit directories, before the CLI runs.
func chartFingerprint(root string, files map[string]string) string {
	const folderMode = fs.ModeDir | 0o750
	type member struct {
		Path    string
		Mode    fs.FileMode
		Size    int64
		Content string
	}
	members := make(map[string]member)
	for file, body := range files {
		if !strings.HasPrefix(file, root+"/") {
			continue
		}
		name := strings.TrimPrefix(file, path.Dir(root)+"/")
		members[name] = member{name, 0o600, int64(len(body)), manifest.Fingerprint([]byte(body))}
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			members[dir] = member{Path: dir, Mode: folderMode}
		}
	}
	rows := make([]member, 0, len(members))
	for _, key := range slices.Sorted(maps.Keys(members)) {
		rows = append(rows, members[key])
	}
	return manifest.Fingerprint(rows)
}
