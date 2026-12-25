package fluxgen

import (
	"path"
	"strconv"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const valueExpression = "{{ .Values." + providerValue + " }}"

func valueChart(name, namespace, version string, reportVersion bool) *chartv2.Chart {
	values := map[string]string{providerValue: valueExpression}
	if reportVersion {
		values[chartVersionKey] = "{{ .Chart.Version }}"
	}
	return configMapChart(name, namespace, version, values)
}

func configMapChart(name, namespace, version string, values map[string]string) *chartv2.Chart {
	return manifestChart(name, version, manifesttest.ConfigMap(namespace, name, values))
}

func manifestChart(name, version string, objects ...runtime.Object) *chartv2.Chart {
	template := manifesttest.Manifests(objects...)
	return &chartv2.Chart{
		Metadata:  &chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: name, Version: version},
		Templates: []*common.File{{Name: path.Join(chartutil.TemplatesDir, name+".yaml"), Data: []byte(template)}},
	}
}

func writeChart(files map[string]string, dir string, c *chartv2.Chart) {
	files[path.Join(dir, chartutil.ChartfileName)] = manifesttest.YAML(c.Metadata)
	if len(c.Values) != 0 {
		files[path.Join(dir, chartutil.ValuesfileName)] = manifesttest.YAML(c.Values)
	}
	if len(c.Schema) != 0 {
		files[path.Join(dir, chartutil.SchemafileName)] = string(c.Schema)
	}
	for _, f := range c.Files {
		files[path.Join(dir, f.Name)] = string(f.Data)
	}
	for _, f := range c.Templates {
		files[path.Join(dir, f.Name)] = string(f.Data)
	}
}

func (s *Spec) helmPackageInputs(l *layout, p Placement, i int, value string) []string {
	if p.Feature != HelmLocal && p.Feature != ValuesFrom {
		return nil
	}
	owner, consumer := &s.Owners[i], &s.Owners[p.Subject]
	publisher := p.valuesOwner()
	child := manifest.NamedResource{
		Group:     helmv2.GroupVersion.Group,
		Kind:      helmv2.HelmReleaseKind,
		Namespace: consumer.Namespace,
		Name:      consumer.Name,
	}
	values := s.Owners[publisher].Name + "-values"
	var resources []string
	if i == p.Subject {
		release := child.Name + ".yaml"
		hr := s.chartRelease(p, value)
		file := path.Join(owner.Path, release)
		switch chart := p.Chart; {
		case chart == nil:
			location := hr.Spec.Chart.Spec.Chart
			writeChart(
				l.files,
				location,
				valueChart(path.Base(location), child.Namespace, "1.0."+strconv.FormatUint(s.Seed, 10), false),
			)
			l.files[file] = manifesttest.YAML(hr)
			l.reads(location+"/", child)
		case chart.Source.Kind == manifest.KindExternalArtifact:
			dir := chart.Name + "/"
			writeChart(l.files, dir, valueChart(chart.Name, child.Namespace, chart.Versions[chart.Selected], true))
			l.files[file] = manifesttest.YAML(hr)
			l.reads(dir, child)
		default:
			l.files[file] = chart.declaration(hr)
		}
		resources = append(resources, release)
	}
	if i == publisher && p.Feature == ValuesFrom {
		file := values + ".yaml"
		data := map[string]string{chartutil.ValuesfileName: manifesttest.YAML(map[string]string{providerValue: value})}
		l.files[path.Join(owner.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(owner.Namespace, values, data))
		resources = append(resources, file)
	}
	if len(resources) > 0 {
		l.links(owner.identity(), child)
	}
	if p.ValuesFromPeer && i == p.Subject {
		// Reading the release requires its enclosing package even when only peer values changed.
		l.links(child, owner.identity())
	}
	return resources
}

func (c *ChartOrigin) release(child manifest.NamedResource, seed uint64) *helmv2.HelmRelease {
	location, source := child.Name+"-chart", repositorySource(seed)
	if c != nil {
		location, source = c.Name, c.Source
	}
	if source.Kind == sourcev1.GitRepositoryKind {
		location = path.Join(chartutil.ChartsDir, location)
	}
	return testutil.HelmRelease(child.Name, child.Namespace, location, source)
}

func (s *Spec) chartRelease(p Placement, value string) *helmv2.HelmRelease {
	hr := p.Chart.release(s.Owners[p.Subject].identity(), s.Seed)
	if p.Feature == ValuesFrom {
		hr.Spec.ValuesFrom = []helmv2.ValuesReference{
			{Kind: manifest.KindConfigMap, Name: s.Owners[p.valuesOwner()].Name + "-values"},
		}
	} else {
		hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	}
	return hr
}

func (p Placement) valuesOwner() int {
	if p.ValuesFromPeer {
		return p.Peer
	}
	return p.Subject
}
