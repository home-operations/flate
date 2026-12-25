package reach

import (
	"net/url"
	"path"
	"strconv"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/registry"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	checkoutURL  = "https://" + cluster + ".invalid"
	packageFile  = "kustomization.yaml"
	contentFile  = "data.yaml"
	firstVersion = "0.1.0"
)

type reachFiles map[string]string

// The installer is visible only after chart rendering. Declaring a full instance in the values would reveal it to bootstrap discovery.
func chartFiles() reachFiles {
	metadata := chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: chartSource, Version: firstVersion}
	cm := manifesttest.ConfigMap(
		"{{ .Release.Namespace }}",
		"{{ .Release.Name }}",
		map[string]string{variables: "{{ toJson .Values }}"},
	)
	instance := &fluxopv1.FluxInstance{
		Name:      fluxopv1.DefaultInstanceName,
		Namespace: system,
		Spec: fluxopv1.FluxInstanceSpec{
			Sync: &fluxopv1.Sync{
				Name: cluster,
				Kind: sourcev1.GitRepositoryKind,
				URL:  checkoutURL,
				Ref:  plumbing.Main.String(),
				Path: "./" + applicationRoot,
			},
		},
	}
	template := "{{ if .Values.provide }}" + manifesttest.YAML(
		instance,
	) + "{{ else }}\n" + manifesttest.YAML(
		cm,
	) + "{{ end }}"
	return reachFiles{
		path.Join(metadata.Name, chartutil.ChartfileName):             manifesttest.YAML(metadata),
		path.Join(metadata.Name, chartutil.TemplatesDir, contentFile): template,
	}
}

func reachRegistry(t *testing.T, cfg *orchestrator.Config) *sourcev1.OCIRepository {
	t.Helper()
	server := testutil.NewChartRegistry(t, []map[string]string{chartFiles()}, false)
	endpoint, err := url.Parse(server.URL)
	assert.NoError(t, err)
	cfg.RegistryConfig = testutil.AnonymousRegistry(t, endpoint.Host)
	return &sourcev1.OCIRepository{
		Name: chartSource, Namespace: system,
		Spec: sourcev1.OCIRepositorySpec{
			URL:       server.URL,
			Insecure:  true,
			Reference: &sourcev1.OCIRepositoryRef{Tag: firstVersion},
			LayerSelector: &sourcev1.OCILayerSelector{
				MediaType: registry.ChartLayerMediaType,
				Operation: sourcev1.OCILayerCopy,
			},
		},
	}
}

func reachOwner(id manifest.NamedResource, dir string) *kustomizev1.Kustomization {
	obj := manifesttest.KustomizationFrom(id.Namespace, id.Name, "./"+dir, manifesttest.GitSource(system, cluster))
	obj.Spec.Interval.Duration = time.Hour
	obj.Spec.Prune = true
	return obj
}

func reachRelease(id manifest.NamedResource, remote bool) *helmv2.HelmRelease {
	source := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.GitRepositoryKind,
		Namespace: system,
		Name:      cluster,
	}
	if remote {
		source.Kind, source.Name = sourcev1.OCIRepositoryKind, chartSource
	}
	hr := testutil.HelmRelease(id.Name, id.Namespace, chartSource, source)
	hr.Spec.Interval.Duration = time.Hour
	return hr
}

func (f reachFiles) resources(dir string, objects ...runtime.Object) {
	f[path.Join(dir, packageFile)] = manifesttest.Resources(contentFile)
	f[path.Join(dir, contentFile)] = manifesttest.Manifests(objects...)
}

func (f reachFiles) excluded(width int, suspend, empty bool) {
	declarations := make([]runtime.Object, width)
	for i := range width {
		id := testutil.KustomizationID("unrelated", appName(i))
		dir := path.Join(applicationRoot, id.Namespace, id.Name, workload)
		owner := reachOwner(id, dir)
		owner.Spec.Suspend = suspend
		declarations[i] = owner
		if empty {
			f[path.Join(dir, packageFile)] = manifesttest.Resources()
			continue
		}
		image := id.Name + ".invalid/" + id.Name
		pod := &corev1.Pod{Name: id.Name, Namespace: id.Namespace, Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: id.Name, Image: image}},
		}}
		f.resources(dir, pod)
	}
	f[path.Join(applicationRoot, "excluded.yaml")] = manifesttest.Manifests(declarations...)
}

func (c *reachCase) files(head bool, oci *sourcev1.OCIRepository, scale bool) reachFiles {
	files := reachFiles{}
	switch c.name {
	case intervalEdit, timeoutEdit:
		files.excluded(untouched, !scale, scale)
		files.chartOwners(c.name, head, oci)
	case globalEdit:
		files.global(head, oci)
	default:
		files = chartFiles()
		files.gitPackages(c.name, head)
	}
	return files
}

func (f reachFiles) chartOwners(edit string, head bool, oci *sourcev1.OCIRepository) {
	f[path.Join(applicationRoot, chartSource+".yaml")] = manifesttest.YAML(oci)
	for i := range registryOwners {
		id := registryOwner(i)
		dir := path.Join(applicationRoot, id.Namespace, id.Name)
		owner := reachOwner(id, path.Join(dir, workload))
		if head && i == changed {
			const timeout = 2 * time.Minute
			if edit == intervalEdit {
				owner.Spec.Interval.Duration *= 2
			} else {
				owner.Spec.Timeout = &metav1.Duration{Duration: timeout}
			}
		}
		f[path.Join(dir, contentFile)] = manifesttest.YAML(owner)
		hr := reachRelease(id, true)
		docs := []runtime.Object{hr}
		hr.Spec.Values = manifesttest.JSON(map[string]bool{"provide": i == installer})
		if i == twoChildren {
			id.Name += "-second"
			second := reachRelease(id, true)
			second.Spec.Values = hr.Spec.Values
			docs = append(docs, second)
		}
		f.resources(owner.Spec.Path, docs...)
	}
}

func (f reachFiles) gitPackages(edit string, head bool) {
	width := 1
	switch edit {
	case sharedInput:
		width = groupWidth
	case scheduledInput:
		width = scheduledWidth
	case crdEdit:
		parent := reachOwner(testutil.KustomizationID(system, applicationRoot), applicationRoot)
		f[path.Join(cluster, contentFile)] = manifesttest.YAML(parent)
		f.excluded(unrelated, false, false)
		id := componentOwner(0)
		f[path.Join(applicationRoot, packageFile)] = manifesttest.Resources(
			path.Join(id.Namespace, id.Name, contentFile),
			"excluded.yaml",
		)
	}
	for i := range width {
		id := componentOwner(i)
		dir := path.Join(applicationRoot, id.Namespace, id.Name)
		owner := reachOwner(id, path.Join(dir, workload))
		docs := []runtime.Object{reachRelease(id, false)}
		native := &types.Kustomization{Resources: []string{contentFile}}
		switch edit {
		case sharedInput, scheduledInput:
			owner.Spec.TargetNamespace = id.Namespace
			native.Components = []string{"../../../../" + edit}
			f.component(edit, head)
		case crdEdit:
			docs = append(docs, definition(head))
		case fileEdit, fileRename:
			filename := "payload.yaml"
			ref := filename
			value := id.Name
			if edit == fileRename && head {
				filename = "moved.yaml"
				ref += "=" + filename
			}
			if edit == fileEdit && head {
				value = id.Namespace
			}
			f[path.Join(owner.Spec.Path, filename)] = manifesttest.YAML(map[string]string{workload: value})
			native.ConfigMapGenerator = []types.ConfigMapArgs{
				{
					Name:        workload,
					FileSources: []string{ref},
				},
			}
			native.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		}
		f[path.Join(dir, contentFile)] = manifesttest.YAML(owner)
		f[path.Join(owner.Spec.Path, contentFile)] = manifesttest.Manifests(docs...)
		f[path.Join(owner.Spec.Path, packageFile)] = manifesttest.YAML(native)
	}
}

func definition(head bool) *apiextensionsv1.CustomResourceDefinition {
	const group = "apps.invalid"
	schema := &apiextensionsv1.JSONSchemaProps{Type: "object", Description: "Application settings."}
	if head {
		schema.Description = "Application configuration."
	}
	version := apiextensionsv1.CustomResourceDefinitionVersion{
		Name:    "v1",
		Served:  true,
		Storage: true,
		Schema:  &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: schema},
	}
	return &apiextensionsv1.CustomResourceDefinition{
		Name: "workloads." + group, Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group:    group,
			Names:    apiextensionsv1.CustomResourceDefinitionNames{Plural: "workloads", Kind: "Workload"},
			Scope:    apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{version},
		},
	}
}

func (f reachFiles) component(edit string, head bool) {
	f[path.Join(edit, packageFile)] = manifesttest.YAML(&types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{contentFile},
	})
	if edit == sharedInput {
		scale := &autoscalingv2.HorizontalPodAutoscaler{
			APIVersion: autoscalingv2.SchemeGroupVersion.String(), Kind: "HorizontalPodAutoscaler", Name: workload,
			Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{
					Kind: "Deployment",
					Name: workload,
				},
				MaxReplicas: 2,
			},
		}
		if head {
			scale.Spec.MaxReplicas++
		}
		f[path.Join(edit, contentFile)] = manifesttest.YAML(scale)
		return
	}
	job := &batchv1.CronJob{Name: workload, Spec: batchv1.CronJobSpec{Schedule: "0 * * * *"}}
	job.Spec.JobTemplate.Spec.Template.Spec = corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever,
		Containers:    []corev1.Container{{Name: workload, Image: edit + ".invalid/" + workload}},
	}
	if head {
		job.Spec.Schedule = "1 * * * *"
	}
	f[path.Join(edit, contentFile)] = manifesttest.YAML(job)
}

const music = "NFS_MUSIC"

func globalOwner(name, dir string) *kustomizev1.Kustomization {
	owner := reachOwner(testutil.KustomizationID(system, name), dir)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, variables)
	return owner
}

func (f reachFiles) global(head bool, oci *sourcev1.OCIRepository) {
	dir := path.Join(cluster, variables)
	root := reachOwner(testutil.KustomizationID(system, variables), dir)
	f[path.Join(cluster, contentFile)] = manifesttest.Manifests(
		root,
		globalOwner(chartSource, chartSource),
		globalOwner(applicationRoot, applicationRoot),
		globalOwner(workload, workload),
	)
	input := manifesttest.ConfigMap(
		system,
		variables,
		map[string]string{music: cluster, "UNCHANGED": workload, "MISSING": variables},
	)
	if head {
		input.Data[music] = workload
	}
	f.resources(dir, input)
	f.resources(workload, manifesttest.ConfigMap(system, workload, nil))
	common := []runtime.Object{oci, manifesttest.ConfigMap(system, chartSource, nil)}
	for i := individual; i < globalReleases; i++ {
		common = append(common, globalRelease(i))
	}
	const separate = 2
	for i := separate; i < connectionSets; i++ {
		common = append(common, connectionSet(i))
	}
	f.resources(chartSource, common...)
	owners := make([]runtime.Object, 0, independent+1)
	for i := range independent + 1 {
		id := appSetting(i)
		app := path.Join(applicationRoot, id.Name, workload)
		child := globalOwner(id.Name, app)
		owners = append(owners, child)
		if i == independent {
			child.Spec.PostBuild = nil
			child.Spec.Suspend = true
			continue
		}
		input := []runtime.Object{manifesttest.ConfigMap(system, id.Name, map[string]string{workload: id.Name})}
		if i == independent-1 {
			input = []runtime.Object{&corev1.Secret{Name: id.Name, Namespace: system}}
		}
		if i < individual {
			input = append(input, globalRelease(i))
		}
		if i < separate {
			input = append(input, connectionSet(i))
		}
		f.resources(app, input...)
	}
	f.resources(applicationRoot, owners...)
}

func globalRelease(index int) *helmv2.HelmRelease {
	release := reachRelease(settingRelease(index), true)
	values := map[string]string{workload: "${UNCHANGED}"}
	switch {
	case index < globalUsers:
		values[variables] = "${" + music + "}"
	case index < globalUsers+unavailable:
		release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindSecret, Name: "${MISSING}"}}
	}
	release.Spec.Values = manifesttest.JSON(values)
	return release
}

func connectionSet(index int) *fluxopv1.ResourceSet {
	id := connection(index)
	obj := manifesttest.ConfigMap(id.Namespace, id.Name+"-connection", map[string]string{workload: strconv.Itoa(index)})
	return &fluxopv1.ResourceSet{
		Name:        id.Name,
		Namespace:   id.Namespace,
		Annotations: map[string]string{fluxopv1.ReconcileAnnotation: fluxopv1.DisabledValue},
		Spec:        fluxopv1.ResourceSetSpec{Resources: []*apiextensionsv1.JSON{manifesttest.JSON(obj)}},
	}
}
