package fluxgen

import (
	"path"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"github.com/fluxcd/pkg/sourceignore"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/registry"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	orasregistry "oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *releaseRun) remoteChain(tb testing.TB, mode uint64) {
	tb.Helper()
	r.source = manifest.BootstrapSourceID
	c := r.chain()
	c.root.Name = system
	c.instance.Spec.Sync.Name = ""
	root := c.root.Path
	files := map[string]string{}
	if mode >= inlineChain {
		root = path.Join(root, c.value)
		c.command.Entry = root
		c.instance.Spec.Sync.Path = root
		c.command.cache = ""
	} else {
		c.project(c.peer.Name)
		if mode == referencedChain {
			c.instance.Spec.Sync.Path = "./" + path.Join(root, c.app.Namespace)
		}
	}
	installer := Owner{Name: c.peer.Name, Namespace: system, Path: path.Join(root, system, c.peer.Name, c.value)}
	c.app.Path = path.Join(root, c.app.Namespace, c.app.Name, c.value)
	declaration := func(owner *Owner) {
		k := c.namespaceReader(files, owner)
		if mode < inlineChain {
			k.Namespace = owner.Namespace
		}
		file := path.Join(root, owner.Namespace, owner.Name, owner.Name+".yaml")
		files[file] = manifesttest.YAML(k)
	}
	declaration(&installer)
	declaration(&c.app)
	release := c.registryInstaller(tb, files, &installer, mode)
	if mode >= inlineChain {
		c.command.Entry = c.root.Path
		c.root.Path = root
		c.filteredEdits(tb, files, release, mode)
	} else {
		c.registryBuild(tb, files, release, mode)
	}
	c.configureRegistry()
}

func (c *releaseChain) registryInstaller(
	tb testing.TB,
	files map[string]string,
	installer *Owner,
	mode uint64,
) *helmv2.HelmRelease {
	tb.Helper()
	origin := ChartOrigin{
		Source:   manifest.NamedResource{Kind: sourcev1.OCIRepositoryKind, Namespace: system, Name: installer.Name},
		Name:     installer.Name,
		Versions: []string{c.chart.Metadata.Version},
	}
	ref := orasregistry.Reference{Registry: origin.host(), Repository: origin.Name, Reference: origin.Versions[0]}
	chart := valueChart(origin.Name, system, ref.Reference, false)
	chart.Templates[0].Data = []byte(manifesttest.HelmSpec(c.instance, instanceValues))
	origin.Digest = serveRegistry(tb, c.plan, ref, chart).Digest.String()
	source := origin.ociRepository()
	source.Spec.LayerSelector = &sourcev1.OCILayerSelector{
		MediaType: registry.ChartLayerMediaType,
		Operation: sourcev1.OCILayerCopy,
	}
	release := testutil.HelmRelease(installer.Name, "", "", origin.Source)
	file := release.Name + ".yaml"
	members := []string{file}
	if mode >= inlineChain {
		release.Spec.ChartRef = nil
		release.Spec.Chart = &helmv2.HelmChartTemplate{
			Kind: sourcev1.OCIRepositoryKind,
			Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: source.Spec},
		}
	} else {
		members = append(members, c.value+".yaml")
		files[path.Join(installer.Path, c.value+".yaml")] = manifesttest.YAML(source)
	}
	values, _, err := unstructured.NestedMap(manifesttest.Document(c.instance), "spec")
	assert.NoError(tb, err)
	if mode == referencedChain {
		split := &fluxopv1.FluxInstanceSpec{Sync: &fluxopv1.Sync{Path: c.instance.Spec.Sync.Path}}
		cm := manifesttest.ConfigMap(
			system,
			c.value,
			map[string]string{
				chartutil.ValuesfileName: manifesttest.YAML(
					map[string]*fluxopv1.FluxInstanceSpec{instanceValues: split},
				),
			},
		)
		unstructured.RemoveNestedField(values, "sync", "path")
		release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: cm.Name}}
		members = append(members, c.app.Name+".yaml")
		files[path.Join(installer.Path, c.app.Name+".yaml")] = manifesttest.YAML(cm)
	}
	release.Spec.Values = manifesttest.JSON(map[string]any{instanceValues: values})
	files[path.Join(installer.Path, file)] = manifesttest.YAML(release)
	files[path.Join(installer.Path, kustFile)] = manifesttest.Resources(members...)
	return release
}

func (c *releaseChain) registryBuild(
	tb testing.TB,
	files map[string]string,
	installer *helmv2.HelmRelease,
	mode uint64,
) {
	tb.Helper()
	app := &c.app
	writeChart(files, c.release.Spec.Chart.Spec.Chart, c.chart)
	file := app.Name + ".yaml"
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(app.Path, file)] = manifesttest.YAML(c.release)
	root := path.Join(c.root.Path, app.Namespace)
	sibling := Owner{Name: c.peer.Name, Namespace: app.Namespace, Path: path.Join(root, c.peer.Name, c.value)}
	files[path.Join(root, kustFile)] = manifesttest.Resources(path.Join(app.Name, file), path.Join(sibling.Name, file))
	files[path.Join(root, sibling.Name, file)] = manifesttest.YAML(fluxKustomization(&sibling, c.source))
	decoy := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: app.Name})
	files[path.Join(sibling.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(sibling.Path, file)] = manifesttest.YAML(decoy)
	copyFiles(c.plan.Files, repository, files)
	c.command.Entry = "."
	products := c.products(tb, c.peer.Name)
	if mode == referencedChain {
		installer.Namespace = system
		owner := Owner{Name: installer.Name, Namespace: installer.Namespace}
		docs := []map[string]any{owner.ownedDocument(tb, installer), products.resource}
		c.build(nil, manifest.KindHelmRelease, &CLIProperty{Stdout: jsonOutput(tb, docs)})
	} else {
		docs := []map[string]any{sibling.ownedDocument(tb, decoy), products.docs[0]}
		c.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: jsonOutput(tb, docs)})
	}
	c.command.cache = c.peer.Name
	c.build(app, manifest.KindHelmRelease, &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{products.resource})})
	c.command.Target = "hr"
	c.command.Scope = cliScope{Name: app.Name, Namespace: app.Namespace}
	c.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: jsonOutput(tb, products.docs)})
	c.plan.Schema.Case.ReuseCache = true
}

func (c *releaseChain) filteredEdits(tb testing.TB, files map[string]string, release *helmv2.HelmRelease, mode uint64) {
	tb.Helper()
	app := &c.app
	before, after := app.Workload.Image, c.peer.Workload.Image
	cm := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: before})
	member := path.Join(app.Path, app.Name+".yaml")
	files[member] = manifesttest.YAML(cm)
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(path.Base(member))
	installer := Owner{
		Name:      release.Name,
		Namespace: system,
		Path:      path.Join(c.root.Path, system, release.Name, c.value),
	}
	filter := c.peer.Path + "/\n"
	if mode == inlineChain {
		files[sourceignore.IgnoreFile] = filter
	}
	build := func(retry time.Duration) *presentation {
		delay := &metav1.Duration{Duration: retry}
		patch := fluxpatch.Patch{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Group: kustomizev1.GroupVersion.Group},
			Patch:  manifesttest.YAML([]fluxpatch.JSON6902{manifesttest.AddSpec("retryInterval", delay)}),
		}
		manifesttest.PatchSync(c.instance, "", []fluxpatch.Patch{patch})
		if mode == filteredChain {
			rule := fluxpatch.Patch{
				Target: &fluxpatch.Selector{Kind: sourcev1.GitRepositoryKind, Name: c.source.Name},
				Patch:  addPatch("/spec/ignore", filter),
			}
			c.instance.Spec.Kustomize.Patches = append(c.instance.Spec.Kustomize.Patches, rule)
		}
		release.Spec.Values = manifesttest.JSON(map[string]*fluxopv1.FluxInstanceSpec{instanceValues: &c.instance.Spec})
		release.Namespace = system
		output := installer.ownedDocument(tb, release)
		release.Namespace = ""
		_, sync := syncResources(c.instance, &c.root, c.source)
		sync.Spec.Patches = []fluxpatch.Patch{patch}
		child := func(owner *Owner) map[string]any {
			reader := fluxKustomization(owner, c.source)
			reader.Spec.TargetNamespace = owner.Namespace
			reader.Spec.RetryInterval = delay
			return c.root.ownedDocument(tb, reader)
		}
		instance := c.instance.DeepCopy()
		instance.Labels = ownerLabels(testutil.HelmReleaseID(system, installer.Name))
		return &presentation{
			documents: []map[string]any{
				output,
				child(&installer),
				child(app),
				modeledObject(instance),
				syncDeclaration(sync),
			},
		}
	}
	releasePath := path.Join(installer.Path, installer.Name+".yaml")
	retry := time.Minute * time.Duration(c.retries)
	old := build(retry)
	files[releasePath] = manifesttest.YAML(release)
	copyFiles(c.plan.Files, repository, files)
	cm.Data[providerValue] = after
	c.edit(member, manifesttest.YAML(cm))
	delta := "\n" + syncChange(
		"data."+providerValue,
		corev1.SchemeGroupVersion.String()+"/"+manifest.KindConfigMap+"/"+app.identity().NamespacedName(),
		before,
		after,
	)
	c.invoke(c.command.diff(baseRoute(), ""), &CLIProperty{Stdout: &delta})
	if mode == filteredChain {
		return
	}
	current := build(retry + time.Minute)
	c.editFiles(nil, map[string]string{member: files[member], releasePath: manifesttest.YAML(release)})
	c.invoke(
		c.command.diff(baseRoute(), ""),
		&CLIProperty{Stdout: old.nativeReport(tb, diff.FormatHuman, current, false)},
	)
	c.edit(releasePath, files[releasePath])
	reader := fluxKustomization(&installer, c.source)
	reader.Namespace, reader.Spec.TargetNamespace = "", system
	c.intervalChange(path.Join(path.Dir(installer.Path), installer.Name+".yaml"), reader, installer.identity())
}
