package fluxgen

import (
	"cmp"
	"path"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type releaseChain struct {
	*releaseRun

	root, app Owner
	instance  *fluxopv1.FluxInstance
	retries   int
}

func (r *releaseRun) chain() *releaseChain {
	r.command.Format = jsonFormat
	r.source.Namespace = system
	r.release.Spec.Chart.Spec.SourceRef.Namespace = system
	root := r.syncRoot()
	root.Name = r.value
	ref := r.source
	ref.Name = root.Name
	instance := syncInstance(r.plan, ref, "./"+root.Path)
	instance.Spec.Cluster = &fluxopv1.Cluster{Multitenant: true}
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + r.peer.Name,
	}
	app := Owner{
		Name:      r.id().Name,
		Namespace: r.id().Namespace,
		Path:      r.id().Name,
		Workload:  Workload{Image: image(r.id().Name, *r.plan.Schema.Source.Seed)},
	}
	const retryChoices = 5
	return &releaseChain{
		releaseRun: r,
		root:       root,
		app:        app,
		instance:   instance,
		retries:    1 + int(*r.plan.Schema.Source.Seed%retryChoices),
	}
}

func (c *releaseChain) project(value string) {
	edits := manifesttest.UpgradePatches(map[string]string{providerValue: value}, c.retries)
	patches := manifesttest.PatchRelease(c.app.Namespace, c.app.Name, edits)
	account := c.peer.Name
	if c.instance.Spec.Sync.Name == "" {
		account = ""
	}
	manifesttest.PatchSync(c.instance, account, patches)
}

func (c *releaseChain) products(tb testing.TB, value string) packageState {
	tb.Helper()
	release := c.release.DeepCopy()
	if value != "" {
		release.Spec.Install = &helmv2.Install{CRDs: helmv2.CreateReplace}
		release.Spec.Rollback = &helmv2.Rollback{CleanupOnFail: true}
		release.Spec.Upgrade = &helmv2.Upgrade{
			CleanupOnFail: true, CRDs: helmv2.CreateReplace,
			Strategy:    &helmv2.UpgradeStrategy{Name: string(helmv2.ActionStrategyRemediateOnFailure)},
			Remediation: &helmv2.UpgradeRemediation{Retries: c.retries, RemediateLastFailure: new(true)},
		}
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	}
	return packageState{
		resource: c.app.ownedDocument(tb, release),
		docs: []map[string]any{
			configMapModel(c.id(), c.chart.Name(), map[string]string{providerValue: cmp.Or(value, c.value)}),
		},
	}
}

func (r *releaseRun) localChain(tb testing.TB, mode uint64) {
	tb.Helper()
	c := r.chain()
	c.project(r.peer.Name)
	dir := c.root.Path
	if mode == narrowChain {
		dir = path.Join(dir, r.peer.Name)
	}
	instance := c.instance
	installer := testutil.HelmRelease(r.value, system, path.Join(chartutil.ChartsDir, r.value), r.source)
	chart := manifestChart(r.value, r.chart.Metadata.Version, instance)
	template := path.Join(installer.Spec.Chart.Spec.Chart, chart.Templates[0].Name)
	files := map[string]string{}
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	writeChart(files, installer.Spec.Chart.Spec.Chart, chart)
	if mode == restoreChain {
		files[template] = ""
	}
	files[path.Join(dir, r.source.Name+".yaml")] = manifesttest.YAML(localGitRepository(r.source))
	reader := fluxKustomization(&c.app, r.source)
	file := c.app.Name + ".yaml"
	files[path.Join(dir, file)] = manifesttest.YAML(reader)
	files[path.Join(c.app.Path, file)] = manifesttest.YAML(r.release)
	files[path.Join(c.app.Path, kustFile)] = manifesttest.Resources(file)
	index := nativeKustomization([]string{r.source.Name + ".yaml", file})
	if mode >= namedChain {
		producer := Owner{Name: r.source.Name, Namespace: system, Path: path.Join(dir, r.value, r.peer.Name)}
		files[path.Join(producer.Path, installer.Name+".yaml")] = manifesttest.YAML(installer)
		files[path.Join(producer.Path, kustFile)] = manifesttest.Resources(installer.Name + ".yaml")
		definition := path.Join(r.value, producer.Name+".yaml")
		files[path.Join(dir, definition)] = manifesttest.YAML(fluxKustomization(&producer, r.source))
		index.Resources = append(index.Resources, definition)
	} else {
		index.Resources = append(index.Resources, installer.Name+".yaml")
		files[path.Join(dir, installer.Name+".yaml")] = manifesttest.YAML(installer)
	}
	if mode != directChain {
		c.chainSibling(files, index, mode == narrowChain)
	}
	files[path.Join(dir, kustFile)] = manifesttest.YAML(index)
	copyFiles(r.plan.Files, repository, files)
	if mode >= namedChain {
		c.namedEdits(tb, template, mode == restoreChain)
		return
	}
	r.command.Entry = dir
	c.directBuild(tb, reader, installer, mode == narrowChain)
}

func (c *releaseChain) chainSibling(files map[string]string, index *types.Kustomization, narrow bool) {
	root := c.root.Path
	peer := c.peer
	peer.Namespace = c.app.Namespace
	file := peer.Name + ".yaml"
	files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(file)
	files[path.Join(peer.Path, file)] = manifesttest.YAML(
		manifesttest.ConfigMap(peer.Namespace, c.app.Name, map[string]string{providerValue: c.value}),
	)
	if narrow {
		files[path.Join(root, kustFile)] = manifesttest.Resources(c.peer.Name, c.value)
		root = path.Join(root, c.value)
		files[path.Join(root, kustFile)] = manifesttest.Resources(file)
	} else {
		index.Resources = append(index.Resources, file)
	}
	files[path.Join(root, file)] = manifesttest.YAML(fluxKustomization(&peer, c.source))
}

func (c *releaseChain) directBuild(
	tb testing.TB,
	reader *kustomizev1.Kustomization,
	installer *helmv2.HelmRelease,
	narrow bool,
) {
	tb.Helper()
	if !narrow {
		c.command.cache = ""
	}
	ref := c.source
	ref.Name = c.root.Name
	_, sync := syncResources(c.instance, &c.root, ref)
	edits := manifesttest.UpgradePatches(map[string]string{providerValue: c.peer.Name}, c.retries)
	sync.Spec.Patches = manifesttest.PatchRelease(c.app.Namespace, c.app.Name, edits)
	sync.Spec.ServiceAccountName = c.peer.Name
	published := reader.DeepCopy()
	published.Spec.Patches = c.childPatches()
	release := c.products(tb, c.peer.Name).resource
	docs := append(c.root.ownedDocuments(tb, installer, published), release, syncDeclaration(sync))
	if narrow {
		c.plan.Schema.Case.ReuseCache = true
	}
	c.build(nil, manifest.KindHelmRelease+","+manifest.KindKustomization, &CLIProperty{Stdout: jsonOutput(tb, docs)})
	if narrow {
		return
	}
	c.build(&c.app, manifest.KindHelmRelease, &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{release})})
	parent := diff.Parent{NamedResource: c.root.identity(), Path: c.root.Path}
	prior := c.root.ownedDocument(tb, published)
	reader.Spec.Timeout = &metav1.Duration{Duration: time.Duration(c.retries+1) * time.Minute}
	published.Spec.Timeout = reader.Spec.Timeout
	c.edit(path.Join(c.root.Path, reader.Name+".yaml"), manifesttest.YAML(reader))
	change := documentChange(&parent, prior, c.root.ownedDocument(tb, published))
	c.chainDiff(tb, &c.command, change)
}

func (c *releaseChain) namedEdits(tb testing.TB, template string, restore bool) {
	tb.Helper()
	initial, plain := c.products(tb, c.peer.Name), c.products(tb, "")
	if restore {
		c.edit(template, manifesttest.YAML(c.instance))
		c.namedScopes(tb, &initial, &plain)
		return
	}
	c.namedScopes(tb, &initial, nil)
	c.project(c.source.Name)
	c.edit(template, manifesttest.YAML(c.instance))
	changed := c.products(tb, c.source.Name)
	c.namedScopes(tb, &changed, &initial)
	c.edit(template, "")
	c.namedScopes(tb, &plain, &initial)
	c.project(c.peer.Name)
	altered := c.release.DeepCopy()
	altered.Spec.Install = &helmv2.Install{CRDs: helmv2.Skip}
	file := path.Join(c.app.Path, c.app.Name+".yaml")
	c.editFiles(nil, map[string]string{template: manifesttest.YAML(c.instance), file: manifesttest.YAML(altered)})
	cmd := c.command
	cmd.cache = ""
	c.chainDiff(tb, &cmd)
	reader := fluxKustomization(&c.app, c.source)
	reader.Spec.Patches = c.childPatches()
	prior := c.root.ownedDocument(tb, reader)
	reader.Spec.Interval.Duration += time.Minute
	after := c.root.ownedDocument(tb, reader)
	reader.Spec.Patches = nil
	c.editFiles(
		nil,
		map[string]string{
			file: manifesttest.YAML(c.release),
			path.Join(c.root.Path, c.app.Name+".yaml"): manifesttest.YAML(reader),
		},
	)
	parent := diff.Parent{NamedResource: c.root.identity(), Path: c.root.Path}
	change := documentChange(&parent, prior, after)
	c.chainDiff(tb, &cmd, change)
}

func (c *releaseChain) namedScopes(tb testing.TB, current, before *packageState) {
	tb.Helper()
	for _, target := range []string{"ks", "hr"} {
		cmd := c.command
		cmd.Target = target
		cmd.Scope = cliScope{Name: c.app.Name, Namespace: c.app.Namespace}
		parent := diff.Parent{NamedResource: c.app.identity(), Path: c.app.Path}
		doc := current.resource
		kind := manifest.KindHelmRelease
		if target == "hr" {
			parent = diff.Parent{NamedResource: c.id()}
			doc, kind = current.docs[0], manifest.KindConfigMap
		}
		cmd.Only.Argument = &kind
		for _, entry := range []string{".", c.root.Path} {
			cmd.Entry = entry
			c.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{doc})})
			if before == nil {
				continue
			}
			prior := before.resource
			if target == "hr" {
				prior = before.docs[0]
			}
			change := documentChange(&parent, prior, doc)
			c.chainDiff(tb, &cmd, change)
		}
	}
}

func (c *releaseChain) childPatches() []fluxpatch.Patch {
	edits := manifesttest.UpgradePatches(map[string]string{providerValue: c.peer.Name}, c.retries)
	return []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: helmv2.HelmReleaseKind, Name: c.app.Name, Namespace: c.app.Namespace},
			Patch:  manifesttest.YAML(edits),
		},
	}
}

func (c *releaseChain) chainDiff(tb testing.TB, cmd *cliChoice, changes ...diff.Change) {
	tb.Helper()
	report := diffReport{Changes: append([]diff.Change{}, changes...), Suppressed: []diff.Suppression{}}
	c.invoke(cmd.diff(baseRoute(), jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
}
