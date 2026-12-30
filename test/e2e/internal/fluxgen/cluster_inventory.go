package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type podLayout uint8

const (
	podAlone podLayout = iota
	podAndRelease
	podBlocked
	podSupplied
)

func (r *entryScope) podNode(tb testing.TB, folder, value string, layout podLayout) *partition {
	tb.Helper()
	seed := *r.plan.Schema.Source.Seed
	app := Owner{Name: r.value, Namespace: system, Path: path.Join(folder, r.value)}
	source := repositorySource(seed)
	parent := Owner{Name: source.Name, Namespace: source.Namespace, Path: folder}
	instance := syncInstance(r.plan, source, "./"+folder)
	ks := fluxKustomization(&app, manifest.BootstrapSourceID)
	ks.Spec.Prune = false
	ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
	if layout == podBlocked {
		ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
	}
	if layout == podSupplied {
		ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.peer.Name)
	}
	rootDoc := parent.inventory(source)
	childDoc := app.inventory(manifest.BootstrapSourceID)
	childDoc[cliPruneKey] = ks.Spec.Prune
	file := instance.Name + ".yaml"
	n := &partition{root: folder, app: app, source: source}
	n.state.files = map[string]string{
		path.Join(folder, file):     manifesttest.Manifests(instance, ks),
		path.Join(folder, kustFile): manifesttest.Resources(file),
	}
	pod := &corev1.Pod{Name: app.Name, Namespace: r.app.Namespace}
	repository, _, _ := strings.Cut(image(r.value, seed), ":")
	prefix := repository + ":"
	pod.Spec.Containers = []corev1.Container{{Name: r.app.Name, Image: prefix + "${" + substitutionKey + "}"}}
	n.inventory = []map[string]any{rootDoc, childDoc}
	member := pod.Name + ".yaml"
	n.state.files[path.Join(app.Path, kustFile)] = manifesttest.Resources(member)
	n.images = []string{prefix + value}
	if layout != podAndRelease {
		n.state.files[path.Join(app.Path, member)] = manifesttest.Manifests(pod)
		git, sync := syncResources(instance, &parent, source)
		n.state.docs = []map[string]any{
			parent.ownedDocument(tb, instance),
			syncDeclaration(git),
			syncDeclaration(sync),
			parent.ownedDocument(tb, ks),
		}
		if layout == podSupplied {
			settings := manifesttest.ConfigMap(system, r.peer.Name, map[string]string{substitutionKey: value})
			input := settings.Name + ".yaml"
			n.state.files[path.Join(folder, input)] = manifesttest.Manifests(settings)
			n.state.files[path.Join(folder, kustFile)] = manifesttest.Resources(file, input)
			n.state.docs = append(n.state.docs, parent.ownedDocument(tb, settings))
		}
		if layout == podBlocked {
			n.images = nil
			n.blocked = r.peer.Name
			return n
		}
		pod.Spec.Containers[0].Image = n.images[0]
		n.state.resource = app.ownedDocument(tb, pod)
		n.state.docs = append(n.state.docs, n.state.resource)
		return n
	}
	r.installClusterRelease(n, pod)
	return n
}

func (r *entryScope) installClusterRelease(n *partition, pod *corev1.Pod) {
	app, seed, member := n.app, *r.plan.Schema.Source.Seed, pod.Name+".yaml"
	shared := image(r.peer.Name, seed)
	cm := manifesttest.ConfigMap(
		r.app.Namespace,
		r.peer.Name,
		map[string]string{r.peer.Name: shared, r.app.Name: r.value + ":" + r.app.Name},
	)
	n.images = append(n.images, shared)
	slices.Sort(n.images)

	dir := path.Join(chartutil.ChartsDir, r.peer.Name)
	chart := manifestChart(r.peer.Name, fmt.Sprintf("1.0.%d", seed), manifesttest.ConfigMap(r.value, r.peer.Name, nil))
	writeChart(n.state.files, dir, chart)
	hr := testutil.HelmRelease(app.Name, r.app.Namespace, "./"+dir, manifest.BootstrapSourceID)
	hr.Spec.Chart.Spec.Version = chart.Metadata.Version
	hr.Spec.ReleaseName, hr.Spec.TargetNamespace = r.peer.Name, r.value
	release := chartInventory(
		testutil.HelmReleaseID(hr.Namespace, hr.Name),
		manifest.BootstrapSourceID,
		hr.Spec.Chart.Spec.Chart,
		chart.Metadata.Version,
	)
	release["releaseName"], release["targetNamespace"] = hr.Spec.ReleaseName, hr.Spec.TargetNamespace
	n.inventory = append(n.inventory, release)
	data := cm.Name + ".yaml"
	n.state.files[path.Join(app.Path, member)] = manifesttest.Manifests(pod, hr)
	n.state.files[path.Join(app.Path, data)] = manifesttest.Manifests(cm)
	n.state.files[path.Join(app.Path, kustFile)] = manifesttest.Resources(member, data)
}

func partitionImages(tb testing.TB, format string, groups []output.ImageGroup) *string {
	tb.Helper()
	if len(groups) == 1 {
		return listedImages(tb, format, groups[0].Images)
	}
	switch format {
	case jsonFormat:
		return jsonOutput(tb, groups)
	case yamlFormat:
		return new(manifesttest.YAML(groups))
	}
	header, sep := "", ": "
	if format == tableFormat {
		header, sep = "CLUSTER\tIMAGE", "\t"
	}
	var rows []string
	for i := range groups {
		for _, image := range groups[i].Images {
			rows = append(rows, groups[i].Cluster+sep+image)
		}
	}
	return new(inventoryTable(tb, header, rows))
}

func (c *cliChoice) inventoryRows(tb testing.TB, nodes []*partition) *string {
	tb.Helper()
	if c.Target == imagesTarget {
		images := make([]output.ImageGroup, len(nodes))
		for i, n := range nodes {
			images[i] = output.ImageGroup{Cluster: n.root, Images: n.images}
		}
		return partitionImages(tb, c.Format, images)
	}
	kind := map[string]string{"ks": manifest.KindKustomization, "hr": manifest.KindHelmRelease}[c.Target]
	docs := make([]output.DocumentGroup, len(nodes))
	for i, n := range nodes {
		rows := make([]map[string]any, 0, len(n.inventory))
		for _, row := range n.inventory {
			if kind != "" && manifest.DocKind(row) != kind {
				continue
			}
			if c.Scope.Namespace != "" && row[cliNamespaceKey] != c.Scope.Namespace {
				continue
			}
			if c.Scope.Name != "" && row[cliNameKey] != c.Scope.Name {
				continue
			}
			rows = append(rows, row)
		}
		docs[i] = output.DocumentGroup{Cluster: n.root, Documents: rows}
	}
	return inventoryOutput(tb, c.Format, c.Target == "" || c.Target == allTarget, docs...)
}

func (r *entryScope) getRows(tb testing.TB, nodes []*partition, route comparisonInput, targets ...string) {
	tb.Helper()
	cmd := r.command
	for _, cmd.Target = range targets {
		want := partitionStatus(nodes, "")
		want.Stdout = cmd.inventoryRows(tb, nodes)
		if len(nodes) == 1 && len(nodes[0].inventory) == 0 {
			want.Stderr = persistenceNotice(emptyScanMessage())
		}
		steps := []testfixture.Step{cmd.get()}
		if cmd.Format == tableFormat {
			steps = append(steps, cmd.step(getVerb, cmd.Scope))
		}
		for i := range steps {
			if route.flag != "" {
				steps[i].Invoke.Argv = append(steps[i].Invoke.Argv, route.flag)
			}
			r.invoke(steps[i], want)
		}
	}
}

func (r *entryScope) standaloneInventory(layout uint64) *partition {
	n := &partition{root: r.command.Entry}
	member := r.app.Name + ".yaml"
	files := r.plan.Files
	files[path.Join(repository, n.root, kustFile)] = manifesttest.Resources(member)
	obj := path.Join(repository, n.root, member)
	switch layout {
	case partitionOnlyKs:
		ks := fluxKustomization(&r.app, manifest.BootstrapSourceID)
		ks.Spec.Suspend = true
		files[obj] = manifesttest.Manifests(ks)
		n.inventory = []map[string]any{r.app.inventory(manifest.BootstrapSourceID)}
	case partitionOnlyRelease:
		ref := manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: r.peer.Name, Namespace: r.app.Namespace}
		hr := testutil.HelmRelease(r.app.Name, r.app.Namespace, r.value, ref)
		hr.Spec.Chart.Spec.Version = fmt.Sprintf("1.0.%d", *r.plan.Schema.Source.Seed)
		hr.Spec.Suspend = true
		files[obj] = manifesttest.Manifests(hr)
		chart := ChartOrigin{
			Source:   ref,
			Name:     hr.Spec.Chart.Spec.Chart,
			Versions: []string{hr.Spec.Chart.Spec.Version},
		}
		n.inventory = []map[string]any{chart.inventory(&r.app)}
	default:
		files[obj] = manifesttest.Manifests(manifesttest.ConfigMap("", r.app.Name, nil))
		return n
	}
	n.inventory[0]["suspend"] = true
	return n
}

func (r *entryScope) changedInventory(tb testing.TB, nodes []*partition, untouched bool) {
	tb.Helper()
	base := map[string]string{}
	for _, n := range nodes {
		maps.Copy(base, n.state.files)
	}
	primary := nodes[0]
	stale := Owner{Name: r.peer.Name, Namespace: system, Path: path.Join(primary.root, r.peer.Name)}
	member := stale.Name + ".yaml"
	declaration := fluxKustomization(&stale, manifest.BootstrapSourceID)
	base[path.Join(primary.root, member)] = manifesttest.Manifests(declaration)
	base[path.Join(primary.root, kustFile)] = manifesttest.Resources(fluxopv1.DefaultInstanceName+".yaml", member)
	base[path.Join(stale.Path, kustFile)] = manifesttest.Resources(member)
	base[path.Join(stale.Path, member)] = manifesttest.Manifests(manifesttest.ConfigMap("", stale.Name, nil))
	head := map[string]string{}
	for _, n := range nodes {
		maps.Copy(head, n.state.files)
	}
	changed := manifesttest.ConfigMap(
		r.app.Namespace,
		r.peer.Name,
		map[string]string{r.peer.Name: image(r.peer.Name, *r.plan.Schema.Source.Seed), r.app.Name: r.value},
	)
	head[path.Join(primary.app.Path, member)] = manifesttest.Manifests(changed)
	if !untouched {
		head[path.Join(primary.app.Path, primary.app.Name+".yaml")] += "\n"
	}
	route := directoryComparison(r.plan, r.command.Entry, base, head)
	r.command.Format = jsonFormat
	r.getRows(tb, nodes, comparisonInput{}, "hr", allTarget)
	r.command.Scope.Namespace = r.app.Namespace
	r.getRows(tb, nodes, comparisonInput{}, allTarget)
	r.command.Scope.Namespace = r.value
	r.getRows(tb, nodes, comparisonInput{}, allTarget)
	r.command.Scope.Namespace = ""
	for _, node := range nodes {
		if node != primary || untouched {
			node.inventory = node.inventory[:len(node.inventory)-1]
		}
	}
	r.getRows(tb, nodes, route, "ks")
	for _, r.command.Format = range []string{jsonFormat, tableFormat} {
		r.getRows(tb, nodes, route, allTarget, "")
	}
	r.command.Format = jsonFormat
	r.getRows(tb, nodes, route, "hr")
	r.command.Scope.Namespace = r.app.Namespace
	for _, r.command.Format = range []string{jsonFormat, yamlFormat} {
		r.getRows(tb, nodes, route, allTarget, "")
	}
}

func (r *entryScope) partitionInventory(tb testing.TB, layout uint64, explore bool) {
	tb.Helper()
	formats := [...]string{tableFormat, cliNameKey, jsonFormat, yamlFormat}
	if layout >= partitionOnlyKs {
		n := r.standaloneInventory(layout)
		for _, r.command.Format = range formats {
			r.getRows(tb, []*partition{n}, comparisonInput{}, allTarget, "")
		}
		return
	}
	roots := r.clusterRoots()
	nodes := make([]*partition, len(roots))
	for i, folder := range roots {
		nodes[i] = r.podNode(tb, folder, folder, podAndRelease)
	}
	r.command.Entry = "."
	if layout == partitionChanged {
		r.changedInventory(tb, nodes, explore)
		return
	}
	for _, n := range nodes {
		copyFiles(r.plan.Files, repository, n.state.files)
	}
	r.command.Format = formats[(layout-partitionTables)%uint64(len(formats))]
	r.getRows(tb, nodes, comparisonInput{}, allTarget, "", "ks", "hr", imagesTarget)
	r.command.Scope.Namespace = r.value
	r.getRows(tb, nodes, comparisonInput{}, allTarget, "")
	r.command.Entry, r.command.Scope.Namespace = nodes[0].root, ""
	r.getRows(tb, nodes[:1], comparisonInput{}, allTarget, "", "ks", "hr", imagesTarget)
}
