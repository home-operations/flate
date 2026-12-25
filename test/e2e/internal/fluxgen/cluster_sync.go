package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// ClusterOrdering varies checkout visibility around a release ordering edge.
type ClusterOrdering uint64

// Only the edited cluster has the dependency, even when its peer shares all files.
const (
	IsolatedClusters ClusterOrdering = iota
	UnfilteredClusters
	SingleCluster
	InstanceOrdering
)

// Generate keeps the ordering target unchanged so only the dependent release contributes a diff.
func (l ClusterOrdering) Generate(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newEntryScope(seed, uint64(l))
	r.command.Entry, r.command.Format, r.command.cache = ".", jsonFormat, ""
	folders := r.clusterRoots()
	if l == SingleCluster || l == InstanceOrdering {
		folders = []string{r.app.Name}
	}
	nodes := make([]*partition, len(folders))
	groups := make([]ChangeGroup, len(folders))
	dir := namesFor(seed).label("clusters")
	chart := path.Join(chartutil.ChartsDir, r.value)
	cm := manifesttest.ConfigMap("", "{{ .Release.Name }}", map[string]string{providerValue: valueExpression})
	base, edits := map[string]string{}, map[string]string{}
	writeChart(base, chart, manifestChart(r.value, "1.0.0", cm))
	for i, folder := range folders {
		prefix := path.Join(dir, folder)
		root := path.Join(prefix, system)
		source := manifest.BootstrapSourceID
		git := localGitRepository(source)
		if l != UnfilteredClusters {
			git.Spec.Ignore = new(fmt.Sprintf("/*\n!/%s\n!/%s\n/%s/*\n!/%s\n", chartutil.ChartsDir, dir, dir, prefix))
		}
		sync := Owner{Name: source.Name, Namespace: system, Path: root}
		base[path.Join(root, source.Name+".yaml")] = manifesttest.Manifests(git, fluxKustomization(&sync, source))
		n := &partition{root: root, source: source, state: packageState{files: base}}
		nodes[i] = n
		groups[i] = n.orderedReleases(tb, r, chart, edits)
		if l == InstanceOrdering {
			instance := syncInstance(r.plan, source, "./"+dir)
			instance.Spec.Sync.URL = gitURL(source, "https")
			base[path.Join(root, source.Name+".yaml")] = manifesttest.YAML(instance)
			base[path.Join(dir, kustFile)] = manifesttest.Resources(
				path.Join(folder, system, source.Name+".yaml"),
				path.Join(folder, system, r.app.Name+".yaml"),
				path.Join(folder, system, r.peer.Name+".yaml"),
			)
		}
	}
	copyFiles(r.plan.Files, repository, base)
	schema := &r.plan.Schema
	schema.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, headCommit, nil, edits)}
	schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
	schema.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	if l == InstanceOrdering {
		r.checkInstanceOrdering(dir)
		return r.plan, r.want
	}
	status := partitionSummary(nodes)
	full := partitionDocuments(tb, nodes, false, jsonFormat)
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: full, Stderr: status})
	if len(groups) == 1 {
		r.rootChanges(tb, groups[0].Changes)
	} else {
		if l == IsolatedClusters {
			status = warningNotice(unchangedWarnings(path.Join(dir, r.peer.Name, system))...) + status
		}
		r.invoke(r.command.diff(baseRoute(), jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, groups), Stderr: status})
	}
	return r.plan, r.want
}

func (r *entryScope) checkInstanceOrdering(dir string) {
	cmd := r.command
	cmd.Entry = dir
	step := cmd.step(testVerb, cliScope{})
	step.Invoke.Argv = append(step.Invoke.Argv, baseRoute().flag)
	source := manifest.BootstrapSourceID
	root := Owner{Name: source.Name, Namespace: source.Namespace}
	dep := r.peer
	dep.Namespace = source.Namespace
	web := r.app
	web.Namespace = source.Namespace
	owners := []manifest.NamedResource{root.identity(), dep.identity(), web.identity()}
	slices.SortFunc(owners, manifest.NamedResource.Compare)
	var rows strings.Builder
	for _, owner := range owners {
		if owner == dep.identity() {
			fmt.Fprintf(&rows, "  ‒  %s  %s  unchanged\n", owner.Kind, owner.NamespacedName())
		} else {
			fmt.Fprintf(&rows, "  ✓  %s  %s\n", owner.Kind, owner.NamespacedName())
		}
	}
	release := testutil.HelmReleaseID(r.app.Namespace, r.app.Name)
	fmt.Fprintf(&rows, "  ✓  %-*s  %s\n", len(manifest.KindKustomization), release.Kind, release.NamespacedName())
	r.invoke(step, &CLIProperty{Stdout: new(fmt.Sprintf(
		"\n%s\n  ✓ 3 passed · 1 skipped   <DUR>\n", rows.String(),
	))})
}

func (n *partition) orderedReleases(tb testing.TB, r *entryScope, chart string, edits map[string]string) ChangeGroup {
	tb.Helper()
	group := ChangeGroup{Cluster: n.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	dir := path.Dir(n.root)
	folder := path.Base(dir)
	owners := []Owner{r.app}
	if folder == r.app.Name {
		owners = append(owners, r.peer)
	}
	for _, owner := range owners {
		hr := testutil.HelmRelease(owner.Name, owner.Namespace, "./"+chart, n.source)
		id := testutil.HelmReleaseID(owner.Namespace, owner.Name)
		owner.Namespace, owner.Path = system, path.Join(dir, owner.Path)
		member := path.Join(owner.Path, owner.Workload.File)
		n.state.files[path.Join(n.root, owner.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&owner, n.source))
		value := map[string]string{providerValue: folder}
		hr.Spec.Values = manifesttest.JSON(value)
		doc := configMapModel(id, id.Name, value)
		if folder == r.app.Name && owner.Name == r.app.Name {
			hr.Spec.DependsOn = []helmv2.DependencyReference{{Name: r.peer.Name}}
			next := hr.DeepCopy()
			value[providerValue] = r.value
			next.Spec.Values = manifesttest.JSON(value)
			edits[member] = manifesttest.YAML(next)
			after := configMapModel(id, id.Name, value)
			group.Changes = []diff.Change{
				documentChange(&diff.Parent{NamedResource: id}, doc, after),
				owner.changedObject(tb, hr, next),
			}
			doc = after
		}
		n.state.files[member] = manifesttest.YAML(hr)
		n.state.docs = append(n.state.docs, doc)
	}
	sortDocuments(n.state.docs)
	return group
}

// Both installers publish an application and an input owned by its sync root.
type installedPartition struct {
	partition

	sync, installer Owner
	input           map[string]any
	active          map[string]any
	overlap         []map[string]any
}

func (r *entryScope) clusterInstall(tb testing.TB, layout uint64) {
	tb.Helper()
	folders := r.clusterRoots()
	chart := layout == partitionChartSync
	state := func(folder, revision string, edited bool) *installedPartition {
		n := &installedPartition{}
		n.root = path.Join(r.command.Entry, folder)
		n.app = r.app
		n.source = manifest.BootstrapSourceID
		n.app.Namespace = n.source.Namespace
		n.app.Path = path.Join(n.root, n.app.Name)
		if chart {
			n.app.Path = path.Join(n.app.Name, folder)
		} else {
			n.root = path.Join(n.root, r.value)
		}
		n.sync = Owner{Name: n.source.Name, Namespace: n.source.Namespace, Path: n.root}
		n.installer = Owner{Name: r.peer.Name, Namespace: n.source.Namespace, Path: path.Join(n.root, r.peer.Name)}
		if !chart {
			n.installer.Name = n.source.Name
			n.installer.Path = path.Join(n.root, n.installer.Name)
		}
		if chart {
			n.chartSync(tb, r, revision, folder == folders[0])
		} else {
			label := folder
			if layout != partitionWorkloadOnly && edited {
				label = revision
			}
			n.filteredSync(tb, r, label, layout == partitionSyncBuilder && edited)
		}
		workload := manifesttest.ConfigMap("", n.app.Name, map[string]string{providerValue: revision})
		if chart {
			workload.Data[providerValue] = "${" + substitutionKey + "}"
		}
		file := workload.Name + ".yaml"
		n.state.files[path.Join(n.app.Path, kustFile)] = manifesttest.Resources(file)
		n.state.files[path.Join(n.app.Path, file)] = manifesttest.YAML(workload)
		workload.Data[providerValue] = revision
		n.state.resource = n.app.ownedDocument(tb, workload)
		if chart {
			n.state.docs = append(n.state.docs, n.state.resource)
			sortDocuments(n.state.docs)
		} else {
			n.state.docs = append([]map[string]any{n.state.resource}, n.state.docs...)
		}
		return n
	}
	current := state(folders[0], folders[0], false)
	peer := state(folders[1], folders[1], false)
	edited := state(folders[0], r.value, true)
	nodes := []*partition{&current.partition, &peer.partition}
	for _, n := range nodes {
		copyFiles(r.plan.Files, repository, n.state.files)
	}
	r.installComparison(tb, nodes, []*installedPartition{current, peer, edited}, layout)
}

func (n *installedPartition) filteredSync(tb testing.TB, r *entryScope, label string, builder bool) {
	tb.Helper()
	instance := syncInstance(r.plan, n.source, "./"+n.root)
	git, sync := syncResources(instance, &n.sync, n.source)
	git.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: plumbing.ReferenceName(instance.Spec.Sync.Ref).Short()}
	git.Spec.Ignore = new("/" + path.Base(path.Dir(n.root)) + "-" + r.value + "\n")
	ns := &corev1.Namespace{Name: n.source.Namespace}
	app := fluxKustomization(&n.app, n.source)
	app.Spec.SourceRef.Namespace = ""
	file, space, apps := n.source.Name+".yaml", r.value+".yaml", app.Name+".yaml"
	setup := nativeKustomization([]string{file, space})
	setup.Patches = []types.Patch{labelPatch(watcherv1.NamespaceKind, ns.Name, r.value, label)}
	n.state.files = map[string]string{
		path.Join(n.root, apps):               manifesttest.YAML(app),
		path.Join(n.installer.Path, file):     manifesttest.Manifests(git, sync),
		path.Join(n.installer.Path, space):    manifesttest.YAML(ns),
		path.Join(n.installer.Path, kustFile): manifesttest.YAML(setup),
	}
	if builder {
		n.state.files[path.Join(n.root, kustFile)] = manifesttest.Resources(apps, n.installer.Name)
	}
	ns.Labels = ownerLabels(n.sync.identity())
	ns.Labels[r.value] = label
	n.input = modeledObject(ns)
	// The patched bootstrap publishes the applied objects and retains the original sync declaration.
	n.state.docs = append(n.sync.ownedDocuments(tb, git, app, sync), n.input, modeledObject(sync))
}

func (n *installedPartition) chartSync(tb testing.TB, r *entryScope, value string, extra bool) {
	tb.Helper()
	instance := syncInstance(r.plan, n.source, "./"+n.root)
	_, sync := syncResources(instance, &n.sync, n.source)
	release := syncInstaller(r.plan, n.source, instance, r.value)
	release.Namespace = n.source.Namespace
	app := fluxKustomization(&n.app, n.source)
	app.Spec.SourceRef.Namespace = ""
	app.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, n.installer.Name)
	owner := fluxKustomization(&n.installer, n.source)
	config := manifesttest.ConfigMap(n.source.Namespace, n.installer.Name, map[string]string{substitutionKey: value})
	inputs := []runtime.Object{app, owner, config}
	members := []runtime.Object{release}
	if extra {
		c := ChartOrigin{
			Source: manifest.NamedResource{
				Group:     sourcev1.GroupVersion.Group,
				Kind:      sourcev1.OCIRepositoryKind,
				Namespace: release.Namespace,
				Name:      n.installer.Name,
			},
			Name:     r.value,
			Versions: []string{r.value},
		}
		held := c.ociRepository()
		held.Spec.Suspend = true
		custom := &metav1.PartialObjectMetadata{
			APIVersion: r.value + ".invalid/v1",
			Kind:       "Rule",
			Namespace:  release.Namespace,
			Name:       n.installer.Name + "-" + r.value,
		}
		inputs = append(inputs, release)
		n.active = n.sync.ownedDocument(tb, release)
		suspended := testutil.HelmRelease(n.installer.Name, n.installer.Namespace, "", c.Source)
		suspended.Spec.Suspend = true
		members = []runtime.Object{suspended, held, custom}
	}
	file := n.installer.Name + ".yaml"
	n.state.files = map[string]string{
		path.Join(n.root, file):               manifesttest.Manifests(inputs...),
		path.Join(n.installer.Path, kustFile): manifesttest.Resources(file),
		path.Join(n.installer.Path, file):     manifesttest.Manifests(members...),
	}
	n.overlap = n.sync.ownedDocuments(tb, members...)
	n.input = n.sync.ownedDocument(tb, config)
	n.state.docs = append(n.sync.ownedDocuments(tb, app, owner), n.input, syncDeclaration(sync))
}

func (n *installedPartition) collisions(cluster, prefix string) []string {
	warnings := make([]string, len(n.overlap))
	for i, document := range n.overlap {
		id := manifest.DocIdentity(document)
		if cluster != "" {
			id.Namespace = cluster + ": " + id.Namespace
		}
		warnings[i] = producerConflict(id, prefix, n.installer.identity(), n.sync.identity().String())
	}
	return warnings
}

func (r *entryScope) installComparison(tb testing.TB, nodes []*partition, all []*installedPartition, layout uint64) {
	tb.Helper()
	base, peer, head := all[0], all[1], all[2]
	r.command.Entry, r.command.cache, r.command.Format = ".", "", yamlFormat
	status := partitionSummary(nodes)
	if layout == partitionChartSync {
		r.command.Format = jsonFormat
		warnings := append(base.collisions(base.root, ""), peer.collisions(peer.root, "")...)
		r.command.Only.Argument = new(manifest.KindConfigMap + "," + manifest.KindKustomization)
		r.invoke(
			r.command.build(),
			&CLIProperty{
				Stdout: partitionDocuments(tb, nodes, false, jsonFormat),
				Stderr: warningNotice(warnings...) + status,
			},
		)
		base.checkInstaller(tb, r, nodes, warnings)
	} else if layout != partitionWorkloadOnly {
		r.invoke(
			r.command.build(),
			&CLIProperty{Stdout: partitionDocuments(tb, nodes, false, yamlFormat), Stderr: status},
		)
	}
	r.editFiles(base.state.files, head.state.files)
	if layout == partitionSyncBuilder {
		nodes[0] = &head.partition
		r.invoke(
			r.command.build(),
			&CLIProperty{Stdout: partitionDocuments(tb, nodes, false, yamlFormat), Stderr: status},
		)
	}
	route := baseRoute()
	suppressed := []diff.Suppression{}
	if layout == partitionChartSync {
		warnings := append(
			base.collisions(base.root, origSnapshot),
			head.collisions(head.root, currentSnapshot)...)
		note := suspendedSnapshots(manifest.DocIdentity(base.overlap[0]))
		suppressed = append(suppressed, note)
		note.Parent.Namespace = base.root + ": " + note.Parent.Namespace
		warnings = append(warnings, suppressionMessage(&note))
		status = warningNotice(warnings...) + status
	}
	compare := func(from, to *installedPartition) {
		group := ChangeGroup{Cluster: from.root, Suppressed: suppressed}
		app := diff.Parent{NamedResource: from.app.identity(), Path: from.app.Path}
		group.Changes = []diff.Change{documentChange(&app, from.state.resource, to.state.resource)}
		if layout != partitionWorkloadOnly {
			root := diff.Parent{NamedResource: from.sync.identity(), Path: from.root}
			group.Changes = append(group.Changes, documentChange(&root, from.input, to.input))
		}
		groups := []ChangeGroup{group, {Cluster: peer.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}}
		r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, groups), Stderr: status})
		if layout != partitionChartSync {
			r.compareCluster(tb, &r.command, &group, route)
		}
	}
	compare(base, head)
	if layout == partitionSyncBuilder {
		scenario := &r.plan.Schema.Case
		edit := scenario.Steps[1].Edit.Overlay
		r.plan.Schema.Commits = append(r.plan.Schema.Commits, syncCommit(headCommit, baseCommit, edit, 1))
		scenario.Steps = append(
			scenario.Steps,
			testfixture.Step{ID: "restore", Edit: &testfixture.Operation{Commit: baseCommit}},
		)
		route.flag = baseFlag + "=@@commit:" + headCommit + "@@"
		compare(head, base)
	}
}

func (n *installedPartition) checkInstaller(tb testing.TB, r *entryScope, nodes []*partition, warnings []string) {
	tb.Helper()
	cmd := r.command
	passed := []manifest.NamedResource{
		n.app.identity(),
		n.installer.identity(),
		n.sync.identity(),
		manifest.DocIdentity(n.active),
	}
	held := []manifest.NamedResource{manifest.DocIdentity(n.overlap[0]), manifest.DocIdentity(n.overlap[1])}
	roster := partitionTests(nodes, passed, map[string][]manifest.NamedResource{n.root: held})
	r.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: roster, Stderr: warningNotice(warnings...)})
	cmd.Format, cmd.Entry = yamlFormat, n.root
	kinds := make([]string, len(n.overlap))
	for i, doc := range n.overlap {
		kinds[i] = manifest.DocKind(doc)
	}
	cmd.Only.Argument = new(strings.Join(kinds, ","))
	docs := append([]map[string]any{n.active}, n.overlap...)
	sortDocuments(docs)
	r.invoke(
		cmd.build(),
		&CLIProperty{
			Format: cmd.Format,
			Stdout: new(documentStream(tb, docs)),
			Stderr: warningNotice(n.collisions("", "")...),
		},
	)
}
