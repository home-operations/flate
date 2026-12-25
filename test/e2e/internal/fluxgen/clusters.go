package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type partition struct {
	blocked   string
	root      string
	app       Owner
	source    manifest.NamedResource
	state     packageState
	images    []string
	inventory []map[string]any
}

func (n *partition) materialize(tb testing.TB, r *entryScope, value string, equalInterval bool) {
	tb.Helper()
	root, pathName := n.root, n.app.Path
	n.source = repositorySource(*r.plan.Schema.Source.Seed)
	attached := strings.HasPrefix(pathName, root+"/")
	if !attached {
		n.source = manifest.BootstrapSourceID
	}
	parent := Owner{Name: n.source.Name, Namespace: system, Path: root}
	instance := syncInstance(r.plan, n.source, "./"+root)
	git, sync := syncResources(instance, &parent, n.source)
	ks := fluxKustomization(&n.app, manifest.BootstrapSourceID)
	ks.Spec.SourceRef.Namespace = ""
	cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: value})
	declaration, member := instance.Name+".yaml", cm.Name+".yaml"
	files := map[string]string{path.Join(pathName, kustFile): manifesttest.Resources(member)}
	if attached {
		files[path.Join(root, declaration)] = manifesttest.Manifests(instance, ks)
		files[path.Join(root, kustFile)] = manifesttest.Resources(declaration)
	} else {
		if !equalInterval {
			git.Spec.Interval = sync.Spec.Interval
		}
		ks.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
		cm.Data[providerValue] = "${" + substitutionKey + "}"
		files[path.Join(root, declaration)] = manifesttest.Manifests(instance)
		files[path.Join(root, ks.Name+".yaml")] = manifesttest.Manifests(ks)
		files[path.Join(root, git.Name+".yaml")] = manifesttest.Manifests(git)
	}
	files[path.Join(pathName, member)] = manifesttest.Manifests(cm)
	cm.Data[providerValue] = value
	result := n.app.ownedDocument(tb, cm)
	n.state = packageState{files: files, resource: result, docs: []map[string]any{
		parent.ownedDocument(
			tb,
			instance,
		),
		syncDeclaration(git),
		syncDeclaration(sync),
		parent.ownedDocument(tb, ks),
		result,
	}}
}

func (r *entryScope) clusterRoots() []string {
	roots := []string{r.app.Name, r.peer.Name}
	slices.Sort(roots)
	return roots
}

func (r *entryScope) partitions(tb testing.TB, mode uint64, equalInterval bool) {
	tb.Helper()
	const members = 3
	r.command.Entry, r.command.Format = ".", jsonFormat
	r.plan.Schema.Case.Directory = repoToken
	folders := r.allOwners[:members]
	views := make([]*partition, 0, len(folders))
	base := map[string]string{}
	for i := range folders {
		folder := folders[i].Name
		node := &partition{root: folder, app: Owner{Name: r.value, Namespace: system, Path: path.Join(folder, r.value)}}
		if mode >= detachedPartitions {
			node.root, node.app.Path = path.Join(r.peer.Name, "clusters", folder), path.Join(r.app.Name, folder)
		}
		node.materialize(tb, r, folder, equalInterval)
		switch mode {
		case movedPartitions:
			maps.Copy(base, node.state.files)
			node.root = path.Join(r.value, folders[len(folders)-1-i].Name)
			node.materialize(tb, r, folder, equalInterval)
		case singlePartition:
			maps.Copy(base, node.state.files)
			if i > 0 {
				continue
			}
		}
		views = append(views, node)
	}
	slices.SortFunc(views, func(a, b *partition) int { return strings.Compare(a.root, b.root) })
	if mode == changedPartitions {
		r.comparePartitions(tb, views)
		return
	}
	files := map[string]string{}
	for _, node := range views {
		maps.Copy(files, node.state.files)
	}
	if mode >= detachedPartitions {
		r.plan.Files[path.Join(repository, "."+r.value, r.app.Name, r.peer.Name+".yaml")] = manifesttest.YAML(
			map[string]string{r.value: r.app.Name},
		)
	}
	if len(base) > 0 {
		copyFiles(r.plan.Files, repository, base)
		r.editFiles(base, files)
	} else {
		copyFiles(r.plan.Files, repository, files)
	}
	if mode == nativePartitions {
		r.partitionBuild(tb, views)
	} else {
		r.partitionTable(tb, views)
	}
	if mode == nativePartitions || mode == detachedPartitions {
		for i := range views {
			r.command.Entry = views[i].root
			r.partitionTable(tb, views[i:i+1])
		}
	}
}

func partitionSummary(nodes []*partition) string {
	if len(nodes) == 1 {
		return ""
	}
	var rows strings.Builder
	for i := range nodes {
		fmt.Fprintf(&rows, "\n  %s: ✓ 0 failed\n", nodes[i].root)
	}
	return rows.String()
}

func partitionDocuments(tb testing.TB, nodes []*partition, named bool, format string) *string {
	tb.Helper()
	groups := make([]output.DocumentGroup, len(nodes))
	for i := range nodes {
		node := nodes[i]
		groups[i] = output.DocumentGroup{Cluster: node.root, Documents: node.state.docs}
		if named {
			groups[i].Documents = []map[string]any{node.state.resource}
		}
	}
	return groupedDocuments(tb, format, groups)
}

func (r *entryScope) partitionTable(tb testing.TB, nodes []*partition) {
	tb.Helper()
	cmd := r.command
	cmd.workingDirectory = cmd.Entry == "."
	cmd.Target, cmd.Scope.Name = "ks", nodes[0].app.Name
	groups := make([]output.DocumentGroup, len(nodes))
	for i, node := range nodes {
		groups[i] = output.DocumentGroup{
			Cluster:   node.root,
			Documents: []map[string]any{node.app.inventory(manifest.BootstrapSourceID)},
		}
	}
	stderr := persistenceNotice() + partitionSummary(nodes)
	r.invoke(
		cmd.step(getVerb, cmd.Scope),
		&CLIProperty{Stdout: inventoryOutput(tb, tableFormat, false, groups...), Stderr: stderr},
	)
	r.invoke(cmd.build(), &CLIProperty{Stdout: partitionDocuments(tb, nodes, true, jsonFormat), Stderr: stderr})
}

func (r *entryScope) partitionBuild(tb testing.TB, nodes []*partition) {
	tb.Helper()
	cmd := r.command
	stderr := persistenceNotice() + partitionSummary(nodes)
	for _, named := range []bool{false, true} {
		if named {
			cmd.Target, cmd.Scope.Name = "ks", nodes[0].app.Name
		}
		cmd.Format = cliNameKey
		var names strings.Builder
		for i := range nodes {
			node := nodes[i]
			if named {
				fmt.Fprintf(&names, "%s:%s\n", node.root, node.app.Name)
				continue
			}
			for _, name := range []string{node.source.Name, node.app.Name} {
				fmt.Fprintf(&names, "%s:%s/%s\n", node.root, manifest.KindKustomization, name)
			}
		}
		r.cached(cmd.get(), &CLIProperty{Stdout: new(names.String()), Stderr: stderr})
		cmd.Format = jsonFormat
		r.invoke(cmd.build(), &CLIProperty{Stdout: partitionDocuments(tb, nodes, named, jsonFormat), Stderr: stderr})
	}
}

// ChangeGroup holds the independently modeled changes for one cluster.
type ChangeGroup struct {
	Added      bool               `json:"added,omitempty"`
	Changes    []diff.Change      `json:"changes"`
	Cluster    string             `json:"cluster"`
	Removed    bool               `json:"removed,omitempty"`
	Suppressed []diff.Suppression `json:"suppressed"`
}

func (r *entryScope) comparePartitions(tb testing.TB, views []*partition) {
	tb.Helper()
	before, after := map[string]string{}, map[string]string{}
	for i := range views {
		node := views[i]
		maps.Copy(before, node.state.files)
		if i != len(views)-1 {
			maps.Copy(after, node.state.files)
		}
	}
	primary := views[0]
	edited := *primary
	edited.materialize(tb, r, r.value, false)
	maps.Copy(after, edited.state.files)
	cmd := r.command
	cmd.Target, cmd.Scope.Name = "ks", primary.app.Name
	forward := directoryComparison(r.plan, cmd.Entry, before, after)
	reverse := comparisonInput{flag: "--path-orig=" + repoToken}
	for i, route := range []comparisonInput{forward, reverse} {
		groups := make([]ChangeGroup, len(views))
		for j := range views {
			node := views[j]
			group := ChangeGroup{Cluster: node.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
			left, right := node.state.resource, edited.state.resource
			if j == len(views)-1 {
				right = nil
				group.Removed, group.Added = i == 0, i == 1
			}
			if i == 1 {
				left, right = right, left
			}
			if j == 0 || j == len(views)-1 {
				parent := diff.Parent{NamedResource: node.app.identity(), Path: node.app.Path}
				group.Changes = append(group.Changes, documentChange(&parent, left, right))
			}
			groups[j] = group
			if i == 0 && !group.Removed {
				r.compareCluster(tb, &cmd, &group, route)
			}
		}
		r.cached(
			cmd.diff(route, jsonFormat),
			&CLIProperty{Stdout: jsonOutput(tb, groups), Stderr: persistenceNotice() + partitionSummary(views)},
		)
		cmd.root = baselineToken
	}
	cmd.Entry = views[len(views)-1].root
	r.invoke(cmd.build(), &CLIProperty{Stdout: partitionDocuments(tb, views[len(views)-1:], true, jsonFormat)})
}
