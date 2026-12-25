package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func partitionStatus(nodes []*partition, prefix string, warnings ...string) *CLIProperty {
	if nodes[0].blocked == "" {
		return &CLIProperty{Stderr: persistenceNotice(warnings...) + partitionSummary(nodes)}
	}
	n := nodes[0]
	missing := testutil.KustomizationID(n.root+": "+n.app.Namespace, n.blocked)
	row := missingInputRow(prefix, missing, n.root+": "+n.app.identity().NamespacedName())
	summary := fmt.Sprintf("\n  %s: ✗ 1 failed · 1 blocked\n\n  %s: ✓ 0 failed\n", n.root, nodes[1].root)
	return &CLIProperty{Code: 1, Stderr: "\n" + row + persistenceNotice(warnings...) + summary}
}

func (r *entryScope) partitionSelection(tb testing.TB, layout uint64) {
	tb.Helper()
	roots := r.clusterRoots()
	r.command.Format = jsonFormat
	nodes := make([]*partition, len(roots))
	for i, folder := range roots {
		pod := podAlone
		if i == 0 && layout == partitionPartial {
			pod = podBlocked
		}
		nodes[i] = r.podNode(tb, folder, folder, pod)
		copyFiles(r.plan.Files, repository, nodes[i].state.files)
	}
	want := partitionStatus(nodes, "")
	want.Stdout = partitionDocuments(tb, nodes, false, jsonFormat)
	r.invoke(r.command.build(), want)
	if layout == partitionNamed {
		for i, n := range nodes {
			cmd := r.command
			cmd.Entry = n.root
			r.invoke(cmd.build(), &CLIProperty{Stdout: partitionDocuments(tb, nodes[i:i+1], false, jsonFormat)})
		}
		r.command.Format = tableFormat
		r.getRows(tb, nodes, comparisonInput{}, "ks", imagesTarget)
	}
	withRelease := r.podNode(tb, roots[1], roots[1], podAndRelease)
	r.editFiles(nodes[1].state.files, withRelease.state.files)
	nodes[1] = withRelease
	if layout == partitionPartial {
		for _, r.command.Format = range []string{tableFormat, cliNameKey, jsonFormat, yamlFormat} {
			r.getRows(tb, nodes, comparisonInput{}, allTarget, "", imagesTarget)
		}
		return
	}
	r.getRows(tb, nodes, comparisonInput{}, allTarget)
	r.command.Target, r.command.Scope.Name, r.command.Format = "ks", nodes[0].app.Name, cliNameKey
	r.getRows(tb, nodes, comparisonInput{}, "ks")
	body := partitionTests(nodes, []manifest.NamedResource{nodes[0].app.identity()}, nil)
	r.invoke(r.command.step(testVerb, r.command.Scope), &CLIProperty{Stdout: body})
	n := nodes[0]
	extra := Owner{Name: r.peer.Name, Namespace: n.app.Namespace, Path: n.app.Path}
	file := extra.Name + ".yaml"
	r.editFiles(
		nil,
		map[string]string{
			path.Join(n.root, file):     manifesttest.Manifests(fluxKustomization(&extra, manifest.BootstrapSourceID)),
			path.Join(n.root, kustFile): manifesttest.Resources(fluxopv1.DefaultInstanceName+".yaml", file),
		},
	)
	n.inventory = append(n.inventory, extra.inventory(manifest.BootstrapSourceID))
	r.command.Scope.Name = extra.Name
	for _, r.command.Format = range []string{cliNameKey, tableFormat} {
		r.getRows(tb, nodes[:1], comparisonInput{}, "ks")
	}
	r.invoke(r.command.step(testVerb, r.command.Scope), &CLIProperty{Stdout: passedTests(extra.identity())})
	r.command.Scope.Name = r.app.Name + "-" + r.peer.Name
	miss := selectionMiss(manifest.KindKustomization, r.command.Scope.Name, false)
	miss.Stderr += partitionSummary(nodes)
	r.invoke(r.command.get(), miss)
}

func (r *entryScope) clusterInputs(tb testing.TB, layout uint64) {
	tb.Helper()
	roots := r.clusterRoots()
	nodes := make([]*partition, len(roots))
	groups := make([]ChangeGroup, len(nodes))
	before := map[string]string{}
	common := path.Join(r.value, r.app.Name)
	shared := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.peer.Name})
	private := manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, map[string]string{providerValue: r.peer.Name})
	component := nativeKustomization([]string{shared.Name + ".yaml"})
	component.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	before[path.Join(common, kustFile)] = manifesttest.YAML(component)
	file := path.Join(common, shared.Name+".yaml")
	before[file] = manifesttest.Manifests(shared)
	for i, root := range roots {
		n := r.podNode(tb, root, root, podAlone)
		nodes[i] = n
		maps.Copy(before, n.state.files)
		recipe := nativeKustomization([]string{n.app.Name + ".yaml", private.Name + ".yaml"})
		recipe.Components = []string{relativeTo(tb, n.app.Path, common)}
		before[path.Join(n.app.Path, kustFile)] = manifesttest.YAML(recipe)
		before[path.Join(n.app.Path, private.Name+".yaml")] = manifesttest.Manifests(private)
	}
	input := shared
	if layout == partitionPrivateInput {
		input = private
		file = path.Join(nodes[0].app.Path, private.Name+".yaml")
	}
	changed := input.DeepCopy()
	changed.Data[providerValue] = r.value
	head := maps.Clone(before)
	head[file] = manifesttest.Manifests(changed)
	route := directoryComparison(r.plan, r.command.Entry, before, head)
	for i, n := range nodes {
		group := ChangeGroup{Cluster: n.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
		if i == 0 || layout == partitionSharedInput {
			group.Changes = []diff.Change{n.app.changedObject(tb, input, changed)}
		}
		groups[i] = group
		r.compareCluster(tb, &r.command, &group, route)
	}
	r.invoke(
		r.command.diff(route, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, groups), Stderr: persistenceNotice() + partitionSummary(nodes)},
	)
}

func (r *cliRun) compareCluster(tb testing.TB, parent *cliChoice, group *ChangeGroup, route comparisonInput) {
	tb.Helper()
	cmd := *parent
	cmd.Entry = group.Cluster
	if strings.HasPrefix(route.flag, "--path-orig=") {
		route.flag = "--path-orig=" + path.Join(baselineToken, cmd.Entry)
	}
	report := diffReport{Changes: group.Changes, Suppressed: group.Suppressed}
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
}

func (n *partition) removedGroup() ChangeGroup {
	result := ChangeGroup{Cluster: n.root, Removed: true, Suppressed: []diff.Suppression{}}
	parent := Owner{Name: n.source.Name, Namespace: system, Path: n.root}
	root := diff.Parent{NamedResource: parent.identity(), Path: n.root}
	app := diff.Parent{NamedResource: n.app.identity(), Path: n.app.Path}
	for i, producer := range []diff.Parent{root, root, root, root, app} {
		result.Changes = append(result.Changes, documentChange(&producer, n.state.docs[i], nil))
	}
	slices.SortStableFunc(
		result.Changes,
		func(a, b diff.Change) int { return a.Parent.NamedResource.Compare(b.Parent.NamedResource) },
	)
	return result
}

func (r *entryScope) clusterFailure(tb testing.TB, removed bool) {
	tb.Helper()
	roots := r.clusterRoots()
	left := r.podNode(tb, roots[0], r.app.Name, podAlone)
	right := r.podNode(tb, roots[1], r.app.Name, podAlone)
	live := r.podNode(tb, roots[1], r.peer.Name, podAlone)
	before := maps.Clone(left.state.files)
	maps.Copy(before, right.state.files)
	after := maps.Clone(live.state.files)
	var hunks []string
	groups := []ChangeGroup{left.removedGroup(), right.reportChange(tb, live, &hunks)}
	nodes := []*partition{left, live}
	var warnings []string
	if !removed {
		failed := r.podNode(tb, left.root, r.peer.Name, podBlocked)
		nodes[0] = failed
		maps.Copy(after, failed.state.files)
		dependency := testutil.KustomizationID(system, failed.blocked)
		note := diff.Suppression{
			Parent: diff.Parent{NamedResource: failed.app.identity(), Path: failed.app.Path},
			Side:   sideCurrent,
			Count:  1,
			Reason: "dependencies failed: " + dependency.String() + ": dependency not found",
		}
		parent := Owner{Name: left.source.Name, Namespace: system, Path: left.root}
		edit := documentChange(
			&diff.Parent{NamedResource: parent.identity(), Path: left.root},
			left.state.docs[len(left.state.docs)-2],
			failed.state.docs[len(failed.state.docs)-1],
		)
		groups[0] = ChangeGroup{Cluster: left.root, Changes: []diff.Change{edit}, Suppressed: []diff.Suppression{note}}
		note.Parent.Namespace = left.root + ": " + note.Parent.Namespace
		warnings = append(warnings, suppressionMessage(&note))
	}
	cmd := r.command
	route := directoryComparison(r.plan, cmd.Entry, before, after)
	r.compareCluster(tb, &r.command, &groups[1], route)
	status := partitionStatus(nodes, currentSnapshot, warnings...)
	invoke := func(style string, body *string) {
		status.Stdout = body
		inv := r.invoke(cmd.diff(route, style), status)
		inv.ProbeExits = [2]int{0, status.Code}
		if removed {
			inv.ProbeClusters[1] = live.root
		}
	}
	invoke(jsonFormat, jsonOutput(tb, groups))
	cmd.Target = imagesTarget
	images := []output.ImageGroup{
		{Cluster: left.root, Images: []string{}, Removed: removed},
		{Cluster: live.root, Images: live.images},
	}
	for _, format := range []string{"", jsonFormat, yamlFormat} {
		invoke(format, partitionImages(tb, format, images))
	}
}

// The test roster repeats the same target identities in each partition.
func partitionTests(
	nodes []*partition,
	passed []manifest.NamedResource,
	suspended map[string][]manifest.NamedResource,
) *string {
	var roster, summary strings.Builder
	skipped := 0
	for _, n := range nodes {
		held := suspended[n.root]
		names := append(slices.Clone(passed), held...)
		width := 0
		for i := range names {
			names[i].Namespace = n.root + ": " + names[i].Namespace
			width = max(width, len(names[i].Kind))
		}
		roster.WriteByte('\n')
		writeTestRows(&roster, width, names, slices.Clone(names[len(passed):])...)
		fmt.Fprintf(&summary, "\n  %s: ✓ %d passed", n.root, len(passed))
		if len(held) > 0 {
			skipped += len(held)
			fmt.Fprintf(&summary, " · %d skipped", len(held))
		}
		summary.WriteByte('\n')
	}
	fmt.Fprintf(&summary, "\nInvocation totals\n  ✓ %d passed", len(nodes)*len(passed))
	if skipped > 0 {
		fmt.Fprintf(&summary, " · %d skipped", skipped)
	}
	return new(roster.String() + summary.String() + "   <DUR>\n")
}
