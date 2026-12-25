package fluxgen

import (
	"fmt"
	"path"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func unrelatedInput(input, owner manifest.NamedResource) string {
	return fmt.Sprintf("[%s] %s%s %s: not found; required by\n      %s", manifest.WarnUnrelatedFailure,
		currentSnapshot, input.Kind, input.NamespacedName(), owner)
}

func (r *identityRun) ownerTree(tb testing.TB, mode uint64, side Side) map[string]string {
	tb.Helper()
	files := map[string]string{
		path.Join(r.command.Entry, r.source.Name+".yaml"): manifesttest.YAML(localGitRepository(r.source)),
	}
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	target := &r.app
	if side == Head && (mode == ownedElsewhere || mode == ownedBeforeMove) {
		target = &r.peer
	}
	bad := side == Head
	if mode == ownedBeforeMove {
		bad = side == Base
	}
	owners := []*Owner{&r.app, &r.peer}
	members := make(map[*Owner][]string)
	for _, owner := range owners {
		ks := r.owner(owner)
		if bad && owner == &r.app && mode < removedSibling {
			ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.value)
		}
		files[path.Join(r.command.Entry, owner.Name+".yaml")] = manifesttest.YAML(ks)
		marker := owner.Name + ".yaml"
		files[path.Join(owner.Path, marker)] = manifesttest.YAML(manifesttest.ConfigMap(owner.Name, owner.Name, nil))
		members[owner] = []string{marker}
	}
	if mode != removedSibling || side == Base {
		release := r.release.DeepCopy()
		if side == Head {
			values := map[string]string{providerValue: r.peer.Name}
			if mode >= otherName {
				values[r.value] = r.peer.Name
			}
			release.Spec.Values = manifesttest.JSON(values)
		}
		file := path.Join(target.Path, r.value+".yaml")
		if mode == ownedOutside {
			file = path.Join(r.value, r.value+".yaml")
		}
		files[file] = manifesttest.YAML(release)
		members[target] = append(members[target], relativeTo(tb, target.Path, file))
	}
	if mode >= removedSibling {
		owner, sibling := r.siblingRevision(mode, side)
		file := path.Join(r.source.Name, r.source.Name+".yaml")
		files[file] = manifesttest.YAML(sibling)
		members[owner] = append(members[owner], relativeTo(tb, owner.Path, file))
	}
	for _, owner := range owners {
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(members[owner]...)
	}
	return files
}

func (r *identityRun) siblingRevision(mode uint64, side Side) (*Owner, *helmv2.HelmRelease) {
	sibling := r.release.DeepCopy()
	sibling.Name = r.source.Name
	owner := &r.peer
	if mode == removedSibling {
		owner = &r.app
		if side == Head {
			sibling.Spec.Chart.Spec.Chart = path.Join(path.Dir(sibling.Spec.Chart.Spec.Chart), r.value)
		}
	}
	if mode == otherNamespace {
		sibling.Name, sibling.Namespace = r.release.Name, r.peer.Name
	}
	return owner, sibling
}

func (r *identityRun) ownerHistory(tb testing.TB, mode uint64) {
	tb.Helper()
	r.release.Namespace = r.app.Name
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.app.Name})
	r.chart = manifestChart(r.release.Name, r.chart.Metadata.Version, manifesttest.ConfigMap(
		"{{ .Release.Namespace }}", "{{ .Release.Name }}", map[string]string{providerValue: valueExpression},
	))
	r.chart.Values = map[string]any{providerValue: r.value}
	base, current := r.ownerTree(tb, mode, Base), r.ownerTree(tb, mode, Head)
	route := directoryComparison(r.plan, r.command.Entry, base, current)
	cmd := &r.command
	cmd.Scope.Name, cmd.Format = r.release.Name, jsonFormat
	if mode == otherNamespace {
		cmd.Scope.Namespace = r.release.Namespace
	}
	switch {
	case mode >= otherName:
		r.counterpartWarnings(tb, route)
	case mode == removedSibling:
		r.deletedRelease(tb, route)
	default:
		r.blockedRelease(tb, route, mode)
	}
}

func (r *identityRun) historyOutput(value string) map[string]any {
	id := r.id()
	return configMapModel(id, id.Name, map[string]string{providerValue: value})
}

func (r *identityRun) counterpartWarnings(tb testing.TB, route comparisonInput) {
	tb.Helper()
	cmd, id := &r.command, r.id()
	parent := diff.Parent{NamedResource: id}
	before, after := r.historyOutput(r.app.Name), r.historyOutput(r.peer.Name)
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	warning := fmt.Sprintf("[%s] %s%s %s: values not used by the chart\n      %s",
		manifest.WarnStaleValues, currentSnapshot, id.Kind, id.NamespacedName(), r.value)
	report.Changes = append(report.Changes, documentChange(&parent, before, after))
	expected := &CLIProperty{Stderr: persistenceNotice(warning), Stdout: jsonOutput(tb, report)}
	r.invoke(cmd.diff(route, jsonFormat), expected)
	peer := r.owner(&r.peer)
	peer.Spec.Wait = !peer.Spec.Wait
	r.edit(path.Join(r.command.Entry, peer.Name+".yaml"), manifesttest.YAML(peer))
	r.invoke(cmd.diff(route, jsonFormat), expected)
	peer.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.value)
	r.edit(path.Join(r.command.Entry, peer.Name+".yaml"), manifesttest.YAML(peer))
	if cmd.Scope.Namespace == "" {
		input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: peer.Namespace, Name: r.value}
		expected.Stderr = persistenceNotice(warning, unrelatedInput(input, r.peer.identity()))
	}
	r.invoke(cmd.diff(route, jsonFormat), expected)
}

func (r *identityRun) deletedRelease(tb testing.TB, route comparisonInput) {
	tb.Helper()
	cmd, id := &r.command, r.id()
	parent := diff.Parent{NamedResource: id}
	before := r.historyOutput(r.app.Name)
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	other := testutil.HelmReleaseID(id.Namespace, r.source.Name)
	missing := path.Join(path.Dir(r.release.Spec.Chart.Spec.Chart), r.value)
	why := fmt.Sprintf("chart not found at %[1]s: stat %[1]s: file does not exist", missing)
	warning := fmt.Sprintf("[%s] %s%s %s: %s", manifest.WarnUnrelatedFailure, currentSnapshot,
		other.Kind, other.NamespacedName(), why)
	report.Changes = append(report.Changes, documentChange(&parent, before, nil))
	r.invoke(
		cmd.diff(route, jsonFormat),
		&CLIProperty{Stderr: persistenceNotice(warning), Stdout: jsonOutput(tb, report)},
	)
	cmd.Scope.Name = other.Name
	note := diff.Suppression{Parent: diff.Parent{NamedResource: other}, Side: sideCurrent, Count: 1, Reason: why}
	fatal := fmt.Sprintf("\n  ✗  %s%s  %s  %s\n", currentSnapshot, other.Kind, other.NamespacedName(), why)
	r.invoke(cmd.diff(route, jsonFormat), withheld(tb, fatal, "\n  ✗ 1 failed\n", note)).ProbeExits[1] = 1
}

func (r *identityRun) blockedRelease(tb testing.TB, route comparisonInput, mode uint64) {
	tb.Helper()
	cmd, id := r.command, r.id()
	parent := diff.Parent{NamedResource: id}
	before, after := r.historyOutput(r.app.Name), r.historyOutput(r.peer.Name)
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: r.app.Namespace, Name: r.value}
	failure := dependencyFailure{
		inputs:  []manifest.NamedResource{input},
		blocked: []string{r.app.identity().NamespacedName()},
	}
	if mode == ownedElsewhere {
		report.Changes = append(report.Changes, documentChange(&parent, before, after))
		r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
		r.invoke(cmd.build(), &CLIProperty{Format: cmd.Format, Documents: []map[string]any{after}})
		return
	}
	if mode != ownedBeforeMove {
		peer := cmd
		peer.Target, peer.Scope.Name = "ks", r.peer.Name
		r.invoke(peer.diff(route, jsonFormat), &CLIProperty{
			Stdout: jsonOutput(tb, report), Stderr: persistenceNotice(unrelatedInput(input, r.app.identity())),
		})
	}
	badSide := 1
	if mode == ownedBeforeMove {
		badSide = 0
	}
	for range 2 {
		side := []string{sideOrig, sideCurrent}[badSide]
		note := diff.Suppression{Parent: parent, Reason: unavailableReason(input), Count: 1, Side: sideCurrent}
		if badSide == 0 {
			note.Side = sideOrig
		}
		issue := failure.diagnostic(side + " snapshot: ")
		want := withheld(tb, issue, failure.summary(1), note)
		if mode == ownedBeforeMove {
			var left, right map[string]any
			if badSide == 0 {
				right = after
			} else {
				left = after
			}
			report.Changes = []diff.Change{documentChange(&parent, left, right)}
			want = report.rejected(tb, issue, failure.summary(1))
		}
		r.invoke(cmd.diff(route, jsonFormat), want)
		if badSide == 1 && mode == ownedHere {
			miss := selectionMiss(id.Kind, id.Name, false)
			miss.Stderr = failure.diagnostic("") + miss.Stderr + failure.summary(1)
			inv := r.invoke(cmd.build(), miss)
			inv.Argv = append(inv.Argv, route.flag)
		}
		cmd.root = baselineToken
		route.flag = "--path-orig=" + path.Join(repoToken, cmd.Entry)
		badSide = 1 - badSide
	}
}
