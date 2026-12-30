package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (m *presentation) addCluster(p *partition, single, present bool) {
	if single {
		if present {
			m.documents = append(m.documents, p.state.resource)
		} else {
			p.state.files[path.Join(p.app.Path, kustFile)] = manifesttest.Resources()
		}
	} else if m.cluster == "" {
		m.cluster, m.documents = p.root, p.state.docs
	}
	if m.files == nil {
		m.files = make(map[string]string)
	}
	maps.Copy(m.files, p.state.files)
}

func (p *partition) reportChange(tb testing.TB, next *partition, hunks *[]string) ChangeGroup {
	tb.Helper()
	parent := diff.Parent{NamedResource: p.app.identity(), Path: p.app.Path}
	sync := Owner{Name: p.source.Name, Namespace: p.source.Namespace, Path: p.root}
	root := diff.Parent{NamedResource: sync.identity(), Path: sync.Path}
	group := ChangeGroup{Cluster: p.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	if slices.Equal(p.images, next.images) {
		return group
	}
	owners := []diff.Parent{root, parent}
	for j := range owners {
		idx := len(p.state.docs) - len(owners) + j
		old, current := p.state.docs[idx], next.state.docs[idx]
		change := documentChange(&owners[j], old, current)
		group.Changes = append(group.Changes, change)
		label := p.root + ": " + change.Kind + " " + change.Namespace + "/" + change.Name + " (" + change.Parent.Path + ")"
		*hunks = append(*hunks, testutil.UnifiedChange(tb, label, manifesttest.YAML(old), manifesttest.YAML(current)))
	}
	return group
}

func (r *entryScope) clusterReport(tb testing.TB, layout uint64) {
	tb.Helper()
	roots := r.clusterRoots()
	var old, head presentation
	var groups []ChangeGroup
	var hunks []string
	nodes := make([]*partition, len(roots))
	single := layout >= partitionAdd && layout <= partitionReplacement
	pod := podAlone
	if layout == partitionSupply {
		pod = podSupplied
	}
	for i, root := range roots {
		a := r.podNode(tb, root, root+"-a", pod)
		b := a
		if i == 0 || layout == partitionBoth || layout == partitionSupply {
			b = r.podNode(tb, root, root+"-b", pod)
		}
		nodes[i] = b
		old.addCluster(a, single, i == 0 && layout != partitionAdd)
		head.addCluster(b, single, i == 0 && layout != partitionRemove)
		if !single {
			groups = append(groups, a.reportChange(tb, b, &hunks))
		}
	}
	route := directoryComparison(r.plan, r.command.Entry, old.files, head.files)
	summary := partitionSummary(nodes)
	styles := diff.Formats()
	switch {
	case layout == partitionSupply:
		r.clusterSupply(route, nodes, hunks)
		return
	case layout == partitionBoth:
		styles = []diff.Format{diff.FormatHTML}
	case single:
		r.command.Target, r.command.Scope.Name = "ks", nodes[0].app.Name
		styles = []diff.Format{
			diff.FormatHuman,
			diff.FormatBrief,
			diff.FormatGitHub,
			diff.FormatGitLab,
			diff.FormatGitea,
		}
	}
	for _, style := range styles {
		step := r.command.diff(route, string(style))
		want := &CLIProperty{Stderr: persistenceNotice() + summary}
		if single {
			step.Invoke.Argv = append(step.Invoke.Argv, "--"+skipKindsFlag, manifest.KindKustomization)
		}
		switch style {
		case diff.FormatHTML:
			want.HTML = groups
		case diff.FormatJSON:
			want.Stdout = jsonOutput(tb, groups)
		case diff.FormatDiff:
			want.Stdout = new(strings.Join(hunks, "\n"))
		case diff.FormatHuman, diff.FormatBrief, diff.FormatGitHub, diff.FormatGitLab, diff.FormatGitea:
			want.Stdout = old.nativeReport(tb, style, &head, false)
		}
		r.invoke(step, want)
		if layout == partitionReport && style != diff.FormatJSON {
			notice := persistenceNotice(sameRootWarnings(repoToken, roots...)...) + summary
			r.invoke(
				r.command.diff(comparisonInput{flag: "--path-orig=" + repoToken}, string(style)),
				&CLIProperty{Stdout: new(""), Stderr: notice},
			)
		}
	}
}

func (r *entryScope) clusterSupply(route comparisonInput, nodes []*partition, hunks []string) {
	file := r.peer.Name + ".yaml"
	input := path.Join(inputsToken, file)
	config := manifesttest.ConfigMap(system, r.peer.Name, map[string]string{substitutionKey: r.value})
	r.plan.Schema.Inputs = inputsDir
	r.plan.Files[path.Join(inputsDir, file)] = manifesttest.Manifests(config)
	collision := fmt.Sprintf(
		"%s/%s/%s: %s (%s)",
		manifest.KindConfigMap,
		config.Namespace,
		config.Name,
		substitutionKey,
		input,
	)

	category, detail, _ := strings.Cut(precedenceWarning([]string{collision}), " ")
	warnings := make([]string, len(nodes))
	for i, node := range nodes {
		warnings[i] = category + " " + node.root + ": " + detail
	}
	step := r.command.diff(route, diffVerb)
	step.Invoke.Argv = append(step.Invoke.Argv, supplyFlag, input)
	r.invoke(
		step,
		&CLIProperty{
			Stdout: new(strings.Join(hunks, "\n")),
			Stderr: persistenceNotice(warnings...) + partitionSummary(nodes),
		},
	)
}
