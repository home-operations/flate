package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	reciprocalReads = iota
	downstreamReader
	reciprocalDependencies
	// SubstitutionCycles covers each distinct blocking and warning outcome.
	SubstitutionCycles
)

// GenerateSubstitutionCycle compares reciprocal producer reads with declared dependencies.
func GenerateSubstitutionCycle(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	m := substitutionGraph(seed)
	m.Publisher.Namespace, m.Child.Namespace = m.Reader.Namespace, m.Reader.Namespace
	if m.Publisher.Name < m.Reader.Name {
		m.Reader, m.Publisher = m.Publisher, m.Reader
	}
	kind := seed % SubstitutionCycles
	command := cliChoice{Entry: m.Entry, Target: allTarget, Format: jsonFormat, cache: m.Reader.Name}
	owners := []*Owner{&m.Reader, &m.Publisher}
	if kind == downstreamReader {
		owners = append(owners, &m.Child)
	}
	if kind == reciprocalDependencies {
		command.cache = ""
	}
	run := newCLIRun(generatedRepository(seed, repositorySource(seed)), owners, &command)

	want := CLIProperty{Code: 1}
	copyFiles(run.plan.Files, repository, m.cycleMembers(kind, owners, &want))
	a, b := m.Reader.identity(), m.Publisher.identity()
	cycle := fmt.Sprintf("dependency cycle detected: %s → %s → %s", a, b, a)
	var rows strings.Builder
	for i, id := range []manifest.NamedResource{a, b} {
		reason := cycle
		if kind != reciprocalDependencies {
			reason = "dependency cycle: blocked by " + owners[1-i].identity().String()
		}
		fmt.Fprintf(&rows, "\n  ✗  %s  %s  %s", id.Kind, id.NamespacedName(), reason)
		if kind == downstreamReader && i == 0 {
			fmt.Fprintf(&rows, "\n         blocks %s", m.Child.identity().NamespacedName())
		}
	}
	rows.WriteByte('\n')
	notice, summary := persistenceNotice(), "\n  ✗ 2 failed\n"
	workers := []string{"2", "8"}
	switch kind {
	case reciprocalDependencies:
		workers = workers[:1]
		notice = warningNotice(
			fmt.Sprintf("[%s] dependency cycle detected\n      %s", manifest.WarnDependencyCycle, cycle),
		)
		run.invoke(
			command.step(testVerb, cliScope{}),
			&CLIProperty{Code: 1, Stderr: notice, Stdout: new(rows.String() + "\n  ✗ 0 passed · 2 failed   <DUR>\n")},
		)
	case downstreamReader:
		summary = "\n  ✗ 2 failed · 1 blocked\n"
	default:
		workers = append(workers, "1")
	}
	want.Stderr = rows.String() + notice + summary
	for _, count := range workers {
		inv := run.build(nil, "", &want)
		inv.Argv[slices.Index(inv.Argv, concurrencyFlag)+1] = count
	}
	return run.plan, run.want
}

func (m *substitution) cycleMembers(kind uint64, owners []*Owner, want *CLIProperty) map[string]string {
	files := make(map[string]string)
	entries := make([]string, 0, len(owners))
	for i, owner := range owners {
		ks := fluxKustomization(owner, manifest.BootstrapSourceID)
		peer := owners[0]
		if i == 0 {
			peer = owners[1]
		}
		if kind == reciprocalDependencies || i == 2 {
			ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: peer.Name}}
		} else {
			ks.Spec.PostBuild = &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
				{Kind: m.Ref.Kind, Name: peer.Workload.Name},
			}}
		}
		file := owner.Name + ".yaml"
		files[path.Join(m.Entry, file)] = manifesttest.Manifests(ks)
		entries = append(entries, file)
		want.Documents = append(want.Documents, modeledObject(ks))
		input := manifesttest.ConfigMap("", owner.Workload.Name, map[string]string{substitutionKey: owner.Name})
		k := nativeKustomization([]string{file})
		k.Namespace = owner.Namespace
		files[path.Join(owner.Path, file)] = manifesttest.Manifests(input)
		files[path.Join(owner.Path, kustFile)] = manifesttest.YAML(k)
	}
	files[path.Join(m.Entry, kustFile)] = manifesttest.Resources(entries...)
	return files
}
