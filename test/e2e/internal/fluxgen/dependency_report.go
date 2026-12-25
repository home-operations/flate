package fluxgen

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	missingOnBase uint64 = iota
	missingOnHead
	missingPublisher
	// DependencyReportLayouts distinguishes one unavailable snapshot from a blocked chart publisher on both sides.
	DependencyReportLayouts
)

// GenerateDependencyReport predicts which declarations survive a missing substitution input.
func GenerateDependencyReport(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	role := seed % DependencyReportLayouts
	r := newEntryScope(seed, role)
	r.command.cache, r.command.Target, r.command.Format = "", "", yamlFormat
	r.plan.Schema.Commits = nil
	if role == missingPublisher {
		r.blockedChartSource(tb, seed)
	} else {
		r.absentVariables(tb, role == missingOnBase)
	}
	return r.plan, r.want
}

type dependencyFailure struct {
	inputs        []manifest.NamedResource
	blocked       []string
	base, current []map[string]any
	report        diffReport
}

func (d *dependencyFailure) diagnostic(prefix string) string {
	var out strings.Builder
	out.WriteByte('\n')
	for _, id := range d.inputs {
		out.WriteString(missingInputRow(prefix, id, d.blocked...))
	}
	return out.String()
}

func (d *dependencyFailure) summary(sides int) string {
	return fmt.Sprintf("\n  ✗ %d failed · %d blocked\n", sides*len(d.inputs), sides*len(d.blocked))
}

func (d *dependencyFailure) compare(tb testing.TB, r *entryScope, route comparisonInput) {
	tb.Helper()
	notice := warningNotice
	if r.command.cache != "" {
		notice = persistenceNotice
	}
	for i, docs := range [2][]map[string]any{d.base, d.current} {
		if docs == nil {
			continue
		}
		cmd := r.command
		cmd.root = [2]string{baselineToken, repoToken}[i]
		want := &CLIProperty{
			Code:   1,
			Stdout: new(documentStream(tb, docs)),
			Stderr: d.diagnostic("") + notice() + d.summary(1),
		}
		r.invoke(cmd.build(), want)
		if d.report.Suppressed[0].Side == sideCurrent {
			changed := r.invoke(cmd.build(), want)
			changed.Argv = append(changed.Argv, route.flag)
		}
	}
	var exits [2]int
	var issues strings.Builder
	side := d.report.Suppressed[0].Side
	if side != sideCurrent {
		exits[0] = 1
		issues.WriteString(d.diagnostic("orig snapshot: "))
	}
	if side != sideOrig {
		exits[1] = 1
		issues.WriteString(d.diagnostic("current snapshot: "))
	}
	warnings := make([]string, len(d.report.Suppressed))
	for i := range d.report.Suppressed {
		warnings[i] = suppressionMessage(&d.report.Suppressed[i])
	}
	stderr := issues.String() + notice(warnings...) + d.summary(exits[0]+exits[1])
	want := &CLIProperty{Code: 1, Stdout: jsonOutput(tb, d.report), Stderr: stderr}
	r.invoke(r.command.diff(route, jsonFormat), want).ProbeExits = exits
}

func (r *entryScope) absentVariables(tb testing.TB, orig bool) {
	tb.Helper()
	parent, reader := &r.peer, &r.app
	parent.Path, parent.Namespace = r.command.Entry, reader.Namespace
	source := repositorySource(*r.plan.Schema.Source.Seed)
	source.Namespace = reader.Namespace
	git := localGitRepository(source)
	root, child := fluxKustomization(parent, source), fluxKustomization(reader, source)
	good := map[string]string{}
	inputNames := []string{parent.Name, r.value}
	slices.Sort(inputNames)
	refs := make([]manifest.NamedResource, len(inputNames))
	child.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: make([]kustomizev1.SubstituteReference, len(inputNames)),
	}
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: reader.identity(), Path: reader.Path},
		Side:   sideCurrent,
		Count:  1,
	}
	if orig {
		note.Side = sideOrig
	}
	report := diffReport{}
	expressions, values := make(map[string]string), make(map[string]string)
	for i, name := range inputNames {
		ref := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: name, Namespace: reader.Namespace}
		refs[i] = ref
		child.Spec.PostBuild.SubstituteFrom[i] = kustomizev1.SubstituteReference{Kind: ref.Kind, Name: name}
		key := strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		expressions[name], values[name] = "${"+key+"}", name
		obj := manifesttest.ConfigMap(ref.Namespace, name, map[string]string{key: name})
		good[path.Join(parent.Path, name+".yaml")] = manifesttest.Manifests(obj)
		var right map[string]any
		left := parent.ownedDocument(tb, obj)
		if orig {
			left, right = right, left
		}
		owner := diff.Parent{NamedResource: parent.identity(), Path: parent.Path}
		report.Changes = append(report.Changes, documentChange(&owner, left, right))
	}
	note.Reason = unavailableReason(refs...)
	report.Suppressed = []diff.Suppression{note}
	bad := map[string]string{
		path.Join(parent.Path, reader.Name+".yaml"): manifesttest.Manifests(git, root, child),
		path.Join(reader.Path, reader.Name+".yaml"): manifesttest.Manifests(
			manifesttest.ConfigMap(reader.Namespace, reader.Name, expressions),
		),
	}
	maps.Copy(good, bad)
	before, after := good, bad
	if orig {
		before, after = after, before
	}
	route := r.snapshotRoutes(before, after, true)[1]
	healthy := r.command
	healthy.Target, healthy.Scope.Name = "ks", reader.Name
	if !orig {
		healthy.root = baselineToken
	}
	expected := reader.ownedDocument(tb, manifesttest.ConfigMap(reader.Namespace, reader.Name, values))
	r.invoke(healthy.build(), &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{expected}))})
	failure := dependencyFailure{inputs: refs, blocked: []string{reader.identity().NamespacedName()}, report: report}
	if !orig {
		failure.current = parent.ownedDocuments(tb, git, root, child)
		slices.SortFunc(
			failure.current[1:],
			func(a, b map[string]any) int { return manifest.DocIdentity(a).Compare(manifest.DocIdentity(b)) },
		)
	}
	failure.compare(tb, r, route)
}

func (r *entryScope) blockedChartSource(tb testing.TB, seed uint64) {
	tb.Helper()
	app, peer := &r.app, &r.peer
	ns := app.Namespace
	peer.Namespace = ns
	inputs := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: ns, Name: r.value}
	source := repositorySource(seed)
	source.Namespace = ns
	publisher := fluxKustomization(app, source)
	publisher.Spec.PostBuild = manifesttest.SubstituteFrom(inputs.Kind, inputs.Name)
	rng := rand.New(rand.NewPCG(seed, seed)) //nolint:gosec // Reproducible chart identity.
	origin := chooseChart(rng, 1, app, peer)
	origin.Source.Namespace = ns
	origin.serveHTTP(tb, r.plan, ns)
	repository := &sourcev1.HelmRepository{
		Name:      origin.Source.Name,
		Namespace: ns,
		Spec:      sourcev1.HelmRepositorySpec{URL: origin.url(), Interval: metav1.Duration{Duration: time.Minute}},
	}
	nested := *app
	nested.Name = app.Name + "-" + peer.Name
	nested.Path = path.Join(app.Path, nested.Name)
	self := fluxKustomization(&nested, source)
	owners := []*Owner{peer, &nested}
	slices.SortFunc(owners, func(a, b *Owner) int { return a.identity().Compare(b.identity()) })
	base := map[string]string{
		path.Join(r.command.Entry, app.Name+".yaml"): manifesttest.Manifests(
			localGitRepository(source),
			publisher,
			fluxKustomization(peer, source),
		),
		path.Join(app.Path, origin.Source.Name, app.Name+".yaml"): manifesttest.Manifests(repository),
		path.Join(nested.Path, app.Name+".yaml"):                  manifesttest.Manifests(self),
	}
	head := maps.Clone(base)
	failure := dependencyFailure{inputs: []manifest.NamedResource{inputs}}
	releases := make([]string, 0, len(owners))
	for _, owner := range owners {
		id := testutil.HelmReleaseID(ns, owner.Name)
		releases = append(releases, id.Kind+" "+id.NamespacedName())
		hr := testutil.HelmRelease(id.Name, ns, origin.Name, origin.Source)
		hr.Spec.ReleaseName, hr.Spec.TargetNamespace = id.Name, owner.Name
		hr.Spec.Chart.Spec.Version = origin.Versions[origin.Selected]
		file := path.Join(owner.Path, id.Name+".yaml")
		render := func(files map[string]string, value string) map[string]any {
			hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
			files[file] = manifesttest.Manifests(hr)
			return owner.ownedDocument(tb, hr)
		}
		before, after := render(base, app.Name), render(head, peer.Name)
		failure.base = append(failure.base, before)
		failure.current = append(failure.current, after)
		if owner == &nested {
			declaration := nested.ownedDocument(tb, self)
			failure.base = append(failure.base, declaration)
			failure.current = append(failure.current, declaration)
		}
		parent := diff.Parent{NamedResource: owner.identity(), Path: owner.Path}
		failure.report.Changes = append(failure.report.Changes, documentChange(&parent, before, after))
		failure.report.Suppressed = append(failure.report.Suppressed, failedSnapshots(id,
			fmt.Sprintf(
				"dependencies failed: %s: dependencies failed: %s: dependencies failed: %s: declaration not emitted",
				id,
				origin.Source,
				app.identity(),
			)))
	}
	failure.report.Suppressed = append(
		failure.report.Suppressed,
		failedSnapshots(app.identity(), unavailableReason(inputs)),
	)

	// The source blocks each HelmRelease and its chart template. Both are identified by the release in diagnostics.
	failure.blocked = slices.Concat(
		releases,
		releases,
		[]string{origin.Source.NamespacedName(), app.identity().NamespacedName()},
	)
	r.command.Target = allTarget
	failure.compare(tb, r, r.snapshotRoutes(base, head, true)[1])
}
