package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	absentDefinition = iota
	explicitDefinition
	suppliedDefinition
	ownedDefinition
	repeatedDefinition
	configDependency
	secretDependency
	customDependency
	availableConfig
	runtimeDependency
	selectedAbsent
	selectedPresent
	selectedForeign
	definitionComparison
	// DefinitionLayouts distinguishes the origin, scope and group of a ResourceSet prerequisite.
	DefinitionLayouts
)

type admissionGraph struct {
	*entryScope

	sibling    *fluxopv1.ResourceSet
	mode       uint64
	gate       *fluxopv1.ResourceSet
	release    *helmv2.HelmRelease
	source     *sourcev1.OCIRepository
	definition *apix.CustomResourceDefinition
}

// GenerateDefinitionAdmission varies the origin, scope and type of a ResourceSet dependency.
func GenerateDefinitionAdmission(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % DefinitionLayouts
	r := newEntryScope(seed, mode)
	r.command.Format, r.command.cache = jsonFormat, ""
	r.peer.Namespace = r.app.Namespace
	crd := definitionFor(helmv2.GroupVersion.WithKind(helmv2.HelmReleaseKind))
	origin := ChartOrigin{
		Name: r.value,
		Source: manifest.NamedResource{
			Kind:      sourcev1.OCIRepositoryKind,
			Group:     sourcev1.GroupVersion.Group,
			Name:      r.peer.Name,
			Namespace: r.app.Namespace,
		},
	}
	g := &admissionGraph{
		entryScope: r,
		mode:       mode,
		definition: crd,
		gate:       operatorSetObject(r.peer.Name, r.app.Namespace),
	}
	g.release = testutil.HelmRelease(r.peer.Name, r.app.Namespace, "", origin.Source)
	g.release.Spec.ReleaseName, g.release.Spec.Suspend = g.release.Name, true
	g.source = &sourcev1.OCIRepository{
		Name:      origin.Source.Name,
		Namespace: origin.Source.Namespace,
		Spec: sourcev1.OCIRepositorySpec{
			URL: origin.url(), Suspend: true, Reference: &sourcev1.OCIRepositoryRef{SemVer: "*"},
		},
	}
	g.gate.Spec.DependsOn = []fluxopv1.Dependency{{Kind: crd.Kind, APIVersion: crd.APIVersion, Name: crd.Name}}
	if mode == definitionComparison {
		g.comparison(tb)
	} else {
		docs := g.packageInputs(tb)
		switch mode {
		case runtimeDependency:
			inv := g.invoke(g.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(g.app.identity())})
			inv.Argv = append(inv.Argv, "--allow-missing-kinds=")
		case selectedPresent:
			g.commands(tb, docs, false)
		case explicitDefinition, absentDefinition, suppliedDefinition, ownedDefinition, selectedAbsent:
			g.commands(tb, docs, false)
			g.commands(tb, docs, true)
		default:
			g.commands(tb, docs, true)
		}
	}
	if mode == absentDefinition {
		// Blocked sets must not attempt either child, even when both children would otherwise run.
		g.release.Spec.Suspend, g.source.Spec.Suspend = false, false
		g.release.Labels, g.source.Labels = nil, nil
		file := path.Join(g.app.Path, g.gate.Name+".yaml")
		g.edit(file, g.resources(g.value)[file])
		inv := g.invoke(g.command.step(testVerb, cliScope{}), &g.want[0])
		inv.Argv = append(inv.Argv, "--allow-missing-kinds=")
	}
	if mode == repeatedDefinition || mode == definitionComparison {
		// Deduplication and snapshot ordering must be independent of the worker count.
		for i, step := range g.plan.Schema.Case.Steps {
			inv := *step.Invoke
			inv.Argv = slices.Clone(inv.Argv)
			inv.Argv[slices.Index(inv.Argv, concurrencyFlag)+1] = "4"
			step.Invoke = &inv
			g.invoke(step, &g.want[i])
		}
	}
	return r.plan, r.want
}

func (g *admissionGraph) resources(value string) map[string]string {
	g.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	if g.mode == runtimeDependency {
		g.gate.Spec.Resources = setTemplates(manifesttest.ConfigMap(g.app.Namespace, g.value, nil))
	} else {
		g.gate.Spec.Resources = setTemplates(g.source, g.release)
	}
	file := g.gate.Name + ".yaml"
	return map[string]string{
		path.Join(g.command.Entry, g.app.Name+".yaml"): manifesttest.YAML(
			fluxKustomization(&g.app, manifest.BootstrapSourceID),
		),
		path.Join(g.app.Path, kustFile): manifesttest.Resources(file),
		path.Join(g.app.Path, file):     manifesttest.YAML(g.gate),
	}
}

func (g *admissionGraph) packageInputs(tb testing.TB) []map[string]any {
	tb.Helper()
	dep := &g.gate.Spec.DependsOn[0]
	var item runtime.Object
	switch g.mode {
	case runtimeDependency:
		rc := &nodev1.RuntimeClass{
			APIVersion: nodev1.SchemeGroupVersion.String(),
			Kind:       "RuntimeClass",
			Name:       g.value,
			Handler:    g.peer.Name,
		}
		dep.APIVersion, dep.Kind, dep.Name = rc.APIVersion, rc.Kind, rc.Name
		item = rc
	case configDependency, availableConfig:
		dep.APIVersion, dep.Kind = corev1.SchemeGroupVersion.String(), manifest.KindConfigMap
		if g.mode == availableConfig {
			item = manifesttest.ConfigMap(g.app.Namespace, dep.Name, nil)
		}
	case secretDependency:
		dep.APIVersion, dep.Kind = corev1.SchemeGroupVersion.String(), manifest.KindSecret
	case customDependency:
		dep.Kind = g.peer.customDefinition().Spec.Names.Kind
	case explicitDefinition:
		dep.Namespace = g.app.Namespace
	case selectedForeign:
		dep.APIVersion = g.app.customObject(g.value).GetAPIVersion()
		item = g.definition
	case ownedDefinition, selectedPresent:
		item = g.definition
	case repeatedDefinition:
		other := g.peer.customDefinition()
		g.gate.Spec.DependsOn = append(
			g.gate.Spec.DependsOn,
			*dep,
			fluxopv1.Dependency{Kind: other.Kind, APIVersion: other.APIVersion, Name: other.Name},
		)
	}
	files := g.resources(g.value)
	docs := []map[string]any{g.app.ownedDocument(tb, g.gate)}
	file := g.gate.Name + ".yaml"
	if item != nil {
		dependency := g.value + ".yaml"
		files[path.Join(g.app.Path, dependency)] = manifesttest.YAML(item)
		files[path.Join(g.app.Path, kustFile)] = manifesttest.Resources(file, dependency)
		docs = append(docs, g.app.ownedDocument(tb, item))
	}
	if g.mode == repeatedDefinition {
		g.sibling = g.gate.DeepCopy()
		g.sibling.Name += "-" + g.value
		docs = append(docs, g.app.ownedDocument(tb, g.sibling))
	}
	if g.mode >= selectedAbsent {
		g.sibling = operatorSetObject(g.value, g.value)
		custom := g.app.customObject(g.value)
		g.sibling.Spec.DependsOn = []fluxopv1.Dependency{
			{APIVersion: custom.GetAPIVersion(), Kind: custom.GetKind(), Name: custom.GetName()},
		}
		g.sibling.Spec.Resources = setTemplates(manifesttest.ConfigMap(g.sibling.Namespace, g.value, nil))
	}
	if g.sibling != nil {
		files[path.Join(g.app.Path, file)] = manifesttest.Manifests(g.gate, g.sibling)
	}
	copyFiles(g.plan.Files, repository, files)
	if g.mode == suppliedDefinition {
		g.plan.Schema.Inputs = inputsDir
		g.plan.Files[path.Join(inputsDir, file)] = manifesttest.YAML(g.definition)
	}
	return docs
}

func (g *admissionGraph) warning(prefix string, owner manifest.NamedResource) string {
	recipients := manifest.DocIdentity(modeledObject(g.gate)).String()
	if g.mode == repeatedDefinition {
		recipients += ", " + manifest.DocIdentity(modeledObject(g.sibling)).String()
	}
	return fmt.Sprintf(
		"[%s] %s%s %s: CRD %s absent from offline inputs; accepted for %s",
		manifest.WarnMissingCRD,
		prefix,
		owner.Kind,
		owner.NamespacedName(),
		owner,
		recipients,
	)
}

func (g *admissionGraph) commands(tb testing.TB, docs []map[string]any, allow bool) {
	tb.Helper()
	first := len(g.plan.Schema.Case.Steps)
	dep := g.gate.Spec.DependsOn[0]
	id := manifest.DocIdentity(modeledObject(g.definition))
	if dep.APIVersion != g.definition.APIVersion || dep.Kind != id.Kind {
		id.Kind, id.Namespace = dep.Kind, g.app.Namespace
	}
	var rows []string
	present := g.mode == ownedDefinition || g.mode == suppliedDefinition || g.mode == selectedPresent ||
		g.mode == availableConfig
	accepted := present || allow && id.Namespace == ""
	if accepted && !present {
		rows = append(rows, g.warning("", id))
		if g.mode == repeatedDefinition {
			rows = append(rows, g.warning("", manifest.DocIdentity(modeledObject(g.peer.customDefinition()))))
			slices.Sort(rows)
		}
	}
	notice := warningNotice(rows...)
	switch {
	case g.mode >= selectedAbsent:
		g.selection(tb, id, accepted, notice)
	case !accepted:
		report := fmt.Sprintf(
			"\n%s  ⊘  %-*s  %s  blocked by %s (not found)\n\n  ✗ 1 passed · 1 blocked   <DUR>\n",
			passedRows(g.app.identity()),
			len(manifest.KindKustomization),
			fluxopv1.ResourceSetKind,
			g.peer.identity().NamespacedName(),
			id.NamespacedName(),
		)
		g.invoke(g.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &report})
	default:
		g.ready(tb, docs, notice)
	}
	steps := g.plan.Schema.Case.Steps[first:]
	for _, step := range steps {
		inv := step.Invoke
		inv.Argv = append(inv.Argv, "--allow-missing-kinds=")
		if allow {
			inv.Argv = append(inv.Argv, "--allow-missing-kinds", g.definition.Kind)
		}
		if g.mode == suppliedDefinition {
			inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, g.gate.Name+".yaml"))
		}
	}
	if g.mode == absentDefinition {
		env := g.command.step(testVerb, cliScope{})
		env.Invoke.Env[optionKey("--allow-missing-kinds")] = g.definition.Kind
		if !allow {
			env.Invoke.Argv = append(env.Invoke.Argv, "--allow-missing-kinds=")
		}
		g.invoke(env, &g.want[first])
	}
}

func (g *admissionGraph) roster(tb testing.TB) *string {
	tb.Helper()
	id := testutil.HelmReleaseID(g.release.Namespace, g.release.Name)
	row := chartInventory(id, manifest.DocIdentity(modeledObject(g.source)), "", g.source.Spec.Reference.SemVer)
	row["suspend"], row["releaseName"] = true, g.release.Spec.ReleaseName
	return jsonOutput(tb, []map[string]any{row})
}

func (g *admissionGraph) ready(tb testing.TB, docs []map[string]any, notice string) {
	tb.Helper()
	cmd := g.command
	cmd.Target = "hr"
	report := fmt.Sprintf(
		"\n%s  ‒  %-*s  %s  suspended\n  ‒  %s  %s  suspended\n\n  ✓ 1 passed · 2 skipped   <DUR>\n",
		passedRows(g.app.identity()),
		len(manifest.KindKustomization),
		helmv2.HelmReleaseKind,
		g.peer.identity().NamespacedName(),
		sourcev1.OCIRepositoryKind,
		g.peer.identity().NamespacedName(),
	)
	g.invoke(g.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report, Stderr: notice})
	g.invoke(cmd.get(), &CLIProperty{Stdout: g.roster(tb), Stderr: notice})
	labels := g.childLabels()
	g.source.Labels, g.release.Labels = labels, labels
	all := slices.Concat(docs, []map[string]any{modeledObject(g.release), modeledObject(g.source)})
	sortDocuments(all)
	cmd.Target = allTarget
	if g.mode == repeatedDefinition {
		g.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, all), Stderr: notice})
		return
	}
	for _, skip := range []string{manifest.KindSecret + "," + g.definition.Kind, manifest.KindSecret} {
		cmd.Skip.Argument = &skip
		output := slices.DeleteFunc(
			slices.Clone(all),
			func(doc map[string]any) bool { return !cmd.prints(manifest.DocKind(doc)) },
		)
		g.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, output), Stderr: notice})
	}
}

func (g *admissionGraph) childLabels() map[string]string {
	name := g.gate.Name
	if g.mode == repeatedDefinition {
		name += "-" + g.value
	}
	return ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Name: name, Namespace: g.gate.Namespace},
	)
}

func (g *admissionGraph) selection(tb testing.TB, id manifest.NamedResource, accepted bool, notice string) {
	tb.Helper()
	cmd := g.command
	cmd.Target, cmd.Scope.Namespace = "hr", g.app.Namespace
	if !accepted {
		warning := fmt.Sprintf(
			"[%s] %s %s: not found; required by\n      %s",
			manifest.WarnUnrelatedFailure,
			id.Kind,
			id.NamespacedName(),
			manifest.DocIdentity(modeledObject(g.gate)),
		)
		g.invoke(cmd.get(), &CLIProperty{Stdout: jsonOutput(tb, []string{}), Stderr: warningNotice(warning)})
		return
	}
	want := &CLIProperty{Stdout: g.roster(tb), Stderr: notice}
	g.invoke(cmd.get(), want)
	cmd.Scope = cliScope{Name: g.release.Name}
	g.invoke(cmd.get(), want)
	dep := g.sibling.Spec.DependsOn[0]
	missing := manifest.NamedResource{Kind: dep.Kind, Namespace: g.sibling.Namespace, Name: dep.Name}
	reason := "\n" + missingInputRow(
		"",
		missing,
		manifest.DocIdentity(modeledObject(g.sibling)).NamespacedName(),
	) + notice + blockedSummary
	g.release.Labels = g.childLabels()
	g.build(
		nil,
		helmv2.HelmReleaseKind,
		&CLIProperty{Code: 1, Stdout: jsonOutput(tb, []map[string]any{modeledObject(g.release)}), Stderr: reason},
	)
}

func (g *admissionGraph) comparison(tb testing.TB) {
	tb.Helper()
	before := g.resources(g.app.Name)
	previous := g.app.ownedDocument(tb, g.gate)
	old := g.release.DeepCopy()
	after := g.resources(g.value)
	current := g.app.ownedDocument(tb, g.gate)
	route := directoryComparison(g.plan, g.command.Entry, before, after)
	parent := diff.Parent{NamedResource: g.app.identity(), Path: g.app.Path}
	gate := documentChange(&parent, previous, current)
	report := diffReport{Changes: []diff.Change{gate}, Suppressed: []diff.Suppression{}}
	dep := manifest.DocIdentity(modeledObject(g.definition))
	var failures strings.Builder
	sides := []string{sideOrig, sideCurrent}
	warnings := make([]string, 0, len(sides)+1)
	for _, side := range sides {
		prefix := side + " snapshot: "
		failures.WriteString("\n" + missingInputRow(prefix, dep, g.peer.identity().NamespacedName()))
		warnings = append(warnings, g.warning(prefix, dep))
	}
	failures.WriteString("\n  ✗ 2 failed · 2 blocked\n")
	denied := g.invoke(
		g.command.diff(route, jsonFormat),
		&CLIProperty{Code: 1, Stdout: jsonOutput(tb, report), Stderr: failures.String()},
	)
	denied.ProbeExits = [2]int{1, 1}
	old.Labels, g.release.Labels = g.childLabels(), g.childLabels()
	report.Changes = []diff.Change{documentChange(&parent, modeledObject(old), modeledObject(g.release)), gate}
	note := suspendedSnapshots(testutil.HelmReleaseID(g.release.Namespace, g.release.Name))
	report.Suppressed = []diff.Suppression{note}
	warnings = append(warnings, suppressionMessage(&note))
	accepted := g.invoke(
		g.command.diff(route, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report), Stderr: warningNotice(warnings...)},
	)
	accepted.Argv = append(accepted.Argv, "--allow-missing-kinds", g.definition.Kind)
}
