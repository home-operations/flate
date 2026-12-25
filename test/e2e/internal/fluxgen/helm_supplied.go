package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const allowChartInputs = "--allow-missing-kinds=" + manifest.KindSecret + "," + manifest.KindConfigMap

const (
	nestedOwner = iota
	directOwner
	reverseEdit
	addMissingValues
	removeMissingValues
	retainMissingValues
	changeInlineValues
	unavailableHead
	unavailableBase
	unavailablePeer
	removedChart
	// SuppliedChartLayouts includes reader, value and omission edits.
	SuppliedChartLayouts
)

// GenerateSuppliedChart checks that an edited chart value and an encrypted input
// reach the same release with or without an intermediate package owner.
func GenerateSuppliedChart(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	r.plan.Schema.Commits = nil
	r.peer.Namespace = system
	r.source = manifest.BootstrapSourceID
	ref := r.release.Spec.Chart.Spec.SourceRef
	ref.Kind, ref.Name, ref.Namespace = r.source.Kind, r.source.Name, r.source.Namespace
	mode := seed % SuppliedChartLayouts
	switch {
	case mode >= unavailableHead:
		r.chartAvailability(tb, mode)
	case mode >= addMissingValues:
		r.missingReleaseValues(tb, mode)
	default:
		r.readSuppliedValues(tb, mode)
	}
	return r.plan, r.want
}

func (r *releaseRun) readSuppliedValues(tb testing.TB, mode uint64) {
	tb.Helper()
	id := r.id()
	r.command.Format = jsonFormat
	r.command.Skip.Argument = new(manifest.KindSecret + "," + manifest.KindCustomResourceDefinition)
	input := helmv2.ValuesReference{
		Kind:       manifest.KindSecret,
		Name:       r.peer.Name,
		ValuesKey:  substitutionKey,
		TargetPath: providerValue + "." + id.Name + "." + substitutionKey,
	}
	r.release.Spec.ValuesFrom = []helmv2.ValuesReference{input}
	r.chart.Values = map[string]any{
		providerValue: map[string]map[string]string{id.Name: {substitutionKey: r.peer.Name}},
	}
	cm := manifesttest.ConfigMap(id.Namespace, r.chart.Name(), map[string]string{
		providerValue:   fmt.Sprintf("{{ index .Values.%s %q %q }}", providerValue, id.Name, substitutionKey),
		substitutionKey: "{{ .Values." + substitutionKey + " }}",
	})
	r.chart.Templates[0].Data = []byte(manifesttest.YAML(cm))
	nested, reverse := mode != directOwner, mode == reverseEdit
	comparison := writeComparison(r.plan, Committed, r.command.Entry, func(side Side) map[string]string {
		return r.suppliedSnapshot(nested, (side == Base) != reverse)
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*comparison.prepare}
	file := id.Name + ".yaml"
	r.plan.Schema.Inputs = inputsDir
	r.plan.Files[path.Join(inputsDir, file)] = dataDocuments(
		input.Kind,
		id.Namespace,
		map[string]map[string]string{input.Name: {input.ValuesKey: r.value}},
	)
	docs := func(state bool, value string) []map[string]any {
		release := r.release.DeepCopy()
		release.Spec.Values = manifesttest.JSON(map[string]bool{substitutionKey: state})
		release.Labels = ownerLabels(r.peer.identity())
		return []map[string]any{
			modeledObject(release),
			configMapModel(
				id,
				r.chart.Name(),
				map[string]string{providerValue: value, substitutionKey: strconv.FormatBool(state)},
			),
		}
	}
	supplied := func(inv *testfixture.Invocation) {
		inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, file))
	}
	want := &CLIProperty{Before: docs(!reverse, r.value), Documents: docs(reverse, r.value)}
	if mode == nestedOwner {
		supplied(r.build(nil, "", &CLIProperty{Documents: want.Documents[1:]}))
	}
	r.command.Target = allTarget
	compare := func(base comparisonInput, expected *CLIProperty) *testfixture.Invocation {
		inv := r.invoke(r.command.diff(base, jsonFormat), expected)
		r.command.Skip.apply(inv, skipKindsFlag)
		return inv
	}
	supplied(compare(comparison, want))
	if mode == nestedOwner {
		sides := []string{sideOrig, sideCurrent}
		warnings := make([]string, 0, len(sides))
		for _, side := range sides {
			warnings = append(
				warnings,
				fmt.Sprintf(
					"[%s] %s snapshot: %s %s: valuesFrom %s/%s/%s omitted from offline render: key %q is SOPS-encrypted and unreadable; supply a readable document",
					manifest.WarnOmittedValues,
					side,
					id.Kind,
					id.NamespacedName(),
					input.Kind,
					id.Namespace,
					input.Name,
					input.ValuesKey,
				),
			)
		}
		compare(
			comparison,
			&CLIProperty{
				Before:    docs(true, r.peer.Name),
				Documents: docs(false, r.peer.Name),
				Stderr:    persistenceNotice(warnings...),
			},
		)
		supplied(
			compare(
				comparisonInput{flag: baseFlag + "=@@commit:head@@"},
				&CLIProperty{Before: []map[string]any{}, Stderr: persistenceNotice(unchangedWarnings()...)},
			),
		)
	}
}

func (r *releaseRun) suppliedSnapshot(nested, enabled bool) map[string]string {
	release := r.release
	release.Spec.Values = manifesttest.JSON(map[string]bool{substitutionKey: enabled})
	file, secret := release.Name+".yaml", r.peer.Name+".yaml"
	parent := fluxKustomization(&r.peer, r.source)
	entry := r.command.Entry
	files := map[string]string{}
	if nested {
		root := Owner{Name: release.Name, Namespace: r.source.Namespace, Path: release.Name}
		files[path.Join(entry, file)] = manifesttest.YAML(fluxKustomization(&root, r.source))
		entry = root.Path
		files[path.Join(entry, kustFile)] = manifesttest.Resources(file)
	}
	files[path.Join(entry, file)] = manifesttest.YAML(parent)
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file, secret)
	files[path.Join(r.peer.Path, file)] = manifesttest.YAML(release)
	files[path.Join(r.peer.Path, secret)] = manifesttest.YAML(
		encryptedInput(release.Namespace, r.peer.Name, r.value, release.Name),
	)
	writeChart(files, release.Spec.Chart.Spec.Chart, r.chart)
	return files
}

func (r *releaseRun) omittedSnapshot(tb testing.TB, kind, value string, required bool) map[string]string {
	tb.Helper()
	id := r.id()
	name := r.value
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value, r.peer.Name: id.Name})
	r.release.Spec.ValuesFrom = nil
	if required {
		r.release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: kind, Name: name}}
	}
	files := r.files()
	decl, app := id.Name+".yaml", name+".yaml"
	resources := []string{decl, app}
	files[path.Join(r.command.Entry, app)] = manifesttest.YAML(fluxKustomization(&r.peer, r.source))
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(app)
	files[path.Join(r.peer.Path, app)] = manifesttest.YAML(manifesttest.ConfigMap(r.peer.Namespace, name, nil))
	if kind == manifest.KindSecret {
		producer := manifesttest.Document(
			&metav1.PartialObjectMetadata{
				APIVersion: "secrets.hashicorp.com/v1beta1",
				Kind:       "VaultStaticSecret",
				Name:       name,
				Namespace:  id.Namespace,
			},
		)
		assert.NoError(tb, unstructured.SetNestedField(producer, name, "spec", "destination", "name"))
		assert.NoError(tb, unstructured.SetNestedField(producer, true, "spec", "destination", "create"))
		file := r.peer.Name + ".yaml"
		files[path.Join(r.command.Entry, file)] = manifesttest.YAML(producer)
		resources = append(resources, file)
	}
	files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(resources...)
	return files
}

func (r *releaseRun) missingReleaseValues(tb testing.TB, mode uint64) {
	tb.Helper()
	id, cmd := r.id(), &r.command
	r.plan.Schema.Repositories[0] = fixtureRepository(r.source)
	r.plan.Schema.Case.Setup = nil
	r.chart.Templates[0].Data = []byte(
		manifesttest.YAML(manifesttest.ConfigMap(id.Namespace, r.chart.Name(), map[string]string{
			substitutionKey: fmt.Sprintf("{{ .Values.%s | default %q }}", substitutionKey, id.Name),
			providerValue:   valueExpression,
		})),
	)
	kind := manifest.KindConfigMap
	if mode == retainMissingValues || mode == changeInlineValues {
		kind = manifest.KindSecret
	}
	baseRef, currentRef := mode == removeMissingValues || mode == retainMissingValues, mode != removeMissingValues
	before := r.omittedSnapshot(tb, kind, r.value, baseRef)
	base := manifesttest.Document(r.release)
	value := r.value
	if mode == changeInlineValues {
		value = r.peer.Name
	}
	r.release.Spec.Interval.Duration += time.Minute
	after := r.omittedSnapshot(tb, kind, value, currentRef)
	route := directoryComparison(r.plan, cmd.Entry, before, after)
	stale := func(prefix string) string {
		return fmt.Sprintf(
			"[%s] %s%s %s: values not used by the chart\n      %s",
			manifest.WarnStaleValues,
			prefix,
			id.Kind,
			id.NamespacedName(),
			r.peer.Name,
		)
	}
	var rows []string
	for i, prefix := range []string{origSnapshot, currentSnapshot} {
		if []bool{baseRef, currentRef}[i] {
			rows = append(rows, requiredOmission(prefix, id, kind, r.value))
		}
		rows = append(rows, stale(prefix))
	}
	model := func(value string) map[string]any {
		return configMapModel(id, r.chart.Name(), map[string]string{substitutionKey: id.Name, providerValue: value})
	}
	want := CLIProperty{Stderr: persistenceNotice(rows...)}
	var docs [2]map[string]any
	if value != r.value {
		docs[0], docs[1] = model(r.value), model(value)
	}
	r.compareOmission(tb, route, docs, &want)
	if mode == addMissingValues {
		cmd.Scope.Name = id.Name
		r.compareOmission(tb, route, docs, &want)
		cmd.Scope.Name = r.peer.Name
		r.compareOmission(
			tb,
			route,
			docs,
			selectionMiss(id.Kind, r.peer.Name, true, stale(origSnapshot), stale(currentSnapshot)),
		)
		cmd.Scope = cliScope{Namespace: r.peer.Namespace}
		r.compareOmission(tb, route, docs, &CLIProperty{})
	} else if mode != changeInlineValues {
		return
	}
	cmd.Scope = cliScope{}
	cmd.Target = "ks"
	r.compareOmission(tb, route, [2]map[string]any{base, manifesttest.Document(r.release)}, &CLIProperty{})
}

func (r *releaseRun) compareOmission(tb testing.TB, route comparisonInput, docs [2]map[string]any, want *CLIProperty) {
	tb.Helper()
	info := diff.Parent{NamedResource: r.id()}
	if r.command.Target == "ks" {
		info = diff.Parent{Path: r.command.Entry}
	}
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	unified := ""
	if old, current := docs[0], docs[1]; old != nil {
		report.Changes = append(report.Changes, documentChange(&info, old, current))
		unified = testutil.UnifiedResource(tb, info.Path, old, current)
	}
	want.Stdout = &unified
	r.compareChart(tb, route, want, report)
}

func (r *releaseRun) compareChart(tb testing.TB, route comparisonInput, want *CLIProperty, report diffReport) {
	tb.Helper()
	for _, format := range []string{diffVerb, jsonFormat} {
		if want.Code == 0 {
			if format == jsonFormat {
				want.Stdout = jsonOutput(tb, report)
			}
		}
		inv := r.invoke(r.command.diff(route, format), want)
		if r.command.Target == "ks" {
			inv.ProbeUnlabelled = []manifest.NamedResource{r.id()}
		}
		inv.Argv = append(inv.Argv, allowChartInputs)
	}
}
