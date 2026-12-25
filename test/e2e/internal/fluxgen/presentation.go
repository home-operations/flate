package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/gonvenience/bunt"
	"github.com/gonvenience/ytbx"
	"github.com/homeport/dyff/pkg/dyff"
	"github.com/opencontainers/go-digest"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/helm"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	bothProducers uint64 = iota
	kustomizeOnly
	helmOnly
	producerScopes
)

const (
	extraMember uint64 = iota
	suspendedBranch
	brokenBranch
	branchTransitions
)

const (
	presentationStyles = 8 * producerScopes
)

const (
	nestedImages = presentationStyles + 2*branchTransitions + iota
	ownerKindPolicy
	chartKindPolicy
	filteredOwner
	installOptions
	movedReport
	movedContent
	movedConflict
	movedReverse
	movedPartial
	movedClusters
	movedResourceSet
	// PresentationLayouts spans producer scopes, transitions and inventory operations.
	PresentationLayouts
)

type presentation struct {
	paired               bool
	cluster              string
	files                map[string]string
	documents, inventory []map[string]any
	producers            []manifest.NamedResource
	images               []string
	pod                  *corev1.Pod
	config               *corev1.ConfigMap
}

func (r *entryScope) outputTree(tb testing.TB, scope uint64, side Side) *presentation {
	tb.Helper()
	m := &presentation{files: make(map[string]string)}
	seed := *r.plan.Schema.Source.Seed
	source := repositorySource(seed)
	app, peer := &r.app, &r.peer
	location := "./" + path.Join(chartutil.ChartsDir, peer.Name)
	release := testutil.HelmRelease(app.Name, app.Namespace, location, source)
	version := fmt.Sprintf("1.%d.%d", len(app.Name), len(peer.Namespace))
	release.Spec.Chart.Spec.Version = version
	release.Spec.TargetNamespace, release.Spec.ReleaseName = peer.Namespace, peer.Name
	value := r.value
	if side == Head {
		value = peer.Namespace
	}
	value += " & <" + app.Name + ">"
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	m.files[path.Join(r.command.Entry, app.Name+".yaml")] = manifesttest.Manifests(app.declaration(source))
	m.files[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.Manifests(localGitRepository(source), release)
	writeChart(m.files, location, configMapChart(peer.Name, peer.Namespace, version, map[string]string{
		providerValue: valueExpression, capabilityKube: "{{ .Capabilities.KubeVersion.Version }}",
		capabilityAPI: "{{ .Capabilities.APIVersions.Has " + fmt.Sprintf("%q", app.Name+".invalid/v1") + " }}",
	}))
	if scope != helmOnly {
		m.producers = append(m.producers, app.identity())
		m.inventory = append(m.inventory, app.inventory(source))
	}
	r.outputWorkload(tb, m, value, scope != helmOnly)
	if scope != kustomizeOnly {
		id := testutil.HelmReleaseID(app.Namespace, app.Name)
		m.producers = append(m.producers, id)
		row := chartInventory(id, source, location, version)
		row["releaseName"], row["targetNamespace"] = peer.Name, peer.Namespace
		m.inventory = append(m.inventory, row)
		object := manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{
			providerValue: value, capabilityKube: "v" + helm.BundledKubeVersion(), capabilityAPI: "false",
		})
		object.Labels = ownerLabels(id)
		m.documents = append(m.documents, modeledObject(object))
	}
	if scope == bothProducers {
		m.producers = append(m.producers, source)
	}
	return m
}

func (r *entryScope) outputWorkload(tb testing.TB, m *presentation, value string, selected bool) {
	tb.Helper()
	a := &r.app
	m.images = []string{
		a.Workload.Image,
		r.peer.Workload.Image,
		a.Name,
		"example.test/" + a.Name + "@" + digest.FromString(r.value).String(),
	}
	pod := &corev1.Pod{Name: a.Name, Namespace: a.Namespace}
	pod.Spec.InitContainers = []corev1.Container{{Name: r.peer.Name, Image: m.images[1]}}
	for i, image := range m.images {
		if i != 1 {
			pod.Spec.Containers = append(
				pod.Spec.Containers,
				corev1.Container{Name: fmt.Sprintf("%s-%d", a.Name, i), Image: image},
			)
		}
	}
	cm := manifesttest.ConfigMap(a.Namespace, a.Name, map[string]string{providerValue: value})
	cm.Annotations = map[string]string{a.Name + ".example/change": value}
	m.config, m.pod = cm, pod
	file := a.Name + ".yaml"
	m.files[path.Join(a.Path, file)] = m.packageContents(a)
	m.files[path.Join(a.Path, kustFile)] = manifesttest.Resources(file)
	if selected {
		m.documents = a.ownedDocuments(tb, cm, pod)
	}
}

func (m *presentation) packageContents(a *Owner) string {
	return manifesttest.Manifests(m.config, m.pod, a.secret(), a.customDefinition())
}

func (r *entryScope) imageChanges(tb testing.TB, m *presentation, variant uint64) {
	tb.Helper()
	const removed = "--include-removed"
	cmd := r.command
	cmd.Target = imagesTarget
	old := m.images[0]
	image, _, _ := strings.Cut(old, ":")
	updated := image + ":" + r.value
	m.pod.Spec.Containers[0].Image = updated
	r.edit(path.Join(r.app.Path, r.app.Name+".yaml"), m.packageContents(&r.app))
	formats := [...]string{cliNameKey, yamlFormat, jsonFormat}
	n := uint64(len(formats))
	style := formats[variant%n]
	include, binding := variant >= n, fromArgument
	const includeModes = 2
	if variant >= includeModes*n {
		style = ""
		include = variant == includeModes*n
		binding = fromEnvironment
		if !include {
			binding = overrideEnvironment
		}
	}
	step := cmd.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, style)
	images := []string{updated}
	if include {
		images = append(images, old)
	}
	if include || binding != fromArgument {
		binding.set(step.Invoke, removed, strconv.FormatBool(include))
	}
	r.invoke(step, &CLIProperty{Stdout: listedImages(tb, style, images)})
}

func (r *entryScope) presentationCommand(scope, variant uint64) {
	cmd := &r.command
	if scope == bothProducers {
		cmd.Target = []string{"", allTarget}[variant&1]
		return
	}
	aliases := [...]string{"ks", "ks", "kustomization", "kustomizations"}
	if scope == helmOnly {
		aliases = [...]string{"hr", "hr", "helmrelease", "helmreleases"}
	}
	selected := variant % uint64(len(aliases))
	cmd.Target = aliases[selected]
	if selected != 0 {
		cmd.Scope.Name = r.app.Name
	}
}

func (r *entryScope) renderInventory(tb testing.TB, m *presentation, scope, variant uint64) {
	tb.Helper()
	cmd := r.command
	formats := [...]string{yamlFormat, jsonFormat}
	cmd.Format = formats[variant%uint64(len(formats))]
	body := jsonOutput(tb, m.documents)
	if cmd.Format == yamlFormat {
		body = new(documentStream(tb, m.documents))
	}
	r.invoke(cmd.build(), &CLIProperty{Stdout: body})
	getFormats := [...]string{tableFormat, yamlFormat, jsonFormat, cliNameKey}
	cmd.Format = getFormats[variant%uint64(len(getFormats))]
	r.invoke(
		cmd.get(),
		&CLIProperty{
			Stdout: inventoryOutput(
				tb,
				cmd.Format,
				scope == bothProducers,
				output.DocumentGroup{Documents: m.inventory},
			),
		},
	)
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(m.producers...)})
	if scope == bothProducers {
		cmd.Target = imagesTarget
		r.invoke(cmd.get(), &CLIProperty{Stdout: listedImages(tb, cmd.Format, slices.Clone(m.images))})
	}
}

func listedImages(tb testing.TB, format string, images []string) *string {
	tb.Helper()
	slices.Sort(images)
	switch format {
	case jsonFormat:
		return jsonOutput(tb, images)
	case yamlFormat:
		return new(manifesttest.YAML(images))
	case tableFormat:
		images = append([]string{"IMAGE"}, images...)
	}
	if len(images) == 0 {
		return new("")
	}
	return new(strings.Join(images, "\n") + "\n")
}

func (r *entryScope) outputChanges(before, after *presentation) []diff.Change {
	var changes []diff.Change
	for i, doc := range before.documents {
		id := manifest.DocIdentity(doc)
		if id.Kind != manifest.KindConfigMap {
			continue
		}
		parent := diff.Parent{NamedResource: r.app.identity(), Path: r.app.Path}
		if id.Name == r.peer.Name {
			parent = diff.Parent{NamedResource: testutil.HelmReleaseID(r.app.Namespace, r.app.Name)}
		}
		changes = append(changes, documentChange(&parent, doc, after.documents[i]))
	}
	slices.Reverse(changes)
	return changes
}

func (m *presentation) nativeReport(tb testing.TB, format diff.Format, after *presentation, color bool) *string {
	tb.Helper()
	input := func(name string, docs []map[string]any) ytbx.InputFile {
		nodes, err := ytbx.LoadYAMLDocuments([]byte(documentStream(tb, docs)))
		assert.NoError(tb, err)
		in := ytbx.InputFile{Location: name, Documents: nodes}
		if m.cluster != "" || m.paired {
			prefix := ""
			if m.cluster != "" {
				prefix = m.cluster + ": "
			}
			for _, doc := range docs {
				id := manifest.DocIdentity(doc)
				in.Names = append(
					in.Names,
					prefix+manifest.DocAPIVersion(doc)+"/"+id.Kind+"/"+id.NamespacedName(),
				)
			}
		}
		return in
	}
	// Flate compares by identity. A rename is a removal and an addition, not
	// a reordering of the documents that remain.
	report, err := dyff.CompareInputFiles(
		input("from", m.documents),
		input("to", after.documents),
		dyff.IgnoreOrderChanges(true),
		dyff.KubernetesEntityDetection(m.cluster == "" && !m.paired),
	)
	assert.NoError(tb, err)
	bunt.SetColorSettings(bunt.OFF, bunt.AUTO)
	if color {
		bunt.SetColorSettings(bunt.ON, bunt.OFF)
	}
	defer bunt.SetColorSettings(bunt.AUTO, bunt.AUTO)
	var out strings.Builder
	switch format {
	case diff.FormatHuman:
		const indent, contextLines, minorChange = 2, 4, 0.1
		err = (&dyff.HumanReport{Report: report, Indent: indent, OmitHeader: true, UseIndentLines: true, MultilineContextLines: contextLines, MinorChangeThreshold: minorChange}).WriteReport(
			&out,
		)
	case diff.FormatBrief:
		err = (&dyff.BriefReport{Report: report}).WriteReport(&out)
	case diff.FormatGitHub, diff.FormatGitea, diff.FormatGitLab:
		style := dyff.DiffSyntaxReport{
			Report:                report,
			OmitHeader:            true,
			NoTableStyle:          true,
			PathPrefix:            "@@",
			RootDescriptionPrefix: "=",
			ChangeTypePrefix:      "!",
		}
		if format == diff.FormatGitHub {
			style.RootDescriptionPrefix = "#"
		}
		if format == diff.FormatGitLab {
			style.PathPrefix, style.ChangeTypePrefix = "=", "#"
		}
		err = style.WriteReport(&out)
	case diff.FormatDiff, diff.FormatHTML, diff.FormatJSON:
		panic("not a native report")
	}
	assert.NoError(tb, err)
	return new(out.String())
}

func (r *entryScope) renderedDiff(tb testing.TB, format diff.Format, before, after *presentation) {
	tb.Helper()
	comparison := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	ksOnly := len(before.producers) == 1 && before.producers[0].Kind == manifest.KindKustomization
	if ksOnly {
		comparison = directoryComparison(r.plan, r.command.Entry, before.files, before.files)
	}
	changes := r.outputChanges(before, after)
	step := r.command.diff(comparison, string(format))
	want := &CLIProperty{Format: string(format)}
	switch format {
	case diff.FormatJSON:
		want.Stdout = jsonOutput(tb, diffReport{Changes: changes, Suppressed: []diff.Suppression{}})
	case diff.FormatDiff:
		hunks := make([]string, 0, len(changes))
		for i := range changes {
			row := &changes[i]
			index := slices.IndexFunc(
				before.documents,
				func(doc map[string]any) bool { return manifest.DocIdentity(doc).Name == row.Name },
			)
			hunks = append(
				hunks,
				testutil.UnifiedResource(tb, row.Parent.Path, before.documents[index], after.documents[index]),
			)
		}
		want.Stdout = new(strings.Join(hunks, "\n"))
	case diff.FormatHTML:
		want.HTML = []ChangeGroup{{Changes: changes}}
	case diff.FormatHuman, diff.FormatBrief, diff.FormatGitHub, diff.FormatGitea, diff.FormatGitLab:
		want.Stdout = before.nativeReport(tb, format, after, false)
	}
	r.invoke(step, want)
	if format != diff.FormatHuman {
		return
	}
	if ksOnly {
		r.invoke(r.command.diff(comparison, ""), want)
		colored := r.command.diff(comparison, string(format))
		colored.Invoke.Env = map[string]string{"CLICOLOR_FORCE": "1", "NO_COLOR": "", "COLORTERM": "", "TERM": "xterm"}
		r.invoke(colored, &CLIProperty{Stdout: before.nativeReport(tb, format, after, true)})
	} else if len(before.producers) > 1 {
		cmd := r.command
		for _, cmd.Target = range []string{"", allTarget} {
			r.invoke(cmd.diff(comparison, ""), want)
			r.invoke(cmd.step(buildVerb, cmd.Scope), &CLIProperty{Stdout: new(documentStream(tb, after.documents))})
			r.invoke(
				cmd.step(getVerb, cmd.Scope),
				&CLIProperty{
					Stdout: inventoryOutput(tb, tableFormat, true, output.DocumentGroup{Documents: after.inventory}),
				},
			)
			r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(after.producers...)})
		}
	}
}

func (r *entryScope) transition(tb testing.TB, variant uint64) {
	tb.Helper()
	healthy := r.outputTree(tb, bothProducers, Base)
	changed := maps.Clone(healthy.files)
	const directions = 2
	role, side := variant/directions, 1-variant%directions
	orig := side == 0
	a := &r.app
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: a.identity(), Path: a.Path},
		Side:   sideCurrent,
		Count:  len(healthy.documents) - 1,
	}
	if orig {
		note.Side = sideOrig
	}
	owner := a.declaration(repositorySource(*r.plan.Schema.Source.Seed))
	var member [directions]map[string]any
	switch role {
	case extraMember:
		obj := manifesttest.ConfigMap(a.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
		member[side] = a.ownedDocument(tb, obj)
		file := r.peer.Name + ".yaml"
		changed[path.Join(a.Path, file)] = manifesttest.Manifests(obj)
		changed[path.Join(a.Path, kustFile)] = manifesttest.Resources(a.Name+".yaml", file)
	case suspendedBranch:
		owner.Spec.Suspend = true
		note.Reason = "suspended on " + string(note.Side)
	case brokenBranch:
		owner.Spec.Path = "./" + r.value
		note.Reason = fmt.Sprintf(
			"kustomization path is not a directory: %[1]s: resolve %[1]s: stat %s: file does not exist",
			owner.Spec.Path,
			r.value,
		)
	}
	changed[path.Join(r.command.Entry, a.Name+".yaml")] = manifesttest.Manifests(owner)
	before, after := healthy.files, changed
	if orig {
		before, after = after, before
	}
	copyFiles(r.plan.Files, repository, before)
	r.editFiles(before, after)
	cmd := r.command
	cmd.Target, cmd.Scope.Name = "ks", a.Name
	comparison := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	want := CLIProperty{}
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	if role == extraMember {
		left, right := member[0], member[1]
		report.Changes = append(report.Changes, documentChange(&note.Parent, left, right))
		r.invoke(
			cmd.diff(comparison, string(diff.FormatDiff)),
			&CLIProperty{Stdout: new(testutil.UnifiedResource(tb, a.Path, left, right))},
		)
	} else {
		report.Suppressed = append(report.Suppressed, note)
		want.Stderr = warningNotice(suppressionMessage(&note))
	}
	if role == suspendedBranch {
		r.invoke(cmd.diff(comparison, string(diff.FormatHuman)), &CLIProperty{Stdout: new(""), Stderr: want.Stderr})
	}
	if role == brokenBranch {
		want.Code = 1
		issue := fmt.Sprintf("%s  %s  %s\n", note.Parent.Kind, note.Parent.NamespacedName(), note.Reason)
		want.Stderr = fmt.Sprintf("\n  ✗  %s snapshot: %s", note.Side, issue) + want.Stderr + "\n  ✗ 1 failed\n"
		if !orig {
			r.partialOutput(tb, healthy, issue)
		}
	}
	want.Stdout = jsonOutput(tb, report)
	r.invoke(cmd.diff(comparison, jsonFormat), &want).ProbeExits[side] = want.Code
}

func (r *entryScope) partialOutput(tb testing.TB, healthy *presentation, issue string) {
	tb.Helper()
	cmd := r.command
	cmd.Format = yamlFormat
	line := "\n  ✗  " + issue
	r.invoke(
		cmd.build(),
		&CLIProperty{
			Code:   1,
			Stdout: new(documentStream(tb, healthy.documents[len(healthy.documents)-1:])),
			Stderr: line + "\n  ✗ 1 failed\n",
		},
	)
	var text strings.Builder
	text.WriteString(line)
	for _, id := range healthy.producers[1:] {
		fmt.Fprintf(&text, "  ✓  %-*s  %s\n", len(manifest.KindKustomization), id.Kind, id.NamespacedName())
	}
	fmt.Fprintf(&text, "\n  ✗ %d passed · 1 failed   <DUR>\n", len(healthy.producers)-1)
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: new(text.String())})
}

// GeneratePresentation compares the same typed objects across command scopes and output encodings.
func GeneratePresentation(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	layout := seed % PresentationLayouts
	if layout == installOptions {
		r := newReleaseRun(seed)
		r.installation(tb)
		return r.plan, r.want
	}
	r := newEntryScope(seed, layout)
	if layout >= nestedImages {
		switch layout {
		case movedResourceSet:
			r.transferSet(tb)
		case movedReport, movedContent, movedConflict, movedReverse, movedPartial, movedClusters:
			r.transfer(tb, layout)
		case nestedImages:
			r.imageInventory(tb, seed)
		case filteredOwner:
			r.namedKindFilter(tb)
		case ownerKindPolicy, chartKindPolicy:
			r.kindPolicy(tb, layout == chartKindPolicy)
		}
		return r.plan, r.want
	}
	r.command.cache = ""
	if layout >= presentationStyles {
		r.transition(tb, layout-presentationStyles)
		return r.plan, r.want
	}
	scope, variant := layout%producerScopes, layout/producerScopes
	formats := diff.Formats()
	format := formats[variant%uint64(len(formats))]
	r.presentationCommand(scope, variant+seed/PresentationLayouts)
	before, after := r.outputTree(tb, scope, Base), r.outputTree(tb, scope, Head)
	copyFiles(r.plan.Files, repository, before.files)
	r.renderInventory(tb, before, scope, variant)
	comparison := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	empty := new("")
	if format == diff.FormatJSON {
		empty = jsonOutput(tb, diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}})
	}
	r.invoke(
		r.command.diff(comparison, string(format)),
		&CLIProperty{Stdout: empty, Stderr: warningNotice(unchangedWarnings()...)},
	)
	r.editFiles(before.files, after.files)
	r.renderedDiff(tb, format, before, after)
	switch scope {
	case bothProducers:
		r.imageChanges(tb, after, variant%uint64(len(formats)))
	case kustomizeOnly:
		cmd := r.command
		cmd.Scope.Name, cmd.Format = r.app.Name, yamlFormat
		step := cmd.build()
		step.Invoke.Argv = append(step.Invoke.Argv, comparison.flag)
		r.invoke(step, &CLIProperty{Stdout: new(documentStream(tb, after.documents))})
	}
	return r.plan, r.want
}
