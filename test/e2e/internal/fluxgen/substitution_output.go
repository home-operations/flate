package fluxgen

import (
	"fmt"
	"path"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	ownerConflict = iota
	missingOriginal
	partialOwner
	orphanInput
	shallowPlain
	shallowMarker
	emittedImplicit
	emittedExplicit
	markerDelta
	plainDelta
	labelDelta
	publishedConfig
	advisoryData
	suppliedData
	// PublishedData differentiates selected members, retained output and omitted inputs.
	PublishedData
)

// GeneratePublishedData varies the scope and history of an offline data document.
func GeneratePublishedData(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % PublishedData
	m := substitutionGraph(seed)
	if m.Reader.Name > m.Publisher.Name {
		m.Reader, m.Publisher = m.Publisher, m.Reader
	}
	m.Publisher.Namespace = m.Reader.Namespace
	m.Child.Namespace = m.Child.Name
	cmd := cliChoice{Entry: m.Entry, Format: jsonFormat, Target: allTarget}
	r := newCLIRun(generatedRepository(seed, repositorySource(seed)), &m, &cmd)
	if mode >= advisoryData {
		m.projectedInput(tb, &r, mode == suppliedData)
		return r.plan, r.want
	}
	if mode == publishedConfig {
		m.configOutput(tb, &r)
		return r.plan, r.want
	}
	if mode >= markerDelta {
		m.outputEdit(tb, &r, mode)
		return r.plan, r.want
	}
	before, after := m.dataState(tb, mode, Base), m.dataState(tb, mode, Head)
	if mode == shallowPlain || mode == shallowMarker {
		m.shallowBuilds(&r, mode, &before, &after)
		return r.plan, r.want
	}
	route := directoryComparison(r.plan, m.Entry, before.files, after.files)
	switch mode {
	case ownerConflict:
		m.visibleData(&r, &after, route)
	case emittedExplicit, emittedImplicit:
		r.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: after.docs})
		if mode == emittedImplicit {
			r.command.Scope.Namespace = m.Reader.Namespace
			r.build(nil, manifest.KindConfigMap, &CLIProperty{Documents: after.docs[:1]})
			r.command.Scope.Namespace = ""
			r.build(nil, manifest.KindSecret, &CLIProperty{})
			m.comparePublication(tb, &r, mode, []*packageState{&before, &after})
		}
	case orphanInput:
		want := &CLIProperty{Documents: after.docs}
		r.build(nil, "", &CLIProperty{Documents: after.docs, Stderr: warningNotice(emptyScanMessage())})
		inv := r.build(nil, "", want)
		inv.Argv = append(inv.Argv, route.flag)
		r.build(nil, deploymentKind, &CLIProperty{Stderr: warningNotice(emptyScanMessage())})
	default:
		m.comparePublication(tb, &r, mode, []*packageState{&before, &after})
	}
	return r.plan, r.want
}

func (m *substitution) shallowBuilds(r *cliRun, mode uint64, before, after *packageState) {
	notice := warningNotice
	if mode == shallowMarker {
		notice = persistenceNotice
		r.command.cache = m.Reader.Name
	}
	r.plan.Schema.Case.ReuseCache = true
	route := r.snapshotRoutes(before.files, after.files, true)[1]
	scenario := &r.plan.Schema.Case
	scenario.Setup = append(scenario.Setup, testfixture.Operation{Shallow: headCommit})

	read := func(state *packageState) {
		r.build(
			&m.Reader,
			"",
			&CLIProperty{Documents: []map[string]any{state.resource}, Stderr: notice(m.conflict(state.resource, ""))},
		)
	}
	if mode == shallowMarker {
		file := path.Join(m.Reader.Path, m.Output+".yaml")
		r.edit(file, before.files[file])
		read(before)
		r.edit(file, after.files[file])
	}
	read(after)
	inv := r.build(&m.Reader, "", &CLIProperty{Documents: []map[string]any{after.resource}})
	inv.Argv = append(inv.Argv, route.flag)
}

func (m *substitution) conflict(doc map[string]any, prefix string) string {
	return producerConflict(manifest.DocIdentity(doc), prefix, m.Reader.identity(), m.Publisher.identity().String())
}

func producerConflict(
	id manifest.NamedResource,
	prefix string,
	reader manifest.NamedResource,
	publisher string,
) string {
	return fmt.Sprintf(
		"[%s] %s%s %s: conflicting producers; using %[5]s\n      %[6]s, %[5]s",
		manifest.WarnConflictingProducers,
		prefix,
		id.Kind,
		id.NamespacedName(),
		publisher,
		reader,
	)
}

func (m *substitution) dataState(tb testing.TB, mode uint64, side Side) packageState {
	tb.Helper()
	ns, file := m.Reader.Namespace, m.Output+".yaml"
	tag, value := m.Child.Name, m.Value
	if side == Head {
		if mode == shallowMarker {
			tag = m.Publisher.Name
		} else {
			value = m.Reader.Name
		}
	}
	if mode == emittedImplicit || mode == emittedExplicit {
		return m.emittedState(mode, value)
	}
	data := map[string]string{providerValue: value, substitutionKey: encryptedValue([]byte(tag), ns, m.Output)}
	cm := manifesttest.ConfigMap(m.Child.Namespace, m.Output, data)
	s := packageState{files: map[string]string{}}
	if mode == orphanInput {
		s.files[path.Join(m.Entry, file)] = manifesttest.YAML(opaqueDocument(cm, m.Value))
		s.files[path.Join(m.Entry, kustFile)] = manifesttest.Resources(file)
		s.docs = []map[string]any{modeledObject(cm)}
		return s
	}
	prefix := m.Reader.Name + "-"
	secret := &corev1.Secret{
		Name:       m.Child.Name,
		Namespace:  m.Child.Namespace,
		StringData: map[string]string{substitutionKey: data[substitutionKey]},
		Type:       corev1.SecretTypeOpaque,
	}
	k := nativeKustomization([]string{file})
	k.NamePrefix, k.Namespace = prefix, ns
	s.files[path.Join(m.Reader.Path, kustFile)] = manifesttest.YAML(k)
	s.files[path.Join(m.Reader.Path, file)] = manifesttest.Manifests(
		opaqueDocument(cm, m.Value),
		opaqueDocument(secret, m.Value),
	)
	cm.Namespace, cm.Name = ns, prefix+cm.Name
	secret.Namespace, secret.Name = ns, prefix+secret.Name
	s.resource = m.Reader.ownedDocument(tb, cm)
	s.docs = m.Reader.ownedDocuments(tb, cm, secret)
	var declarations []runtime.Object
	if mode != missingOriginal || side != Base {
		declarations = append(declarations, fluxKustomization(&m.Reader, manifest.BootstrapSourceID))
	} else {
		s.resource = nil
	}
	for _, peer := range []*Owner{&m.Publisher, &m.Child} {
		name := cm.Name
		if peer == &m.Child {
			name = m.Output
		}
		other := manifesttest.ConfigMap(
			peer.Namespace,
			name,
			map[string]string{
				providerValue:   peer.Name,
				substitutionKey: encryptedValue([]byte(peer.Name), peer.Namespace, name),
			},
		)
		child := fluxKustomization(peer, manifest.BootstrapSourceID)
		if mode == partialOwner && peer == &m.Publisher {
			other.Name = peer.Name
			other.Data[providerValue] = "${" + substitutionKey + "}"
			other.Data[m.Output] = value
			child.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: m.Reader.Name}}
		}
		declarations = append(declarations, child)
		s.files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(file)
		s.files[path.Join(peer.Path, file)] = manifesttest.YAML(opaqueDocument(other, m.Value))
		s.docs = append(s.docs, peer.ownedDocument(tb, other))
	}
	s.files[path.Join(m.Entry, file)] = manifesttest.Manifests(declarations...)
	return s
}

func (m *substitution) visibleData(r *cliRun, s *packageState, route comparisonInput) {
	docs := s.docs
	warning := warningNotice(m.conflict(s.resource, ""))
	r.build(&m.Reader, "", &CLIProperty{Documents: docs[:1], Stderr: warning})
	inv := r.build(&m.Reader, "", &CLIProperty{Documents: docs[:1]})
	inv.Argv = append(inv.Argv, route.flag)
	r.command.Skip.Argument = new("")
	r.build(&m.Reader, "", &CLIProperty{Documents: docs[:2], Stderr: warning})
	r.command.Skip.Argument = nil
	r.build(&m.Reader, manifest.KindSecret, &CLIProperty{Documents: docs[1:2], Stderr: warning})
	r.build(&m.Reader, deploymentKind, &CLIProperty{Stderr: warning})
	r.build(&m.Publisher, "", &CLIProperty{Documents: docs[2:3], Stderr: warning})
	r.build(&m.Child, "", &CLIProperty{Documents: docs[3:]})
	cmd := r.command
	cmd.Target, cmd.Format = "ks", cliNameKey
	cmd.Scope = cliScope{Name: m.Reader.Name, Namespace: m.Reader.Namespace}
	r.invoke(cmd.get(), &CLIProperty{Stdout: new(m.Reader.Name + "\n"), Stderr: warning})
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(m.Reader.identity()), Stderr: warning})
	cmd.Target = imagesTarget
	r.invoke(cmd.get(), &CLIProperty{Stdout: new(""), Stderr: warning})
}

func (m *substitution) comparePublication(tb testing.TB, r *cliRun, mode uint64, states []*packageState) {
	tb.Helper()
	parent := diff.Parent{NamedResource: m.Reader.identity(), Path: m.Reader.Path}
	cmd := r.command
	for i, base := range []string{baselineToken, repoToken} {
		if i != 0 {
			cmd.root = baselineToken
		}
		route := comparisonInput{flag: "--path-orig=" + path.Join(base, m.Entry)}
		delta := documentChange(&parent, states[i].resource, states[1-i].resource)
		report := diffReport{Changes: []diff.Change{delta}, Suppressed: []diff.Suppression{}}
		if mode == emittedImplicit {
			inv := r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
			inv.Argv = append(inv.Argv, "--strip-field=spec.resources")
			continue
		}
		if mode == partialOwner {
			id := m.Publisher.identity()
			reason := fmt.Sprintf("postBuild: variable not set (strict mode): %q", substitutionKey)
			report.Suppressed = append(report.Suppressed, failedSnapshots(id, reason))
			var failures strings.Builder
			for _, side := range []string{sideOrig, sideCurrent} {
				fmt.Fprintf(&failures, "\n  ✗  %s snapshot: %s  %s  %s\n", side, id.Kind, id.NamespacedName(), reason)
			}
			inv := r.invoke(
				cmd.diff(route, jsonFormat),
				&CLIProperty{
					Code:   1,
					Stdout: jsonOutput(tb, report),
					Stderr: failures.String() + warningNotice(
						suppressionMessage(&report.Suppressed[0]),
					) + "\n  ✗ 2 failed\n",
				},
			)
			inv.Argv = append(inv.Argv, strictSubstitutions)
			inv.ProbeExits = [2]int{1, 1}
			return
		}
		cmd.Target = "ks"
		cmd.Scope = cliScope{Name: m.Reader.Name, Namespace: m.Reader.Namespace}
		prefix := []string{currentSnapshot, origSnapshot}[i]
		r.invoke(
			cmd.diff(route, jsonFormat),
			&CLIProperty{Stdout: jsonOutput(tb, report), Stderr: warningNotice(m.conflict(states[1].resource, prefix))},
		)
	}
}

func (m *substitution) emittedState(mode uint64, value string) packageState {
	s := packageState{files: map[string]string{}}
	ns := ""
	owners := []*Owner{&m.Reader, &m.Child}
	if mode == emittedExplicit {
		ns = m.Child.Namespace
		owners = owners[:1]
	}
	for i, owner := range owners {
		file := owner.Name + ".yaml"
		if i > 0 {
			value = owner.Name
		}
		cm := manifesttest.ConfigMap(ns, m.Output, map[string]string{
			providerValue: value, substitutionKey: encryptedValue([]byte(m.Value), owner.Namespace, m.Output),
		})
		set := &fluxopv1.ResourceSet{Name: owner.Name, Namespace: owner.Namespace}
		set.Spec.Resources = setTemplates(opaqueDocument(cm, m.Value))
		s.files[path.Join(m.Entry, file)] = manifesttest.YAML(fluxKustomization(owner, manifest.BootstrapSourceID))
		s.files[path.Join(owner.Path, file)] = manifesttest.YAML(set)
		s.files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
		cm.Labels = ownerLabels(
			manifest.NamedResource{
				Group:     fluxopv1.GroupOwnerLabelResourceSet,
				Namespace: set.Namespace,
				Name:      set.Name,
			},
		)
		s.docs = append(s.docs, modeledObject(cm))
	}
	s.resource = s.docs[0]
	return s
}

func (m *substitution) outputEdit(tb testing.TB, r *cliRun, mode uint64) {
	tb.Helper()
	file := m.Output + ".yaml"
	label := m.Child.Name
	values := []string{m.Value, m.Child.Name}
	var snapshots, stripped [2]presentation
	for i, value := range values {
		marker := encryptedValue([]byte(value), m.Reader.Namespace, m.Output)

		object := &corev1.Secret{
			Name:       m.Output,
			Namespace:  m.Reader.Namespace,
			Type:       corev1.SecretTypeOpaque,
			StringData: map[string]string{substitutionKey: marker},
		}
		switch mode {
		case plainDelta:
			object.StringData[providerValue] = value
		case labelDelta:
			object.Labels = map[string]string{label: value}
		}
		snapshots[i].files = map[string]string{
			path.Join(m.Entry, file): manifesttest.YAML(
				fluxKustomization(&m.Reader, manifest.BootstrapSourceID),
			),
			path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
			path.Join(m.Reader.Path, file):     manifesttest.YAML(opaqueDocument(object, m.Value)),
		}
		snapshots[i].documents = []map[string]any{modeledObject(object)}
		object.Labels = nil
		stripped[i].documents = []map[string]any{modeledObject(object)}
	}
	route := directoryComparison(r.plan, m.Entry, snapshots[0].files, snapshots[1].files)
	cmd := r.command
	cmd.cache = m.Reader.Name
	r.plan.Schema.Case.ReuseCache = true
	invoke := func(format diff.Format, expected *string, extra ...string) {
		inv := r.invoke(cmd.diff(route, string(format)), &CLIProperty{Stdout: expected, Stderr: persistenceNotice()})
		inv.Argv = append(inv.Argv, "--"+skipKindsFlag, "")
		inv.Argv = append(inv.Argv, extra...)
	}
	for i := range snapshots {
		if i != 0 {
			cmd.root = baselineToken
			route.flag = "--path-orig=" + path.Join(repoToken, m.Entry)
		}
		invoke(diff.FormatHuman, snapshots[i].nativeReport(tb, diff.FormatHuman, &snapshots[1-i], false))
		if mode == labelDelta && i == 0 {
			invoke(
				diff.FormatHuman,
				stripped[i].nativeReport(tb, diff.FormatHuman, &stripped[1-i], false),
				"--strip-attr="+label,
			)
			invoke(diff.FormatBrief, snapshots[i].nativeReport(tb, diff.FormatBrief, &snapshots[1-i], false))
			cmd.Target = imagesTarget
			invoke("", new(""))
			cmd.Target = allTarget
		}
	}
}

func (m *substitution) configOutput(tb testing.TB, r *cliRun) {
	tb.Helper()
	id := m.Reader.identity()
	src := manifest.BootstrapSourceID
	src.Name, src.Namespace = m.Child.Name, id.Namespace
	file := m.Output + ".yaml"
	marker := encryptedValue([]byte(m.Value), id.Namespace, m.Output)
	cm := manifesttest.ConfigMap(m.Child.Namespace, m.Output, map[string]string{providerValue: marker})
	owner := fluxKustomization(&m.Reader, src)
	owner.Spec.SourceRef.Namespace = ""
	copyFiles(r.plan.Files, repository, map[string]string{
		file:                               manifesttest.YAML(owner),
		path.Join(m.Reader.Path, kustFile): manifesttest.Resources(file),
		path.Join(m.Reader.Path, file):     manifesttest.YAML(opaqueDocument(cm, m.Value)),
	})
	schema := &r.plan.Schema
	schema.Repositories[0].Remotes = nil
	schema.Repositories = append(schema.Repositories, testfixture.Repository{Name: baseline})
	schema.Case.Setup = []testfixture.Operation{{NoGit: baseline}}
	route := comparisonInput{flag: "--path-orig=" + baselineToken}
	cmd := cliChoice{Entry: ".", cache: m.Reader.Name}
	doc := m.Reader.ownedDocument(tb, cm)
	after := presentation{documents: []map[string]any{doc}}
	r.invoke(cmd.step(buildVerb, cmd.Scope), &CLIProperty{Stdout: new(documentStream(tb, after.documents))})
	build := cmd.step(buildVerb, cmd.Scope)
	build.Invoke.Argv = append(build.Invoke.Argv, "--"+onlyKindsFlag, deploymentKind)
	r.invoke(build, &CLIProperty{Stdout: new("")})
	cmd.Target = "ks"
	inventory := output.DocumentGroup{Documents: []map[string]any{m.Reader.inventory(src)}}
	r.invoke(cmd.step(getVerb, cmd.Scope), &CLIProperty{Stdout: inventoryOutput(tb, tableFormat, false, inventory)})
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(id)})
	cmd.Target = imagesTarget
	r.invoke(cmd.step(getVerb, cmd.Scope), &CLIProperty{Stdout: listedImages(tb, tableFormat, nil)})
	notice := persistenceNotice(emptyScanWarnings()[0])
	r.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: new(""), Stderr: notice})
	cmd.Target = ""
	parent := diff.Parent{NamedResource: id, Path: m.Reader.Path}
	report := diffReport{Changes: []diff.Change{documentChange(&parent, nil, doc)}, Suppressed: []diff.Suppression{}}
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report), Stderr: notice})
	empty := presentation{documents: []map[string]any{}}
	r.invoke(
		cmd.diff(route, string(diff.FormatBrief)),
		&CLIProperty{Stdout: empty.nativeReport(tb, diff.FormatBrief, &after, false), Stderr: notice},
	)
	cmd.Target = allTarget
	unavailable := &sourcev1.ExternalArtifact{Name: m.Publisher.Name, Namespace: id.Namespace}
	unavailable.Status.Artifact = &meta.Artifact{URL: localFileURL(m.Value)}
	extra := m.Value + ".yaml"
	r.edit(extra, manifesttest.YAML(unavailable))
	external := manifest.NamedResource{
		Kind:      manifest.KindExternalArtifact,
		Namespace: id.Namespace,
		Name:      unavailable.Name,
	}
	r.invoke(
		cmd.step(testVerb, cmd.Scope),
		&CLIProperty{Code: 1, Stdout: failedTests(external, "no generated content", id, src, external)},
	)
	r.editFiles(
		map[string]string{extra: manifesttest.YAML(unavailable), path.Join(m.Reader.Path, file): manifesttest.YAML(cm)},
		nil,
	)
	reason := missingEntryResource("./"+m.Reader.Path, file, false)
	r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: failedTests(id, reason, id, src)})
}

func (m *substitution) projectedInput(tb testing.TB, r *cliRun, supplied bool) {
	tb.Helper()
	owner := &m.Reader
	id := owner.identity()
	source := manifest.BootstrapSourceID
	ref := m.Ref
	if !supplied {
		ref.Kind = manifest.KindSecret
	}
	declaration := fluxKustomization(owner, source)
	declaration.Spec.PostBuild = manifesttest.SubstituteFrom(ref.Kind, ref.Name)
	file := m.Output + ".yaml"
	checkout := func(value string) map[string]string {
		payload := manifesttest.ConfigMap(id.Namespace, m.Output, map[string]string{providerValue: value})
		return map[string]string{
			path.Join(m.Entry, file):        manifesttest.YAML(declaration),
			path.Join(owner.Path, kustFile): manifesttest.Resources(file),
			path.Join(owner.Path, file):     manifesttest.YAML(payload),
		}
	}
	doc := func(suffix string) map[string]any {
		return configMapModel(id, m.Output, map[string]string{providerValue: m.Value + suffix})
	}
	cmd := r.command
	current := doc("")
	levels := []string{""}
	var comparison testfixture.Step
	delta := ""
	if supplied {
		expression := "${" + substitutionKey + "}"
		suffix := "-" + m.Publisher.Name
		route := directoryComparison(r.plan, m.Entry, checkout(expression+suffix), checkout(expression))
		m.decorateInput(r, file)
		cmd.cache = owner.Name
		delta = testutil.UnifiedResource(tb, owner.Path, doc(suffix), current)
		comparison = cmd.diff(route, diffVerb)
		comparison.Invoke.Argv = append(
			comparison.Invoke.Argv,
			"--"+skipKindsFlag,
			manifest.KindCustomResourceDefinition,
		)
	} else {
		copyFiles(r.plan.Files, repository, checkout(m.Value))
		levels = append(levels, "info", "warn", "error")
	}
	inventory := output.DocumentGroup{Documents: []map[string]any{owner.inventory(source)}}
	for _, level := range levels {
		invoke := func(step testfixture.Step, stdout *string) {
			want := &CLIProperty{Stdout: stdout}
			inv := step.Invoke
			if supplied {
				inv.Argv = append(inv.Argv, supplyFlag, path.Join(inputsToken, file), strictSubstitutions)
				want.Work = &PackageWork{Kustomizations: 1}
			} else {
				inv.Argv = append(inv.Argv, "--allow-missing-kinds", ref.Kind)
				if level != "" {
					inv.Argv = append(inv.Argv, "--log-level", level)
				}
				want.Stderr = warningNotice(substituteWarning(ref.Kind, ref.Name, ""))
				want.Debug = map[string]bool{"level=WARN": false}
			}
			r.invoke(step, want)
		}
		cmd.Target, cmd.Format = allTarget, yamlFormat
		docs := []map[string]any{current}
		if !supplied && level == "" {
			cmd.Format = jsonFormat
			invoke(cmd.build(), jsonOutput(tb, docs))
		} else {
			invoke(cmd.build(), new(documentStream(tb, docs)))
			cmd.Format = tableFormat
		}
		invoke(cmd.step(testVerb, cmd.Scope), passedTests(id))
		invoke(cmd.get(), inventoryOutput(tb, cmd.Format, true, inventory))
		if supplied {
			invoke(comparison, &delta)
		} else {
			cmd.Target = "ks"
			invoke(cmd.get(), inventoryOutput(tb, cmd.Format, false, inventory))
			cmd.Target = imagesTarget
			invoke(cmd.get(), listedImages(tb, cmd.Format, nil))
		}
	}
}

func (m *substitution) decorateInput(r *cliRun, file string) {
	id := m.Reader.identity()
	extra := m.Child.customObject(m.Child.Name)
	extra.SetNamespace(m.Child.Namespace)
	extra.Object["spec"] = map[string]any{providerValue: m.Publisher.Name}
	hidden := m.Child.identity()
	hidden.Kind = manifest.KindGitRepository
	r.plan.Schema.Inputs = inputsDir
	r.plan.Files[path.Join(inputsDir, file)] = manifesttest.Manifests(
		manifesttest.ConfigMap(id.Namespace, m.Ref.Name, map[string]string{substitutionKey: m.Value}),
		manifesttest.ConfigMap(id.Namespace, m.Output, map[string]string{providerValue: m.Child.Name}),
		fluxKustomization(&m.Reader, manifest.BootstrapSourceID),
		localGitRepository(hidden), fluxKustomization(&m.Child, hidden),
		m.Child.customDefinition(), extra,
	)
}
