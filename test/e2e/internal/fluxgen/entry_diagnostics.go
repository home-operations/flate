package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) diagnosticEntry(tb testing.TB, role uint64) {
	tb.Helper()
	app, cmd := &r.app, &r.command
	cmd.Entry, cmd.Format = ".", jsonFormat
	app.Namespace = system
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	git := localGitRepository(source)
	owner := fluxKustomization(app, source)
	file := app.Name + ".yaml"
	missing := r.value + ".yaml"
	files := map[string]string{}
	if role == badBootstrapTemplate {
		set := operatorSetObject(r.peer.Name, system)
		function := strings.ReplaceAll(r.peer.Name, "-", "")
		set.Spec.ResourcesTemplate = manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, "<< "+function+" >>", nil))
		files[file] = manifesttest.Manifests(set, owner)
		copyFiles(r.plan.Files, repository, files)
		line := strings.Count(strings.Split(set.Spec.ResourcesTemplate, "<<")[0], "\n") + 1
		unresolved, _, _ := strings.Cut(app.Path, "/")
		reason := fmt.Sprintf(
			"kustomization path is not a directory: %[1]s: resolve %[1]s: stat %s: file does not exist",
			owner.Spec.Path,
			unresolved,
		)
		template := fmt.Sprintf(
			"spec.resourcesTemplate: parse template: template: resourceset:%d: function %q not defined",
			line,
			function,
		)
		row := fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n  ✗  %-*s  %s  %s\n\n  ✗ 0 passed · 2 failed   <DUR>\n",
			manifest.KindKustomization,
			app.identity().NamespacedName(),
			reason,
			len(manifest.KindKustomization),
			manifest.KindResourceSet,
			path.Join(system, set.Name),
			template,
		)
		r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: &row})
		return
	}
	var declaration runtime.Object = owner
	reason := missingEntryResource(owner.Spec.Path, missing, false)
	if role == absentChart {
		dir := path.Join(chartutil.ChartsDir, r.value)
		declaration = testutil.HelmRelease(app.Name, system, "./"+dir, source)
		reason = fmt.Sprintf("chart not found at %[1]s: stat %[1]s: file does not exist", dir)
	} else {
		files[path.Join(app.Path, kustFile)] = manifesttest.Resources(missing)
	}
	files[file] = manifesttest.Manifests(git, declaration)
	if role == sameRootFailure {
		copyFiles(r.plan.Files, repository, files)
		r.sameRootFailure(tb, reason)
		return
	}
	files[kustFile] = manifesttest.Resources(file)
	copyFiles(r.plan.Files, repository, files)
	docs := []map[string]any{modeledObject(git), modeledObject(declaration)}
	id := manifest.DocIdentity(docs[1])
	row := fmt.Sprintf("\n  ✗  %s  %s  %s\n", id.Kind, id.NamespacedName(), reason)
	r.build(
		nil,
		"",
		&CLIProperty{Code: 1, Stdout: jsonOutput(tb, docs), Stderr: row + persistenceNotice() + "\n  ✗ 1 failed\n"},
	)
}

func sameRootWarning(root, prefix string) string {
	return fmt.Sprintf(
		"[%s] %scurrent and base inputs resolve to the same root; ignoring the base input\n      %s",
		manifest.WarnPathConfig,
		prefix,
		root,
	)
}

func sameRootWarnings(root string, clusters ...string) []string {
	if len(clusters) == 0 {
		clusters = []string{""}
	}
	sides := [...]string{sideOrig, sideCurrent}
	warnings := make([]string, 0, len(clusters)*len(sides))
	for _, prefix := range clusters {
		if prefix != "" {
			prefix += ": "
		}
		for _, side := range sides {
			warnings = append(warnings, sameRootWarning(root, side+" snapshot: "+prefix))
		}
	}
	return warnings
}

func (r *entryScope) sameRootFailure(tb testing.TB, reason string) {
	tb.Helper()
	id := r.app.identity()
	note := failedSnapshots(id, reason)
	var rows strings.Builder
	for _, side := range []string{sideOrig, sideCurrent} {
		fmt.Fprintf(&rows, "\n  ✗  %s snapshot: %s  %s  %s\n", side, id.Kind, id.NamespacedName(), reason)
	}
	warnings := sameRootWarnings(repoToken)
	stderr := rows.String() + persistenceNotice(append(warnings, suppressionMessage(&note))...) + "\n  ✗ 2 failed\n"
	cmd := r.command
	route := comparisonInput{flag: "--path-orig=" + repoToken}
	for _, format := range []diff.Format{diff.FormatDiff, diff.FormatHTML, diff.FormatJSON} {
		body := new("")
		if format == diff.FormatJSON {
			body = jsonOutput(tb, diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{note}})
		}
		r.invoke(cmd.diff(route, string(format)), &CLIProperty{Stdout: body, Code: 1, Stderr: stderr}).ProbeExits = [2]int{
			1,
			1,
		}
	}
	cmd.Target = imagesTarget
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, []string{}), Code: 1, Stderr: stderr}).ProbeExits = [2]int{
		1,
		1,
	}
}

func (r *entryScope) credentialPolicy(tb testing.TB, key string) {
	tb.Helper()
	app, cmd := &r.app, &r.command
	app.Namespace = system
	cmd.Format = jsonFormat
	owner := fluxKustomization(app, manifest.BootstrapSourceID)
	source := repositorySource(*r.plan.Schema.Source.Seed)
	git := gitRepository(source, "https://"+r.value+".invalid/"+app.Name+".git", nil)
	git.Spec.Provider = sourcev1.GitProviderGitHub
	git.Spec.SecretRef = &meta.LocalObjectReference{Name: r.peer.Name}
	data := map[string]string{corev1.BasicAuthUsernameKey: r.value, corev1.BasicAuthPasswordKey: app.Name}
	data[key] = encryptedValue([]byte(data[key]), app.Namespace, r.peer.Name)
	secret := &corev1.Secret{Name: r.peer.Name, Namespace: app.Namespace, StringData: data}
	output := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: r.value})
	file := app.Name + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(cmd.Entry, file):    manifesttest.Manifests(owner, git),
		path.Join(app.Path, file):     manifesttest.Manifests(output, secret),
		path.Join(app.Path, kustFile): manifesttest.Resources(file),
	})
	issue := fmt.Sprintf(
		"secret %s key %q is SOPS-encrypted and unreadable; supply a readable document",
		path.Join(secret.Namespace, secret.Name),
		key,
	)
	body := jsonOutput(tb, app.ownedDocuments(tb, output))
	failure := fmt.Sprintf("\n  ✗  %s  %s  %s\n", source.Kind, source.NamespacedName(), issue)
	r.build(nil, "", &CLIProperty{Code: 1, Stdout: body, Stderr: failure + persistenceNotice() + "\n  ✗ 1 failed\n"})
	warning := fmt.Sprintf(
		"[%s] %s %s: %s",
		manifest.WarnSourceCredentialsUnavailable,
		source.Kind,
		source.NamespacedName(),
		issue,
	)
	allowSecret(r.build(nil, "", &CLIProperty{Stdout: body, Stderr: persistenceNotice(warning)}))
}

func (r *entryScope) auxiliaryInput(tb testing.TB, role uint64) {
	tb.Helper()
	if role == unavailableUsername || role == unavailablePassword {
		keys := [...]string{corev1.BasicAuthUsernameKey, corev1.BasicAuthPasswordKey}
		r.credentialPolicy(tb, keys[role-unavailableUsername])
		return
	}
	selected, other := &r.app, &r.peer
	other.Namespace = selected.Namespace + "-" + other.Name
	kinds := []string{manifest.KindConfigMap, manifest.KindSecret}
	if role == auxiliarySecret {
		kinds[0], kinds[1] = kinds[1], kinds[0]
	}
	location := path.Join(chartutil.ChartsDir, selected.Name)
	version := "1.0." + strconv.FormatUint(*r.plan.Schema.Source.Seed, 10)
	name := selected.Name + "-" + other.Name
	chart := configMapChart(name, selected.Namespace, version, map[string]string{providerValue: valueExpression})
	chart.Values = map[string]any{providerValue: other.Name}
	files := make(map[string]string)
	writeChart(files, location, chart)
	releases := make([]*helmv2.HelmRelease, len(kinds))
	paths := make([]string, 0, len(kinds))
	for i, owner := range []*Owner{selected, other} {
		id := manifest.NamedResource{Kind: kinds[i], Namespace: owner.Namespace, Name: r.value}
		hr := testutil.HelmRelease(owner.Name, owner.Namespace, "./"+location, manifest.BootstrapSourceID)
		hr.Spec.ReleaseName = owner.Name
		hr.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: id.Kind, Name: id.Name}}
		releases[i] = hr
		file := owner.Name + ".yaml"
		paths = append(paths, file)
		files[path.Join(r.command.Entry, file)] = manifesttest.Manifests(hr)
	}
	files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(paths...)
	copyFiles(r.plan.Files, repository, files)
	r.plan.Schema.Inputs = inputsDir
	file := r.value + ".yaml"
	values := manifesttest.YAML(map[string]string{providerValue: r.value})
	r.plan.Files[path.Join(inputsDir, file)] = dataDocuments(
		kinds[0],
		selected.Namespace,
		map[string]map[string]string{r.value: {"values.yaml": values}},
	)
	r.checkAuxiliary(tb, name, releases)
}

func (r *entryScope) checkAuxiliary(tb testing.TB, name string, releases []*helmv2.HelmRelease) {
	tb.Helper()
	inputs := make([]manifest.NamedResource, len(releases))
	declarations := make([]map[string]any, len(releases))
	for i, hr := range releases {
		ref := hr.Spec.ValuesFrom[0]
		inputs[i] = manifest.NamedResource{Kind: ref.Kind, Name: ref.Name, Namespace: hr.Namespace}
		declarations[i] = modeledObject(hr)
	}
	cmd := r.command
	cmd.Format, cmd.Target, cmd.Scope.Name = jsonFormat, "hr", releases[0].Name
	issue := func(i int) string {
		return "\n" + missingInputRow("", inputs[i], manifest.DocIdentity(declarations[i]).NamespacedName())
	}
	r.invoke(
		cmd.build(),
		&CLIProperty{
			Code:   1,
			Stdout: jsonOutput(tb, []string{}),
			Stderr: issue(0) + persistenceNotice() + blockedSummary,
		},
	)
	id := manifest.DocIdentity(declarations[0])
	for _, supplied := range []bool{false, true} {
		value := r.peer.Name
		args := []string{"--allow-missing-kinds", inputs[0].Kind}
		warning := fmt.Sprintf(
			"[%s] %s %s: required valuesFrom %s omitted from offline render",
			manifest.WarnOmittedValues,
			id.Kind,
			id.NamespacedName(),
			inputs[0],
		)
		if supplied {
			value, warning = r.value, ""
			args = []string{supplyFlag, path.Join(inputsToken, inputs[0].Name+".yaml")}
		}
		output := configMapModel(id, name, map[string]string{providerValue: value})
		invoke := func(step testfixture.Step, want *CLIProperty) {
			step.Invoke.Argv = append(step.Invoke.Argv, args...)
			r.invoke(step, want)
		}
		notice := persistenceNotice()
		if warning != "" {
			notice = persistenceNotice(warning)
		}
		command := cmd
		command.Only.Argument = new(manifest.KindConfigMap)
		for range 2 {
			invoke(command.build(), &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{output}), Stderr: notice})
			invoke(command.step(testVerb, command.Scope), &CLIProperty{Stdout: passedTests(id), Stderr: notice})
			command.Target, command.Scope = allTarget, cliScope{Namespace: id.Namespace}
		}
		command.Only, command.Scope = cliListOption{}, cliScope{}
		docs := append([]map[string]any{output}, declarations...)
		invoke(
			command.build(),
			&CLIProperty{Code: 1, Stdout: jsonOutput(tb, docs), Stderr: issue(1) + notice + blockedSummary},
		)
	}
}

func (r *entryScope) partialDiff(tb testing.TB, role uint64) {
	tb.Helper()
	cmd, app := &r.command, &r.app
	cmd.Entry, cmd.Target = ".", "ks"
	app.Namespace = system
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	owner := fluxKustomization(app, source)
	declaration := app.Name + ".yaml"
	member := r.peer.Name + ".yaml"
	base := map[string]string{
		kustFile:                      manifesttest.Resources(declaration),
		declaration:                   manifesttest.Manifests(owner),
		path.Join(app.Path, kustFile): manifesttest.Resources(member),
		path.Join(app.Path, member):   manifesttest.Manifests(manifesttest.ConfigMap(app.Namespace, app.Name, nil)),
	}
	if role == invalidSetting {
		r.invalidVariable(tb, owner, base)
		return
	}
	head := maps.Clone(base)
	if role == partialVariables {
		cmd.Target = allTarget
		failure := r.partialVariables(tb, base, head, owner)
		failure.compare(tb, r, directoryComparison(r.plan, cmd.Entry, base, head))
		return
	}
	missing := r.value + ".yaml"
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: app.identity(), Path: app.Path},
		Count:  1,
		Side:   sideCurrent,
		Reason: missingEntryResource(owner.Spec.Path, missing, false),
	}
	head[path.Join(app.Path, kustFile)] = manifesttest.Resources(missing)
	exits := [2]int{0, 1}
	if role == partialBase {
		base, head = head, base
		note.Side, exits = sideOrig, [2]int{1, 0}
	}
	route := directoryComparison(r.plan, cmd.Entry, base, head)
	row := fmt.Sprintf(
		"\n  ✗  %s snapshot: %s  %s  %s\n",
		note.Side,
		note.Parent.Kind,
		note.Parent.NamespacedName(),
		indentFailure(note.Reason),
	)
	want := withheld(tb, row, "\n  ✗ 1 failed\n", note)
	r.invoke(cmd.diff(route, jsonFormat), want).ProbeExits = exits
	want.Stdout = new("")
	r.invoke(cmd.diff(route, string(diff.FormatGitHub)), want).ProbeExits = exits
	if role == partialBase {
		route.flag = "--path-orig=" + repoToken
		want = &CLIProperty{
			Stderr: persistenceNotice(sameRootWarnings(repoToken)...),
			Stdout: jsonOutput(tb, diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}),
		}
		for _, target := range []string{"ks", "hr", allTarget} {
			cmd.Target = target
			r.invoke(cmd.diff(route, jsonFormat), want)
		}
	}
}

func (r *entryScope) partialVariables(
	tb testing.TB,
	base, head map[string]string,
	owner *kustomizev1.Kustomization,
) *dependencyFailure {
	tb.Helper()
	app, peer := &r.app, &r.peer
	target := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: r.value, Namespace: app.Namespace}
	before := modeledObject(owner)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom(target.Kind, target.Name)
	head[owner.Name+".yaml"] = manifesttest.Manifests(owner)
	f := &dependencyFailure{
		inputs:  []manifest.NamedResource{target},
		blocked: []string{app.identity().NamespacedName()},
	}
	f.report.Suppressed = []diff.Suppression{
		{
			Parent: diff.Parent{
				NamedResource: app.identity(),
				Path:          app.Path,
			},
			Count:  1,
			Side:   sideCurrent,
			Reason: unavailableReason(target),
		},
	}
	f.report.Changes = []diff.Change{documentChange(&diff.Parent{Path: r.command.Entry}, before, modeledObject(owner))}
	names := []string{app.Name, peer.Name, r.value}
	slices.Sort(names)
	parent := diff.Parent{NamedResource: peer.identity(), Path: peer.Path}
	sibling := peer.Name + ".yaml"
	for _, files := range []map[string]string{base, head} {
		files[kustFile] = manifesttest.Resources(app.Name+".yaml", sibling)
		files[sibling] = manifesttest.Manifests(fluxKustomization(peer, manifest.BootstrapSourceID))
	}
	for i, name := range names {
		publish := func(files map[string]string, value string) map[string]any {
			obj := manifesttest.ConfigMap(peer.Namespace, name, map[string]string{providerValue: value})
			files[path.Join(peer.Path, name+".yaml")] = manifesttest.Manifests(obj)
			return peer.ownedDocument(tb, obj)
		}
		var old, current map[string]any
		if i != 0 {
			old = publish(base, app.Name)
		}
		if i != len(names)-1 {
			current = publish(head, peer.Name)
		}
		f.report.Changes = append(f.report.Changes, documentChange(&parent, old, current))
	}
	return f
}

func (r *entryScope) releaseOwners(tb testing.TB, role uint64) {
	tb.Helper()
	parent, child := r.app, r.peer
	ns := parent.Namespace
	parent.Namespace, child.Namespace = system, system
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	r.command.Entry = "."
	owner := fluxKustomization(&parent, source)
	file := parent.Name + ".yaml"
	member := r.value + ".yaml"
	chartDir := path.Join(chartutil.ChartsDir, r.value)
	release := testutil.HelmRelease(r.value, ns, chartDir, source)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: parent.Name})
	template := manifesttest.ConfigMap(ns, "{{ .Release.Name }}", map[string]string{providerValue: valueExpression})
	chart := manifestChart(r.value, "1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10), template)
	base := map[string]string{
		kustFile:                         manifesttest.Resources(file),
		file:                             manifesttest.Manifests(localGitRepository(source), owner),
		path.Join(parent.Path, member):   manifesttest.YAML(release),
		path.Join(parent.Path, kustFile): manifesttest.Resources(member),
	}
	writeChart(base, chartDir, chart)
	sub := child.Name + ".yaml"
	if role == movingRelease {
		base[kustFile] = manifesttest.Resources(file, sub)
		base[sub] = manifesttest.Manifests(fluxKustomization(&child, source))
		base[path.Join(child.Path, kustFile)] = manifesttest.Resources()
	} else {
		base[path.Join(parent.Path, sub)] = manifesttest.Manifests(fluxKustomization(&child, source))
		base[path.Join(parent.Path, file)] = manifesttest.Manifests(manifesttest.ConfigMap(ns, parent.Name, nil))
		base[path.Join(parent.Path, kustFile)] = manifesttest.YAML(
			types.Kustomization{NamePrefix: parent.Name + "-", Resources: []string{file, member, sub}},
		)
		base[path.Join(child.Path, member)] = manifesttest.YAML(release)
		base[path.Join(child.Path, kustFile)] = manifesttest.YAML(
			types.Kustomization{NamePrefix: child.Name + "-", Resources: []string{member}},
		)
	}
	head := maps.Clone(base)
	id := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.OCIRepositoryKind,
		Namespace: system,
		Name:      r.value,
	}
	var delta [2]string
	var reason string
	if role == failedReleaseOwner {
		reason = missingEntryResource(owner.Spec.Path, sub+".missing", false)
		head[path.Join(parent.Path, kustFile)] = manifesttest.YAML(
			types.Kustomization{
				NamePrefix: parent.Name + "-",
				Resources:  []string{file, member, sub, sub + ".missing"},
			},
		)
	} else {
		unavailable := unavailableChart(id, child.Name)
		reason = fmt.Sprintf("source %s skipped: secret %s/%s not found", id, id.Namespace, child.Name)
		before := modeledObject(owner)
		owner.Spec.SourceRef = kustomizev1.CrossNamespaceSourceReference{Kind: id.Kind, Name: id.Name}
		head[file] = manifesttest.Manifests(localGitRepository(source), owner, unavailable)
		after, published := modeledObject(owner), modeledObject(unavailable)
		delta[0] = testutil.UnifiedResource(tb, ".", before, after)
		delta[0] += "\n" + testutil.UnifiedResource(tb, ".", nil, published)
		delta[1] = testutil.UnifiedResource(tb, ".", after, before)
		delta[1] += "\n" + testutil.UnifiedResource(tb, ".", published, nil)
	}
	if role == movingRelease {
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: child.Name})
		head[path.Join(child.Path, kustFile)] = manifesttest.Resources(member)
		head[path.Join(child.Path, member)] = manifesttest.YAML(release)
		delete(head, path.Join(parent.Path, member))
		producer := testutil.HelmReleaseID(ns, release.Name)
		output := func(value string) map[string]any {
			return configMapModel(producer, release.Name, map[string]string{providerValue: value})
		}
		delta[0] = strings.Join(
			[]string{
				testutil.UnifiedResource(tb, "", output(parent.Name), output(child.Name)),
				delta[0],
				testutil.UnifiedResource(tb, child.Path, nil, child.ownedDocument(tb, release)),
			},
			"\n",
		)
	}
	route := directoryComparison(r.plan, r.command.Entry, base, head)
	r.compareReleaseOwners(role, route, delta, reason)
}

func (r *entryScope) compareReleaseOwners(role uint64, route comparisonInput, delta [2]string, reason string) {
	sides := []string{sideCurrent, sideOrig}
	scopes := []string{"", r.app.Namespace}
	if role == movingRelease {
		sides, scopes = sides[:1], scopes[:1]
	}
	for i, side := range sides {
		cmd := r.command
		if side == sideOrig {
			cmd.root = baselineToken
			route.flag = "--path-orig=" + repoToken
		}
		for _, scope := range scopes {
			cmd.Scope.Namespace = scope
			want := r.releaseSuppression(role, side, scope, reason)
			if scope == "" {
				want.Stdout = &delta[i]
			}
			inv := r.invoke(cmd.diff(route, diffVerb), want)
			inv.Argv = append(inv.Argv, allowChartInputs)
			inv.ProbeExits[1-i] = want.Code
		}
	}
}

func (r *entryScope) releaseSuppression(role uint64, side, scope, reason string) *CLIProperty {
	app, peer := r.app, r.peer
	ns := app.Namespace
	app.Namespace, peer.Namespace = system, system
	publisher := app.identity()
	var warnings []string
	want := &CLIProperty{Stdout: new("")}
	if role == failedReleaseOwner {
		want.Code = 1
		want.Stderr = fmt.Sprintf(
			"\n  ✗  %s snapshot: %s  %s  %s\n",
			side,
			publisher.Kind,
			publisher.NamespacedName(),
			indentFailure(reason),
		)
	} else if scope == "" {
		source := manifest.NamedResource{Kind: sourcev1.OCIRepositoryKind, Namespace: system, Name: r.value}
		warnings = append(warnings, missingTransport(source, peer.Name, side))
	}
	owners := map[manifest.NamedResource]int{}
	if role != movingRelease {
		owners[testutil.HelmReleaseID(ns, app.Name+"-"+r.value)] = 1
		owners[testutil.HelmReleaseID(ns, peer.Name+"-"+r.value)] = 1
		peer.Name = app.Name + "-" + peer.Name
		owners[peer.identity()] = 1
		owners[publisher] = 3
		if scope != "" {
			owners[publisher]--
		}
	} else {
		owners[publisher] = 1
	}
	for _, owner := range slices.SortedFunc(maps.Keys(owners), manifest.NamedResource.Compare) {
		note := diff.Suppression{
			Parent: diff.Parent{NamedResource: owner},
			Side:   sideCurrent,
			Count:  owners[owner],
			Reason: reason,
		}
		if side == sideOrig {
			note.Side = sideOrig
		}
		warnings = append(warnings, suppressionMessage(&note))
	}
	want.Stderr += persistenceNotice(warnings...)
	if want.Code != 0 {
		want.Stderr += "\n  ✗ 1 failed\n"
	}
	return want
}

func (r *entryScope) entryDiagnostics(tb testing.TB, role uint64) {
	tb.Helper()
	switch role {
	case currentFilter, previousFilter, builderlessFilter:
		r.entryFilter(tb, role)
	case truncatedChartInput:
		r.optionalChartInput(tb)
	case unusedLink, currentLink, previousLink, linkedDirectory:
		r.compareLinks(tb, role)
	case ignoreLink:
		r.entryIgnore(tb)
	case failedReleaseOwner, skippedReleaseOwner, movingRelease:
		r.releaseOwners(tb, role)
	case partialCurrent, partialBase, partialVariables, invalidSetting:
		r.partialDiff(tb, role)
	case absentPackageMember, absentChart, sameRootFailure, badBootstrapTemplate:
		r.diagnosticEntry(tb, role)
	case auxiliaryConfigMap, auxiliarySecret, unavailableUsername, unavailablePassword:
		r.auxiliaryInput(tb, role)
	default:
		r.projectNamespace(tb, role)
	}
}
