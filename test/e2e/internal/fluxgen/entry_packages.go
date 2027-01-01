package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/kustomize/api/konfig"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type entryScope struct {
	cliRun

	app, peer Owner
	allOwners []Owner
	value     string
}

func missingEntryResource(dir, name string, untracked bool) string {
	target := path.Join(dir, name)
	missing := fmt.Sprintf("stat %s: file does not exist", target)
	if untracked {
		missing = fmt.Sprintf("lstat %s: %s", target, missing)
	}
	cause := fmt.Sprintf("resolve %s: %s", target, missing)
	return fmt.Sprintf(
		"kustomize build %s: accumulating resources: accumulation err='accumulating resources from '%s': %s': must build at directory: not a valid directory: %s",
		dir,
		name,
		cause,
		cause,
	)
}

func (r *entryScope) classify(role uint64) {
	cmd := &r.command
	cmd.Entry, cmd.Format = ".", yamlFormat
	files := r.plan.Files
	app := &r.app
	if role == plainDirectory {
		ks := manifesttest.Kustomization(app.Namespace, app.Name, "./"+app.Path)
		ks.Spec.Suspend = true
		files[path.Join(repository, app.Name+".yaml")] = manifesttest.YAML(ks)
		r.suspendedRow("ks", app.inventory(manifest.NamedResource{Namespace: app.Namespace}))
		return
	}
	names := konfig.RecognizedKustomizationFileNames()
	file := app.Name + ".yaml"
	cm := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: r.value})
	files[path.Join(repository, file)] = manifesttest.YAML(cm)
	k := &types.Kustomization{Resources: []string{file}, NameSuffix: "-" + r.peer.Name}
	recipe := path.Join(repository, kustFile)
	want := &CLIProperty{Stderr: persistenceNotice(emptyScanMessage())}
	var reason string
	switch role {
	case malformedRecipe:
		body, _, _ := strings.Cut(string(manifesttest.JSON(k).Raw), "[")
		files[recipe] = body + "["
		reason = "flux kustomize generator: error converting YAML to JSON: yaml: line 1: did not find expected node content"
	case repeatedRecipe:
		files[recipe] = manifesttest.YAML(k)
		files[path.Join(repository, names[1])] = files[recipe]
		reason = "kustomize build .: Found multiple kustomization files under: " + repoToken
	case missingRecipe:
		missing := r.peer.Name + ".yaml"
		files[recipe] = manifesttest.Resources(missing)
		want.Debug = map[string]bool{"orchestrator: entry failed": true, "cli: invocation failed": true}
		reason = missingEntryResource(".", missing, false)
	case componentRecipe:
		missing := r.peer.Name + ".yaml"
		files[recipe] = manifesttest.YAML(&types.Kustomization{
			APIVersion: types.ComponentVersion, Kind: types.ComponentKind, Resources: []string{missing},
		})
		reason = missingEntryResource(".", missing, false)
	default:
		files[path.Join(repository, names[role-longRecipe])] = manifesttest.YAML(k)
		cm.Name += k.NameSuffix
		want.Documents = []map[string]any{modeledObject(cm)}
	}
	if reason != "" {
		want.Code, want.Stdout = 1, new("")
		want.Stderr = "\n" + failedEntry(".", reason) + want.Stderr + "\n  ✗ 1 failed\n"
	}
	r.build(nil, "", want)
}

func (r *entryScope) transform(tb testing.TB, source manifest.NamedResource, chart bool) {
	tb.Helper()
	app := &r.app
	ks := fluxKustomization(app, source)
	files := r.plan.Files
	base := path.Join(repository, app.Path)
	file := app.Name + ".yaml"
	k := nativeKustomization(nil)
	r.command.cache, r.command.Format = "", yamlFormat
	want := &CLIProperty{}
	if chart {
		h := types.HelmChart{Name: app.Name, ReleaseName: r.peer.Name}
		k.HelmCharts = []types.HelmChart{h}
		version := fmt.Sprintf("1.0.%d", *r.plan.Schema.Source.Seed)
		local := valueChart(h.Name, app.Namespace, version, false)
		local.Values = map[string]any{providerValue: r.value}
		writeChart(files, path.Join(base, types.HelmDefaultHome, h.Name), local)
		reason := fmt.Sprintf(
			"kustomize build %s: trouble configuring builtin HelmChartInflationGenerator with config: `\n%s`: must specify --enable-helm",
			ks.Spec.Path,
			manifesttest.YAML(h),
		)
		want.Code, want.Stdout = 1, new("")
		want.Stderr = fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n\n  ✗ 1 failed\n",
			manifest.KindKustomization,
			app.identity().NamespacedName(),
			indentFailure(reason),
		)
	} else {
		name, _, _ := strings.Cut(app.Workload.Image, ":")
		image := fluxpatch.Image{Name: name, NewName: r.value + ".invalid/" + app.Name, NewTag: r.value}
		ks.Spec.Images = []fluxpatch.Image{image}
		obj := deployment(app.Workload, "", r.value)
		files[path.Join(base, file)] = manifesttest.YAML(obj)
		k.Resources = []string{file}
		obj.Spec.Template.Spec.Containers[0].Image = image.NewName + ":" + image.NewTag
		want.Documents = []map[string]any{app.ownedDocument(tb, obj)}
	}
	files[path.Join(repository, r.command.Entry, file)] = manifesttest.YAML(ks)
	files[path.Join(base, kustFile)] = manifesttest.YAML(k)
	r.build(app, "", want)
}

func (r *entryScope) packages(tb testing.TB, conflict bool) {
	tb.Helper()
	dir := r.command.Entry
	names := []string{r.app.Name, r.peer.Name}
	slices.Sort(names)
	r.command.Format = yamlFormat
	files := r.plan.Files
	files[path.Join(repository, dir, r.value+".yaml")] = manifesttest.YAML(map[string]string{providerValue: r.value})
	if conflict {
		r.command.Entry = "."
		dir = "."
		files[path.Join(repository, kustFile)] = manifesttest.Resources(names...)
		reason := indentFailure(r.collision(repoToken, ".", names))
		message := "\n" + failedEntry(dir, reason) + persistenceNotice(emptyScanMessage()) + "\n  ✗ 1 failed\n"
		r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(""), Stderr: message})
	}
	for _, name := range names {
		r.command.Entry = path.Join(dir, name)
		root := path.Join(repository, r.command.Entry)
		file := r.value + ".yaml"
		k := nativeKustomization([]string{file})
		var doc map[string]any
		if conflict {
			cm := manifesttest.ConfigMap(r.app.Namespace, r.value, map[string]string{providerValue: name})
			files[path.Join(root, file)] = manifesttest.YAML(cm)
			doc = modeledObject(cm)
		} else {
			role := &rbacv1.ClusterRole{Name: r.value, Rules: []rbacv1.PolicyRule{}}
			files[path.Join(root, file)] = manifesttest.YAML(role)
			k.NamePrefix = name + "-"
			role.Name = k.NamePrefix + role.Name
			doc = modeledObject(role)
		}
		files[path.Join(root, kustFile)] = manifesttest.YAML(k)
		r.build(
			nil,
			"",
			&CLIProperty{
				Stdout: new(cliModelYAML(tb, []map[string]any{doc})),
				Stderr: persistenceNotice(emptyScanMessage()),
			},
		)
	}
}

func (r *entryScope) rootEdit(tb testing.TB) {
	tb.Helper()
	cmd := &r.command
	r.plan.Schema.Case.Directory = repoToken
	cmd.Entry, cmd.root, cmd.Target, cmd.Format = ".", ".", "", jsonFormat
	file := r.app.Name + ".yaml"
	oldDoc := manifesttest.ConfigMap("", r.app.Name, map[string]string{providerValue: r.peer.Name})
	newDoc := oldDoc.DeepCopy()
	newDoc.Data[providerValue] = r.value
	copyFiles(
		r.plan.Files,
		repository,
		map[string]string{kustFile: manifesttest.Resources(file), file: manifesttest.YAML(oldDoc)},
	)
	r.edit(file, manifesttest.YAML(newDoc))
	docs := []map[string]any{modeledObject(newDoc)}
	r.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs), Stderr: persistenceNotice(emptyScanMessage())})
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	change := documentChange(&diff.Parent{Path: cmd.Entry}, modeledObject(oldDoc), docs[0])
	report := diffReport{Changes: []diff.Change{change}, Suppressed: []diff.Suppression{}}
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
}

func (r *entryScope) missingEnvironment(tb testing.TB) {
	tb.Helper()
	dir := r.command.Entry
	env := "." + r.peer.Name + ".env"
	file := r.app.Name + ".yaml"
	recipe := nativeKustomization([]string{file})
	recipe.ConfigMapGenerator = []types.ConfigMapArgs{{Name: r.peer.Name, EnvSources: []string{env}}}
	snapshot := func(interval time.Duration) map[string]string {
		k := manifesttest.Kustomization(r.app.Namespace, r.app.Name, "./"+r.app.Path)
		k.Spec.Interval.Duration = interval
		cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value})
		return map[string]string{
			path.Join(dir, kustFile):        manifesttest.YAML(recipe),
			path.Join(dir, file):            manifesttest.YAML(k),
			path.Join(r.app.Path, kustFile): manifesttest.Resources(file),
			path.Join(r.app.Path, file):     manifesttest.YAML(cm),
		}
	}
	route := directoryComparison(r.plan, dir, snapshot(time.Minute), snapshot(time.Hour))
	cause := environmentFailure(dir, env)
	row := fmt.Sprintf("entry  path %q  %s\n", dir, cause)
	test := r.command.step(testVerb, cliScope{})
	r.invoke(
		test,
		&CLIProperty{
			Code:   1,
			Stderr: persistenceNotice(emptyScanMessage()),
			Stdout: new("\n  ✗  " + row + "\n  ✗ 0 passed · 1 failed   <DUR>\n"),
		},
	)
	reason := fmt.Sprintf("failed on both sides: orig: %[1]s; current: %[1]s", cause)
	failure := "\n  ✗  orig snapshot: " + row + "\n  ✗  current snapshot: " + row
	note := diff.Suppression{Parent: diff.Parent{Path: dir}, Side: sideBoth, Reason: reason}
	want := withheld(tb, failure, "\n  ✗ 2 failed\n", note)
	for _, format := range []string{jsonFormat, ""} {
		if format == "" {
			want.Stdout = new("")
		}
		r.invoke(r.command.diff(route, format), want).ProbeExits = [2]int{1, 1}
	}
}

func (r *entryScope) missingRoot(tb testing.TB) {
	tb.Helper()
	app := &r.app
	ns := app.Namespace
	cmd := &r.command
	cmd.Entry, cmd.Scope = ".", cliScope{Namespace: ns}
	source := manifest.BootstrapSourceID
	source.Namespace = ns
	decl := manifesttest.KustomizationFrom(ns, app.Name, "./"+app.Path, manifesttest.GitSource("", source.Name))
	decl.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: r.peer.Name}},
	}
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: ns, Name: r.peer.Name}
	file, data, missing := app.Name+".yaml", r.value+".yaml", r.peer.Name+".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		kustFile:                      manifesttest.Resources(data, file, missing),
		data:                          manifesttest.YAML(manifesttest.ConfigMap(ns, r.value, nil)),
		file:                          manifesttest.YAML(decl),
		path.Join(app.Path, kustFile): manifesttest.Resources(relativeTo(tb, app.Path, data)),
	})
	issue := missingEntryResource(".", missing, false)
	row := failedEntry(".", issue)
	owner := app.identity().NamespacedName()
	msg := "\n" + row + missingInputRow("", input, owner) + persistenceNotice() + "\n  ✗ 2 failed · 1 blocked\n"
	listing := app.inventory(source)
	listing[cliPruneKey] = false
	for _, target := range []string{allTarget, "ks"} {
		cmd.Target, cmd.Format = target, yamlFormat
		r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(""), Stderr: msg})
		cmd.Format = jsonFormat
		r.invoke(cmd.get(), &CLIProperty{Code: 1, Documents: []map[string]any{listing}, Stderr: msg})
		report := "\n"
		passed := 0
		if target == allTarget {
			passed = 1
			report += fmt.Sprintf("  ✓  %s  %s\n", source.Kind, source.NamespacedName())
		}
		report += fmt.Sprintf(
			"  ✗  %-13s  path %q  %s\n  ⊘  %s  %s  blocked by %s (not found)\n\n  ✗ %d passed · 1 failed · 1 blocked   <DUR>\n",
			"entry",
			".",
			issue,
			manifest.KindKustomization,
			owner,
			input.NamespacedName(),
			passed,
		)
		r.invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Code: 1, Stdout: &report})
	}
}

func (r *entryScope) layers(tb testing.TB) {
	tb.Helper()
	cmd := &r.command
	cmd.Format = yamlFormat
	dir := cmd.Entry
	apps := []Owner{r.app, r.peer}
	slices.SortFunc(apps, func(a, b Owner) int { return a.identity().Compare(b.identity()) })
	roster := make([]map[string]any, 0, len(apps))
	for _, app := range apps {
		view := app.inventory(manifest.NamedResource{Namespace: app.Namespace})
		view[cliPruneKey] = false
		roster = append(roster, view)
	}
	snapshot := func(side Side) packageState {
		state := packageState{
			files: map[string]string{path.Join(dir, kustFile): manifesttest.Resources(apps[0].Name, apps[1].Name)},
		}
		for _, app := range apps {
			file := app.Name + ".yaml"
			input := r.value + ".yaml"
			ks := manifesttest.Kustomization(app.Namespace, app.Name, "./"+app.Path)
			ks.Spec.Interval.Duration = time.Minute
			if app.Name == r.app.Name && side == Head {
				ks.Spec.Interval.Duration *= 2
			}
			sa := &corev1.ServiceAccount{Name: app.Name, Namespace: app.Namespace}
			cm := manifesttest.ConfigMap(app.Namespace, app.Name, nil)
			nested := path.Join(dir, app.Name)
			state.files[path.Join(nested, kustFile)] = manifesttest.Resources(file, input)
			state.files[path.Join(nested, file)] = manifesttest.YAML(ks)
			state.files[path.Join(nested, input)] = manifesttest.YAML(sa)
			state.files[path.Join(app.Path, file)] = manifesttest.YAML(cm)
			state.files[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
			state.docs = append(state.docs, modeledObject(ks), modeledObject(sa), app.ownedDocument(tb, cm))
		}
		return state
	}
	before, after := snapshot(Base), snapshot(Head)
	route := directoryComparison(r.plan, dir, before.files, before.files)
	for range 2 {
		r.build(nil, "", &CLIProperty{Documents: before.docs})
	}
	cmd.Target, cmd.Format = "ks", jsonFormat
	r.invoke(cmd.get(), &CLIProperty{Documents: roster})
	file := path.Join(dir, r.app.Name, r.app.Name+".yaml")
	r.edit(file, after.files[file])
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: before.docs, Documents: after.docs})
	selected := slices.DeleteFunc(
		slices.Clone(after.docs),
		func(doc map[string]any) bool { return manifest.DocKind(doc) == manifest.KindConfigMap },
	)
	cmd.Format = yamlFormat
	build := r.build(nil, "", &CLIProperty{Documents: selected})
	build.Argv = append(build.Argv, route.flag)
}

func (r *entryScope) prerequisite(tb testing.TB, added bool) {
	tb.Helper()
	cmd := &r.command
	cmd.Format = yamlFormat
	app, peer := r.app, r.peer
	app.Path = cmd.Entry
	snapshot := func(at Side) packageState {
		self := manifesttest.Kustomization(app.Namespace, app.Name, "./"+app.Path)
		sibling := manifesttest.Kustomization(peer.Namespace, peer.Name, "./"+peer.Path)
		if (at == Head) == added {
			self.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: peer.Name}}
		}
		value := r.value
		if at == Base {
			value = r.peer.Name
		}
		cm := func(owner *Owner) *corev1.ConfigMap {
			return manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: value})
		}
		input := r.value + ".yaml"
		base, other := app.Name+".yaml", peer.Name+".yaml"
		files := map[string]string{
			path.Join(app.Path, kustFile):  manifesttest.Resources(base, other, input),
			path.Join(app.Path, base):      manifesttest.YAML(self),
			path.Join(app.Path, other):     manifesttest.YAML(sibling),
			path.Join(app.Path, input):     manifesttest.YAML(cm(&app)),
			path.Join(peer.Path, kustFile): manifesttest.Resources(input),
			path.Join(peer.Path, input):    manifesttest.YAML(cm(&peer)),
		}
		docs := []map[string]any{
			app.ownedDocument(tb, cm(&app)),
			app.ownedDocument(tb, self),
			app.ownedDocument(tb, sibling),
			peer.ownedDocument(tb, cm(&peer)),
		}
		return packageState{files: files, docs: docs, resource: modeledObject(self)}
	}
	before, after := snapshot(Base), snapshot(Head)
	route := directoryComparison(r.plan, app.Path, before.files, after.files)
	selected := after.docs
	if added {
		selected = append(slices.Clone(selected), after.resource)
	}
	build := r.build(nil, "", &CLIProperty{Documents: selected})
	build.Argv = append(build.Argv, route.flag)
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: before.docs, Documents: after.docs})
}

func (r *entryScope) collision(root, dir string, names []string) string {
	k := resid.NewGvk("", corev1.SchemeGroupVersion.Version, manifest.KindConfigMap)
	id := resid.NewResIdWithNamespace(k, r.value, r.app.Namespace).String()
	reason := "may not add resource with an already registered id: " + id
	name := names[1]
	target := path.Join(root, dir, name)
	rel := name
	if dir != "." {
		rel = "./" + name
	}
	var report strings.Builder
	fmt.Fprintf(&report, "kustomize build %s: accumulating resources: accumulation err='", dir)
	if path.Ext(name) != "" {
		fmt.Fprintf(
			&report,
			"merging resources from '%s': %s': must build at directory: '%s': file is not directory",
			rel,
			reason,
			target,
		)
	} else {
		fmt.Fprintf(
			&report,
			"accumulating resources from '%s': readfile %s: invalid argument': recursed merging from path '%s': %s",
			rel,
			path.Join(dir, name),
			target,
			reason,
		)
	}
	fmt.Fprintf(&report, "\n  duplicate resource(s) produced by multiple accumulated paths:\n    %s", id)
	for _, file := range names {
		fmt.Fprintf(&report, "\n      - ./%s", path.Join(dir, file))
	}
	report.WriteString("\nselect an individual overlay with -p")
	return report.String()
}

func indentFailure(reason string) string {
	lines := strings.Split(reason, "\n")
	for i, s := range lines {
		lines[i] = strings.TrimSpace(s)
	}
	return strings.Join(lines, "\n         ")
}

func (r *entryScope) aggregate(tb testing.TB, mixed bool) {
	tb.Helper()
	app := r.app
	cmd := &r.command
	cmd.Target, cmd.Format, cmd.cache = "ks", yamlFormat, ""
	cmd.Scope = cliScope{Name: app.Name}
	source := repositorySource(*r.plan.Schema.Source.Seed)
	source.Namespace = system
	owner := fluxKustomization(&app, source)
	base := map[string]string{
		path.Join(cmd.Entry, app.Name+".yaml"): manifesttest.Manifests(localGitRepository(source), owner),
	}
	changed := make(map[string]string)
	names := []string{r.peer.Name, r.app.Name}
	slices.Sort(names)
	if mixed {
		names = append(names, r.value)
	}
	for i, location := range names {
		p := path.Join(app.Path, location)
		if !mixed || i == 0 {
			p += ".yaml"
			names[i] += ".yaml"
		} else {
			file := location + ".yaml"
			base[path.Join(p, kustFile)] = manifesttest.Resources(file)
			p = path.Join(p, file)
		}
		stable := []string{r.app.Name, r.value, r.peer.Name}[i]
		base[p] = manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, stable, nil))
		if stable != r.value {
			changed[p] = manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, r.value, nil))
		}
	}
	copyFiles(r.plan.Files, repository, base)
	schema := &r.plan.Schema
	schema.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, "edit", nil, changed)}
	if mixed {
		schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, "edit", 1))
		r.collisionDiff(tb, names, Base)
	}
	scenario := &schema.Case
	scenario.Steps = append(scenario.Steps, overlayStep("edit", "edit"))
	cause := r.collision(repoToken, owner.Spec.Path, names)
	failure := fmt.Sprintf(
		"\n  ✗  %s  %s  %s\n\n  ✗ 1 failed\n",
		manifest.KindKustomization,
		app.identity().NamespacedName(),
		indentFailure(cause),
	)
	want := &CLIProperty{Code: 1, Stdout: new(""), Stderr: failure}
	r.build(nil, "", want)
	if mixed {
		changedOnly := r.build(nil, "", want)
		changedOnly.Argv = append(changedOnly.Argv, baseFlag, plumbing.HEAD.String())
		r.collisionDiff(tb, names, Head)
	}
}

func (r *entryScope) collisionDiff(tb testing.TB, names []string, side Side) {
	tb.Helper()
	root, commit, exits := repoToken, baseCommit, [2]int{0, 1}
	app := r.app
	note := diff.Suppression{
		Parent: diff.Parent{NamedResource: app.identity(), Path: app.Path},
		Side:   sideCurrent,
		Count:  len(names),
	}
	if side == Base {
		note.Side = sideOrig
		commit, exits = headCommit, [2]int{1, 0}
		root = path.Join(repoToken, ".flate-base", "@@commit:"+commit+"@@")
	}
	note.Reason = r.collision(root, "./"+app.Path, names)
	fail := fmt.Sprintf(
		"\n  ✗  %s snapshot: %s  %s  %s\n",
		note.Side,
		note.Parent.Kind,
		note.Parent.NamespacedName(),
		indentFailure(note.Reason),
	)
	stderr := fail + warningNotice(suppressionMessage(&note)) + "\n  ✗ 1 failed\n"
	report := jsonOutput(tb, diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{note}})
	route := comparisonInput{flag: baseFlag + "=@@commit:" + commit + "@@"}
	step := r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Code: 1, Stdout: report, Stderr: stderr})
	step.ProbeExits = exits
}

const (
	neighboringPackages = iota
	conflictingPackages
	workingPackage
	missingGeneratorInput
	blockedEntry
	layeredPackages
	addPrerequisite
	removePrerequisite
	collisionFiles
	collisionLayers
	packageImages
	packageChart
	plainDirectory
	malformedRecipe
	repeatedRecipe
	componentRecipe
	longRecipe
	shortRecipe
	bareRecipe
	referencedImage
	unlistedEdit
	plainOwner
	indexedFile
	indexedList
	indexedOwner
	ownerArrives
	ownerLeaves
	ownerRenamed
	coownerLeaves
	coownerArrives
	childOwnerArrives
	childOwnerLeaves
	childOwnerRenamed
	nestedOwnerRenamed
	selectedAncestor
	plainAncestor
	excludedParent
	nestedPackage
	singleApp
	multipleApps
	invalidVersion
	invalidSyntax
	sharedTarget
	outsideTarget
	removeApp
	restoreApp
	nestedApp
	absentApp
	commentedApp
	nestedRemove
	nestedRestore
	nestedPayload
	targetPayload
	changeNamespace
	restoreNamespace
	suspendedChild
	outsideDeclaration
	outsideOrphan
	applicationLabels
	externalEnvironment
	externalComponent
	badOwned
	badShared
	badImplicit
	badWide
	badSuspended
	badUnchanged
	badGenerated
	badGeneratedSuspended
	badExternal
	badRoot
	badRootNoRecipe
	badIntervalBase
	badIntervalHead
	projectedParent
	projectedSibling
	bareChild
	targetedChild
	namedChild
	editGroup
)

const runtimeNamespace = editGroup + 2*2 // insertion order × withdrawn group
const (
	runtimePayload = runtimeNamespace + 1 + iota
	impliedChart
	explicitChart
	standaloneChart
	sharedChart
	// TerminalChart checks how a cached acquisition failure blocks a release.
	TerminalChart
	// FailedChartOwner makes a native package fail before its release can be published.
	FailedChartOwner
	directChart
	selfChart
	localOrphan
	externalOrphan
	excludedPeers
	missingChild
	absentPackageMember
	absentChart
	sameRootFailure
	badBootstrapTemplate
	unavailableUsername
	unavailablePassword
	auxiliaryConfigMap
	auxiliarySecret
	sharedOwnerCycle
	externalWideRoot
	intervalRelease
	intervalKustomization
	intervalGenerated
	intervalCreated
	requiredSyntax
	intervalRepaired
	incidentalScalar
	unownedBroken
	unownedLink
	nestedLink
	ownedLink
	incidentalSibling
	incidentalComponent
	brokenResourceIndex
	layerPath
	layerIdentity
	layerSite
	layerChart
	nestedUnmatchedPatch
	nestedDirectNamespace
	nestedNoPatch
	nestedMatchingPatch
	resolvedDependencyNamespace
	absentDependencyNamespace
	escapedDependencyNamespace
	partialCurrent
	partialBase
	partialVariables
	failedReleaseOwner
	skippedReleaseOwner
	movingRelease
	unusedLink
	currentLink
	previousLink
	linkedDirectory
	ignoreLink
	invalidSetting
	missingRecipe
	currentFilter
	previousFilter
	builderlessFilter
	truncatedChartInput
	gatedAncestor
	layerReplacedPath
	layerFluxPath
	// EntryPackageLayouts counts independent selection and failure paths.
	EntryPackageLayouts
)

func newEntryScope(seed, role uint64) *entryScope {
	c, source := generateComposition(seed), repositorySource(seed)
	edge := c.Graph.Placements[0]
	app, peer := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	cmd := cliChoice{Target: allTarget, Entry: c.Graph.Entry, Format: c.Format, cache: app.Name}
	choices := map[string]any{
		"app":    app,
		"peer":   peer,
		"entry":  c.Graph.Entry,
		"value":  c.Graph.Value,
		"layout": role,
	}
	r := entryScope{
		cliRun:    newCLIRun(generatedCheckout(seed, source), choices, &cmd),
		app:       app,
		allOwners: c.Graph.Owners,
		peer:      peer,
		value:     c.Graph.Value,
	}
	r.plan.Schema.Case = syncCase()
	return &r
}

// GenerateEntryPackages varies native package boundaries and declared owners of selected inputs.
func GenerateEntryPackages(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	role := seed % EntryPackageLayouts
	r := newEntryScope(seed, role)
	source := repositorySource(seed)
	switch role {
	case neighboringPackages, conflictingPackages:
		r.packages(tb, role == conflictingPackages)
	case workingPackage:
		r.rootEdit(tb)
	case gatedAncestor:
		r.ancestorEntry(tb, source, role)
	case missingGeneratorInput:
		r.missingEnvironment(tb)
	case blockedEntry:
		r.missingRoot(tb)
	case layeredPackages:
		r.layers(tb)
	case addPrerequisite, removePrerequisite:
		r.prerequisite(tb, role == addPrerequisite)
	case collisionFiles, collisionLayers:
		r.aggregate(tb, role == collisionLayers)
	case packageImages, packageChart:
		r.transform(tb, source, role == packageChart)
	case plainDirectory,
		missingRecipe,
		malformedRecipe,
		repeatedRecipe,
		componentRecipe,
		longRecipe,
		shortRecipe,
		bareRecipe:
		r.classify(role)
	case referencedImage, unlistedEdit, plainOwner, indexedFile, indexedList, indexedOwner:
		r.selection(tb, role)
	case ownerArrives, ownerLeaves, ownerRenamed, coownerLeaves, coownerArrives,
		childOwnerArrives, childOwnerLeaves, childOwnerRenamed, nestedOwnerRenamed, sharedOwnerCycle:
		r.ownership(tb, role)
	case selectedAncestor, plainAncestor, excludedParent:
		r.selfOwned(tb, role)
	case nestedPackage:
		r.nestedOwner(tb)
	case singleApp, multipleApps, invalidVersion, invalidSyntax, sharedTarget, outsideTarget, removeApp, restoreApp:
		r.admission(tb, role)
	case nestedApp,
		absentApp,
		commentedApp,
		nestedRemove,
		nestedRestore,
		nestedPayload,
		targetPayload,
		changeNamespace,
		restoreNamespace, localOrphan, externalOrphan, excludedPeers, missingChild, externalWideRoot:
		r.nested(tb, role)
	case suspendedChild:
		r.suspended(tb, source)
	case outsideDeclaration, outsideOrphan:
		r.externalDeclaration(tb, role == outsideDeclaration)
	case externalEnvironment, externalComponent:
		r.outsideInput(tb, role == externalComponent)
	case badOwned, badShared, badImplicit, badWide, badSuspended, badUnchanged, badGenerated, badGeneratedSuspended,
		badExternal, badRoot, badRootNoRecipe, badIntervalBase, badIntervalHead,
		intervalRelease, intervalKustomization, intervalGenerated, intervalCreated, requiredSyntax, intervalRepaired, incidentalScalar, unownedBroken, unownedLink, nestedLink, ownedLink,
		incidentalSibling, incidentalComponent, brokenResourceIndex:
		r.malformed(tb, role)
	default:
		r.entryDiagnostics(tb, role)
	}
	return r.plan, r.want, role == badExternal
}

func environmentFailure(dir, env string) string {
	return fmt.Sprintf(
		"kustomize build %s: loading KV pairs: env source files: [%s]: resolve %[3]s: stat %[3]s: file does not exist",
		dir,
		env,
		path.Join(dir, env),
	)
}
