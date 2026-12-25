package fluxgen

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	adjacentPackages = iota
	collidingPackages
	generatedEntry
	crossedNamespaces
	ancestorPackage
	indexedAncestor
	projection
	parentProjection
	inputGeneration
	outsideGate
	unchangedInput
	setReadiness
	splitInput
	adjacentGroup
	// EntryAssemblyLayouts covers entry composition and publication across independent paths.
	EntryAssemblyLayouts
)

// EntryAlias compares a default sync source with an explicitly named checkout alias.
func EntryAlias(seed uint64) bool {
	mode := seed % EntryAssemblyLayouts
	return mode == unchangedInput || mode == splitInput
}

// GenerateEntryAssembly combines adjacent native packages and unowned resources under one input directory.
func GenerateEntryAssembly(custom bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		layout := seed % EntryAssemblyLayouts
		r := newEntryScope(seed, layout)
		mode := layout % adjacentGroup
		r.command.Format = jsonFormat
		if mode < inputGeneration {
			r.plan.Schema.Case.ReuseCache = true
		}
		switch mode {
		case projection, parentProjection:
			r.namespaceReplacement(tb, mode == parentProjection)
		case inputGeneration:
			r.generatedSetting(tb)
		case setReadiness:
			r.publishedTarget(tb)
		case outsideGate, unchangedInput, splitInput:
			r.pairedReaders(tb, mode, custom)
		case crossedNamespaces:
			r.namespaceDependency(tb)
		case ancestorPackage, indexedAncestor:
			r.ancestorEntry(tb, repositorySource(seed), mode)
		default:
			r.command.Entry = "."
			if mode == generatedEntry {
				r.generatorPackage(tb)
			} else {
				r.adjacentEntries(tb, r.packageOwners(layout, adjacentGroup), mode == collidingPackages)
			}
		}
		for _, step := range r.plan.Schema.Case.Steps {
			if step.Invoke == nil {
				continue
			}
			switch {
			case mode >= inputGeneration:
				step.Invoke.Cache.Name = step.ID
			case mode >= generatedEntry:
				step.Invoke.Argv = append(step.Invoke.Argv, "--log-level", "error")
			}
		}
		return r.plan, r.want
	}
}

func (r *entryScope) packageOwners(layout, expanded uint64) []Owner {
	if layout < expanded {
		return []Owner{r.app, r.peer}
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON(map[string]any{
		"mode":          layout,
		"entryPath":     r.command.Entry,
		"owners":        r.allOwners,
		"selectedOwner": r.app.Name,
		"value":         r.value,
	}).Raw
	return r.allOwners
}

func packageNames(owners []Owner) []string {
	sorted := slices.SortedFunc(slices.Values(owners), func(a, b Owner) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	names := make([]string, len(owners))
	for i, owner := range sorted {
		names[i] = owner.Name
	}
	return names
}

func (r *entryScope) adjacentEntries(tb testing.TB, owners []Owner, collision bool) {
	tb.Helper()
	names := packageNames(owners)
	expect := func(docs ...map[string]any) {
		r.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs), Stderr: persistenceNotice(emptyScanMessage())})
	}
	file := r.value + ".yaml"
	plain := modeledObject(manifesttest.ConfigMap("", r.value, nil))
	if !collision {
		r.plan.Files[path.Join(repository, file)] = manifesttest.YAML(plain)
		expect(plain)
	}
	added := make(map[string]string)
	docs := make([]map[string]any, 1, 1+len(names))
	docs[0] = plain
	for _, name := range names {
		cm := manifesttest.ConfigMap("", r.value, nil)
		recipe := nativeKustomization([]string{file})
		if !collision {
			recipe.NamePrefix = name + "-"
			cm.Data = map[string]string{providerValue: name}
			if name == r.app.Name {
				cm.Data = map[string]string{providerValue: r.value, substitutionKey: name}
				recipe.Namespace = r.app.Namespace
				id := resid.NewResId(resid.NewGvk("", "", manifest.KindConfigMap), cm.Name)
				recipe.Replacements = []types.ReplacementField{
					{
						Source: &types.SourceSelector{ResId: id, FieldPath: "data." + providerValue},
						Targets: []*types.TargetSelector{
							{Select: &types.Selector{ResId: id}, FieldPaths: []string{"data." + substitutionKey}},
						},
					},
				}
			}
		}
		added[path.Join(name, file)] = manifesttest.YAML(cm)
		added[path.Join(name, kustFile)] = manifesttest.YAML(recipe)
		if !collision {
			cm.Name = name + "-" + r.value
			if name == r.app.Name {
				cm.Namespace, cm.Data[substitutionKey] = r.app.Namespace, r.value
			}
			docs = append(docs, modeledObject(cm))
		}
	}
	if collision {
		copyFiles(r.plan.Files, repository, added)
		r.app.Namespace = ""
		reason := fmt.Sprintf(
			"requested path %q (select an input path for one entry): %s",
			repoToken,
			r.collision(repoToken, ".", names),
		)
		message := "\n" + failedEntry(
			".",
			indentFailure(reason),
		) + persistenceNotice(
			emptyScanMessage(),
		) + "\n  ✗ 1 failed\n"
		r.build(nil, "", &CLIProperty{Code: 1, Stdout: jsonOutput(tb, []string{}), Stderr: message})
		return
	}
	r.editFiles(nil, added)
	sortDocuments(docs)
	expect(docs...)
	r.edit(kustFile, manifesttest.Resources(file))
	expect(plain)
}

func (r *entryScope) generatorPackage(tb testing.TB) {
	tb.Helper()
	plain := manifesttest.ConfigMap("", r.value, nil)
	entry := path.Join(r.app.Name, kustFile)
	state := func(value string) (string, map[string]any) {
		k, cm := generatedSetting(r.peer.Name, value)
		appendGeneratorHash(tb, cm)
		return manifesttest.YAML(k), modeledObject(cm)
	}
	before, original := state(r.value)
	after, current := state(r.app.Name)
	copyFiles(r.plan.Files, repository, map[string]string{entry: before, r.value + ".yaml": manifesttest.YAML(plain)})
	docs := []map[string]any{original, modeledObject(plain)}
	sortDocuments(docs)
	r.build(nil, "", &CLIProperty{Stdout: jsonOutput(tb, docs), Stderr: persistenceNotice(emptyScanMessage())})
	r.edit(entry, after)
	id := manifest.DocIdentity(current)
	label := fmt.Sprintf("%s %s (%s)", id.Kind, id.NamespacedName(), r.command.Entry)
	delta := testutil.UnifiedChange(tb, label, manifesttest.YAML(original), manifesttest.YAML(current))
	r.command.Target = ""
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb),
		&CLIProperty{Stdout: &delta, Stderr: persistenceNotice(emptyScanWarnings()...)},
	)
}

func (r *entryScope) namespaceDependency(tb testing.TB) {
	tb.Helper()
	owners := []*Owner{&r.peer, &r.app}
	docs := make([]map[string]any, 0, len(owners))
	for i, o := range owners {
		o.Namespace = o.Name
		dir := path.Join(r.command.Entry, o.Namespace)
		o.Path = path.Join(dir, r.value)
		ks := manifesttest.Kustomization(o.Namespace, o.Name, "./"+o.Path)
		if i > 0 {
			ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name, Namespace: r.peer.Namespace}}
		}
		file := o.Name + ".yaml"
		cm := manifesttest.ConfigMap(o.Namespace, o.Name, map[string]string{providerValue: o.Name})
		copyFiles(r.plan.Files, repository, map[string]string{
			path.Join(dir, kustFile): manifesttest.Resources(file), path.Join(dir, file): manifesttest.YAML(ks),
			path.Join(o.Path, kustFile): manifesttest.Resources(file), path.Join(o.Path, file): manifesttest.YAML(cm),
		})
		if i > 0 {
			cm.Data[providerValue] = r.value
			r.edit(path.Join(o.Path, file), manifesttest.YAML(cm))
		}
		docs = append(docs, o.ownedDocument(tb, cm))
	}
	sortDocuments(docs)
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: jsonOutput(tb, docs)})
	r.changedApplication(tb, r.app.Name, r.value)
}

func (r *entryScope) changedApplication(tb testing.TB, from, to string, warnings ...string) *testfixture.Invocation {
	tb.Helper()
	model := func(value string) map[string]any {
		cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: value})
		return r.app.ownedDocument(tb, cm)
	}
	delta := testutil.UnifiedResource(tb, r.app.Path, model(from), model(to))
	cmd := r.command
	cmd.Target, cmd.Scope.Name = "ks", r.app.Name
	return r.invoke(
		cmd.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb),
		&CLIProperty{Stdout: &delta, Stderr: persistenceNotice(warnings...)},
	)
}

func (r *entryScope) ancestorEntry(tb testing.TB, source manifest.NamedResource, role uint64) {
	tb.Helper()
	r.app.Namespace, r.peer.Namespace = source.Namespace, source.Namespace
	root := Owner{Name: source.Namespace, Namespace: source.Namespace, Path: r.command.Entry}
	installer := fluxKustomization(&root, source)
	installer.Spec.Prune = false
	file := source.Name + ".yaml"
	dir := path.Join(root.Path, root.Name)
	files := map[string]string{path.Join(dir, file): manifesttest.Manifests(localGitRepository(source), installer)}
	switch role {
	case gatedAncestor:
		r.gatedSiblings(tb, files, &root, source)
		return
	case indexedAncestor:
		r.indexedPublication(tb, files, &root, source)
		return
	}
	recipe := nativeKustomization([]string{file})
	recipe.Patches = []types.Patch{recipePatch(installer.Kind, installer.Name, replaceOperation("/spec/prune", true))}
	parent := fluxKustomization(&r.app, source)
	member := path.Join(root.Path, r.app.Name, file)
	payload := path.Join(r.app.Path, file)
	cm := manifesttest.ConfigMap(source.Namespace, r.app.Name, map[string]string{providerValue: r.peer.Name})
	files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	files[member] = manifesttest.YAML(parent)
	files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources(file)
	files[payload] = manifesttest.YAML(cm)
	copyFiles(r.plan.Files, repository, files)
	cm.Data[providerValue] = r.value
	r.edit(payload, manifesttest.YAML(cm))
	docs := r.app.ownedDocuments(tb, cm)
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: jsonOutput(tb, docs)})
	r.changedApplication(tb, r.peer.Name, r.value)
	parent.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
	r.edit(member, manifesttest.YAML(parent))
	reason := "\n" + missingInputRow(
		"",
		r.peer.identity(),
		r.app.identity().NamespacedName(),
	) + persistenceNotice() + blockedSummary
	r.build(&r.app, "", &CLIProperty{Code: 1, Stdout: jsonOutput(tb, []string{}), Stderr: reason})
}

func (r *entryScope) indexedPublication(
	tb testing.TB,
	files map[string]string,
	root *Owner,
	source manifest.NamedResource,
) {
	tb.Helper()
	metadata := r.patchInstaller(files, root, source.Name+".yaml")
	outer := r.app
	r.app = r.peer
	publisher := Owner{
		Name:      root.Name + "-" + outer.Name,
		Namespace: root.Namespace,
		Path:      path.Join(outer.Path, r.value),
	}
	missing := manifest.NamedResource{Kind: manifest.KindSecret, Name: publisher.Name, Namespace: root.Namespace}
	blocked := fluxKustomization(&outer, source)
	blocked.Spec.PostBuild = manifesttest.SubstituteFrom(missing.Kind, missing.Name)
	blocked.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap},
		Patch:  manifesttest.JSONPatch(patchAdd, objectLabelsPath, map[string]string{outer.Name: r.value}),
	}}
	file := source.Name + ".yaml"
	files[path.Join(root.Path, outer.Name, file)] = manifesttest.YAML(blocked)
	cm := manifesttest.ConfigMap(root.Namespace, publisher.Name, map[string]string{providerValue: outer.Name})
	payload := path.Join(publisher.Path, file)
	files[payload] = manifesttest.YAML(cm)
	files[path.Join(publisher.Path, publisher.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&publisher, source))
	reader := fluxKustomization(&r.app, source)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, cm.Name)
	files[path.Join(root.Path, outer.Name, r.app.Name+".yaml")] = manifesttest.YAML(reader)
	result := manifesttest.ConfigMap(
		root.Namespace,
		r.app.Name,
		map[string]string{providerValue: "${" + providerValue + "}"},
	)
	files[path.Join(r.app.Path, file)] = manifesttest.YAML(result)
	copyFiles(r.plan.Files, repository, files)
	cm.Data[providerValue], result.Data[providerValue], metadata.Data[providerValue] = r.value, r.value, r.value
	r.edit(payload, manifesttest.YAML(cm))
	docs := []map[string]any{
		r.app.ownedDocument(tb, result),
		root.ownedDocument(tb, metadata),
		publisher.ownedDocument(tb, cm),
	}
	d := unavailableInput{
		input:   missing,
		blocked: []manifest.NamedResource{outer.identity()},
		passed: []manifest.NamedResource{
			root.identity(), r.app.identity(), publisher.identity(), source,
		},
		stdout: *jsonOutput(tb, docs),
	}
	r.command.Only.Argument = new(manifest.KindConfigMap)
	d.expect(r)
	roles := substitution{Reader: outer, Publisher: publisher}
	sides := []string{sideOrig, sideCurrent}
	const warningsPerSide = 2
	warnings := make([]string, 0, len(sides)*warningsPerSide)
	for _, side := range sides {
		prefix := side + " snapshot: "
		warnings = append(
			warnings,
			roles.conflict(docs[2], prefix),
			substituteWarning(missing.Kind, missing.Name, prefix),
		)
	}
	allowSecret(r.changedApplication(tb, outer.Name, r.value, warnings...))
}

func (r *entryScope) namespaceReplacement(tb testing.TB, parent bool) {
	tb.Helper()
	app, peer := r.app, r.peer
	source := manifest.BootstrapSourceID
	peer.Namespace = source.Namespace
	peer.Path = path.Join(r.command.Entry, peer.Name)
	dir := path.Join(peer.Path, app.Name)
	app.Path = path.Join(dir, app.Path)
	child := fluxKustomization(&app, source)
	child.Namespace = ""
	native := nativeKustomization([]string{peer.Name + ".yaml", app.Name + ".yaml"})
	native.NamePrefix = peer.Name + "-"
	native.Namespace = app.Namespace
	ns := &corev1.Namespace{Name: app.Namespace}
	native.Replacements = []types.ReplacementField{
		{
			Source: &types.SourceSelector{
				ResId:     resid.NewResId(resid.NewGvk("", "", namespaceKind), ""),
				FieldPath: types.DefaultReplacementFieldPath,
			},
			Targets: []*types.TargetSelector{
				{
					Select: &types.Selector{
						ResId: resid.NewResId(
							resid.NewGvk(kustomizev1.GroupVersion.Group, "", kustomizev1.KustomizationKind),
							"",
						),
					},
					FieldPaths: []string{"spec.targetNamespace"},
					Options:    &types.FieldOptions{Create: true},
				},
			},
		},
	}
	files := map[string]string{
		path.Join(dir, kustFile):          manifesttest.YAML(native),
		path.Join(dir, peer.Name+".yaml"): manifesttest.YAML(ns),
		path.Join(dir, app.Name+".yaml"):  manifesttest.YAML(child),
	}
	app.Name = native.NamePrefix + child.Name
	row := app.inventory(source)
	row["targetNamespace"] = app.Namespace
	rows := []map[string]any{row}
	if parent {
		files[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&peer, source))
		rows = append(rows, peer.inventory(source))
		if peer.identity().Compare(app.identity()) < 0 {
			slices.Reverse(rows)
		}
	}
	cm := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: child.Name})
	file := publishMarker(files, &app)
	files[file] = manifesttest.YAML(cm)
	copyFiles(r.plan.Files, repository, files)
	r.command.Target = "ks"
	r.invoke(r.command.get(), &CLIProperty{Stdout: jsonOutput(tb, rows)})
	cm.Data[providerValue] = r.value
	r.edit(file, manifesttest.YAML(cm))
	original := configMapModel(app.identity(), cm.Name, map[string]string{providerValue: child.Name})
	current := configMapModel(app.identity(), cm.Name, cm.Data)
	delta := testutil.UnifiedResource(tb, app.Path, original, current)
	r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, diffVerb), &CLIProperty{Stdout: &delta})
}

func (r *entryScope) generatedSetting(tb testing.TB) {
	tb.Helper()
	app := r.app
	source := repositorySource(*r.plan.Schema.Source.Seed)
	app.Namespace = source.Namespace
	reader := fluxKustomization(&app, source)
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, r.peer.Name)
	file := app.Name + ".yaml"
	env := "." + r.peer.Name + ".env"
	native := nativeKustomization([]string{file})
	native.ConfigMapGenerator = []types.ConfigMapArgs{
		{
			Name:       r.peer.Name,
			Namespace:  source.Namespace,
			EnvSources: []string{env},
			Options:    &types.GeneratorOptions{DisableNameSuffixHash: true},
		},
	}
	files := map[string]string{
		path.Join(r.command.Entry, kustFile): manifesttest.YAML(native),
		path.Join(r.command.Entry, file):     manifesttest.Manifests(localGitRepository(source), reader),
		path.Join(r.command.Entry, env):      substitutionKey + "=" + r.value + "\n",
	}
	payload := publishMarker(files, &app)
	cm := manifesttest.ConfigMap(
		app.Namespace,
		app.Name,
		map[string]string{substitutionKey: "${" + substitutionKey + "}", providerValue: app.Name},
	)
	files[payload] = manifesttest.YAML(cm)
	copyFiles(r.plan.Files, repository, files)
	r.command.Entry = "."
	r.command.Format = yamlFormat
	before := configMapModel(
		app.identity(),
		cm.Name,
		map[string]string{substitutionKey: r.value, providerValue: app.Name},
	)
	after := configMapModel(
		app.identity(),
		cm.Name,
		map[string]string{substitutionKey: r.value, providerValue: r.peer.Name},
	)
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{before}))})
	cm.Data[providerValue] = r.peer.Name
	r.edit(payload, manifesttest.YAML(cm))
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{after}))})
	r.entryPayloadDiff(tb, []map[string]any{before}, []map[string]any{after})
}

func (r *entryScope) entryPayloadDiff(tb testing.TB, from, to []map[string]any) {
	tb.Helper()
	before := presentation{documents: from}
	after := presentation{documents: to}
	delta := before.nativeReport(tb, diff.FormatHuman, &after, false)
	r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, ""), &CLIProperty{Stdout: delta})
}

func (r *entryScope) pairedReaders(tb testing.TB, mode uint64, custom bool) {
	tb.Helper()
	source := repositorySource(*r.plan.Schema.Source.Seed)
	strict := mode != outsideGate
	git := localGitRepository(source)
	if strict && !custom {
		source = manifest.BootstrapSourceID
		git.Name = source.Name
	}
	syncer := Owner{Name: system, Namespace: source.Namespace, Path: r.command.Entry}
	root := fluxKustomization(&syncer, source)
	files := map[string]string{}
	members := []string{syncer.Name + ".yaml"}
	syncFile := path.Join(syncer.Path, members[0])
	owners := [...]*Owner{&r.app, &r.peer}
	var readers [len(owners)]*kustomizev1.Kustomization
	for i, owner := range owners {
		owner.Namespace = source.Namespace
		owner.Name = system + "-" + owner.Name
		owner.Path = path.Join(owner.Path, r.value)
		readers[i] = fluxKustomization(owner, source)
	}
	if strict {
		root.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization},
				Patch:  manifesttest.JSONPatch(patchAdd, "/spec/timeout", root.Spec.Interval),
			},
		}
		readers[1].Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{providerValue: r.value}}
	} else {
		readers[0].Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
	}
	for i, owner := range owners {
		dir := path.Dir(owner.Path)
		file := readers[i].Name + ".yaml"
		files[path.Join(dir, kustFile)] = manifesttest.Resources(file)
		files[path.Join(dir, file)] = manifesttest.YAML(readers[i])
		members = append(members, relativeTo(tb, syncer.Path, dir))
	}
	if mode == splitInput {
		files[syncFile] = manifesttest.YAML(root)
		files[path.Join(syncer.Path, r.value+".yaml")] = manifesttest.YAML(git)
		members = append(members, r.value+".yaml")
	} else {
		files[syncFile] = manifesttest.Manifests(git, root)
	}
	files[path.Join(syncer.Path, kustFile)] = manifesttest.Resources(members...)
	data := manifesttest.ConfigMap(source.Namespace, r.app.Name, map[string]string{providerValue: r.app.Name})
	payload := publishMarker(files, &r.app)
	files[payload] = manifesttest.YAML(data)
	marker := publishMarker(files, &r.peer)
	if strict {
		files[marker] = manifesttest.YAML(
			manifesttest.ConfigMap(
				source.Namespace,
				r.peer.Name,
				map[string]string{providerValue: "${" + substitutionKey + "}"},
			),
		)
		for _, decl := range []*kustomizev1.Kustomization{root, readers[0], readers[1]} {
			decl.Spec.Timeout = &root.Spec.Interval
		}
	}
	copyFiles(r.plan.Files, repository, files)
	r.command.Format = yamlFormat
	docs := syncer.ownedDocuments(tb, git, root, readers[0], readers[1])
	sortDocuments(docs)
	if strict {
		r.unchangedReaders(tb, append(docs, r.app.ownedDocument(tb, data)), syncFile)
		return
	}
	r.command.Entry = "."
	r.narrowReader(tb, docs, readers[0], payload)
}

func (r *entryScope) unchangedReaders(tb testing.TB, docs []map[string]any, file string) {
	tb.Helper()
	reason := fmt.Sprintf(
		"\n  ✗  %s  %s  postBuild: variable not set (strict mode): %q\n",
		manifest.KindKustomization,
		r.peer.identity().NamespacedName(),
		substitutionKey,
	)
	err := reason + persistenceNotice() + "\n  ✗ 1 failed\n"
	full := r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(documentStream(tb, docs)), Stderr: err})
	full.Argv = append(full.Argv, strictSubstitutions)
	r.edit(file, r.plan.Files[path.Join(repository, file)]+"# "+r.value+"\n")
	r.command.cache = r.peer.Name
	idle := &PackageWork{Idle: []manifest.NamedResource{r.app.identity(), r.peer.identity()}}
	inv := r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, ""),
		&CLIProperty{Stdout: new(string), Work: idle},
	)
	inv.Argv = append(inv.Argv, strictSubstitutions)
	inv.ProbeExits = [2]int{1, 1}
}

func (r *entryScope) narrowReader(
	tb testing.TB,
	docs []map[string]any,
	reader *kustomizev1.Kustomization,
	file string,
) {
	tb.Helper()
	before := configMapModel(r.app.identity(), r.app.Name, map[string]string{providerValue: r.app.Name})
	other := configMapModel(r.peer.identity(), r.peer.Name, nil)
	output := []map[string]any{before, other}
	sortDocuments(output)
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, append(docs, output...)))})
	r.command.Entry = path.Dir(r.app.Path)
	exposed := modeledObject(reader)
	prior := []map[string]any{before, exposed}
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, prior))})
	data := map[string]string{providerValue: r.value}
	r.edit(file, manifesttest.YAML(manifesttest.ConfigMap(r.app.Namespace, r.app.Name, data)))
	next := []map[string]any{configMapModel(r.app.identity(), r.app.Name, data), exposed}
	r.entryPayloadDiff(tb, prior, next)
}

func (r *entryScope) publishedTarget(tb testing.TB) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	git := localGitRepository(repositorySource(*r.plan.Schema.Source.Seed))
	git.Name = source.Name
	app, gate := r.app, r.peer
	app.Namespace, gate.Namespace = source.Namespace, source.Namespace
	root := Owner{Name: source.Name, Namespace: source.Namespace, Path: r.command.Entry}
	platform := Owner{Name: r.value, Namespace: source.Namespace, Path: r.value}
	reader := fluxKustomization(&app, source)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: gate.Name}}
	syncer, producer := fluxKustomization(&root, source), fluxKustomization(&platform, source)
	file := path.Join(root.Path, root.Name+".yaml")
	files := map[string]string{file: manifesttest.Manifests(git, syncer, producer, reader)}
	set := operatorSetObject(platform.Name, platform.Namespace)
	set.Spec.Inputs = []fluxopv1.ResourceSetInput{
		manifesttest.SetInput(map[string]any{tenantField: gate.Name, cliPathKey: gate.Path}),
	}
	template := fluxKustomization(
		&Owner{Name: tenantVar, Namespace: source.Namespace, Path: "<< inputs.path >>"},
		source,
	)
	set.Spec.Resources = setTemplates(template)
	files[path.Join(platform.Path, platform.Name+".yaml")] = manifesttest.YAML(set)
	emitted := fluxKustomization(&gate, source)
	emitted.Labels = ownerLabels(
		manifest.NamedResource{Group: fluxopv1.GroupOwnerLabelResourceSet, Name: set.Name, Namespace: set.Namespace},
	)
	shared := Owner{Name: gate.Name, Namespace: gate.Namespace, Path: path.Join(r.value+"-"+gate.Name, gate.Name)}
	publishMarker(files, &shared)
	files[path.Join(gate.Path, kustFile)] = manifesttest.Resources(relativeTo(tb, gate.Path, shared.Path))
	payload := publishMarker(files, &app)
	cm := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: gate.Name})
	files[payload] = manifesttest.YAML(cm)
	copyFiles(r.plan.Files, repository, files)
	r.command.Entry, r.command.Format = ".", yamlFormat
	members := root.ownedDocuments(tb, git, syncer, producer, reader)
	sortDocuments(members)
	before := app.ownedDocument(tb, cm)
	docs := []map[string]any{before, configMapModel(gate.identity(), gate.Name, nil)}
	sortDocuments(docs)
	docs = slices.Concat(docs, members, []map[string]any{modeledObject(emitted), platform.ownedDocument(tb, set)})
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, docs))})
	r.edit(file, files[file]+"# "+r.value+"\n")
	r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, ""), &CLIProperty{Stdout: new(string)})
	cm.Data[providerValue] = r.value
	r.edit(payload, manifesttest.YAML(cm))
	after := slices.Clone(docs)
	for i, doc := range docs {
		if manifest.DocIdentity(doc) == manifest.DocIdentity(before) {
			after[i] = app.ownedDocument(tb, cm)
		}
	}
	r.entryPayloadDiff(tb, docs, after)
}

func (r *entryScope) patchInstaller(files map[string]string, root *Owner, file string) *corev1.ConfigMap {
	dir := path.Join(root.Path, root.Name)
	metadata := manifesttest.ConfigMap(root.Namespace, root.Name, map[string]string{providerValue: r.app.Name})
	recipe := nativeKustomization([]string{file, root.Name + ".yaml"})
	recipe.Patches = []types.Patch{
		recipePatch(manifest.KindConfigMap, metadata.Name, replaceOperation("/data/"+providerValue, r.value)),
	}
	files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	files[path.Join(dir, root.Name+".yaml")] = manifesttest.YAML(metadata)
	return metadata
}

func (r *entryScope) gatedSiblings(tb testing.TB, files map[string]string, root *Owner, source manifest.NamedResource) {
	tb.Helper()
	file := source.Name + ".yaml"
	metadata := r.patchInstaller(files, root, file)
	for _, owner := range []*Owner{&r.app, &r.peer} {
		ks := fluxKustomization(owner, source)
		ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindSecret, r.value)
		if owner == &r.app {
			ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
		}
		files[path.Join(root.Path, owner.Name, file)] = manifesttest.Manifests(ks)
	}
	route := writeComparison(r.plan, Directories, r.command.Entry, func(side Side) map[string]string {
		state := maps.Clone(files)
		for _, owner := range []*Owner{&r.app, &r.peer} {
			value := owner.Name
			if side == Head {
				value = r.value
			}
			input := manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: value})
			state[path.Join(owner.Path, file)] = manifesttest.Manifests(input)
		}
		return state
	})
	metadata.Data[providerValue] = r.value
	missing := manifest.NamedResource{Kind: manifest.KindSecret, Name: r.value, Namespace: root.Namespace}
	required := []string{r.app.identity().NamespacedName(), r.peer.identity().NamespacedName()}
	slices.Sort(required)
	notice := "\n" + missingInputRow("", missing, required...) + persistenceNotice() + "\n  ✗ 1 failed · 2 blocked\n"
	r.command.Format = jsonFormat
	r.build(
		nil,
		manifest.KindConfigMap,
		&CLIProperty{Code: 1, Stderr: notice, Documents: root.ownedDocuments(tb, metadata)},
	)
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: new("")}).ProbeExits = [2]int{1, 1}
}
