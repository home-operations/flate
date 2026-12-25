package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	dependencyMaterial = iota
	sharedSubstitution
	literalPrefix
	literalDefault
	emittedDefault
	suppliedDefault
	emptyDefault
	directCEL
	unavailableCEL
	admittedCEL
	publishedSourceInterval
	publishedSourceSubstitution
	publishedGateInterval
	publishedGateSubstitution
	// DependencyInputLayouts spans shared inputs and cross-package substitutions.
	DependencyInputLayouts
)

// GenerateDependencyInputs varies the producers, publishers and readers of substitution material.
func GenerateDependencyInputs(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	mode := seed % DependencyInputLayouts
	r := newEntryScope(seed, mode)
	r.command.Format = yamlFormat
	switch mode {
	case dependencyMaterial:
		r.deferredMaterial(tb, seed)
	case sharedSubstitution:
		r.sharedVariables(tb)
	case directCEL:
		r.directOrdering(tb)
	case unavailableCEL, admittedCEL:
		r.indexedOrdering(tb, mode == unavailableCEL)
	case publishedSourceInterval, publishedSourceSubstitution, publishedGateInterval, publishedGateSubstitution:
		r.producedOrdering(tb, seed, mode)
	default:
		r.literalOrdering(tb, mode)
	}
	fetch := mode == publishedSourceInterval || mode == publishedSourceSubstitution
	for _, step := range r.plan.Schema.Case.Steps {
		if inv := step.Invoke; inv != nil {
			switch {
			case fetch:
				inv.Argv = append(inv.Argv, "--git-depth", "0")
			case mode >= directCEL && mode <= admittedCEL:
				inv.Argv = append(inv.Argv, "--log-level", "warn")
			}
		}
	}
	return r.plan, r.want, fetch
}

// Preparing the child reads settings from beyond its owner's directory.
// A comment in the release builder changes the selection without changing output.
func (r *entryScope) deferredMaterial(tb testing.TB, seed uint64) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	parent, child := r.peer, r.app
	parent.Namespace = source.Namespace
	child.Path = path.Join(parent.Path, child.Name, child.Path)
	input := manifesttest.ConfigMap("", r.value, map[string]string{substitutionKey: parent.Name})
	root := fluxKustomization(&parent, source)
	root.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, input.Name)
	reader := fluxKustomization(&child, source)
	reader.Spec.TargetNamespace = child.Namespace
	reader.Namespace = ""
	chart := valueChart(parent.Name, child.Namespace, "1.0."+strconv.FormatUint(seed, 10), false)
	release := testutil.HelmRelease(child.Name, child.Namespace, path.Join(r.value, child.Name), source)
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
	file := child.Name + ".yaml"
	imported := path.Join(parent.Path, source.Name)
	producer := path.Join(r.value, source.Name)
	folder := path.Join(parent.Path, child.Name)
	edited := path.Join(child.Path, kustFile)
	tree := map[string]string{
		path.Join(r.command.Entry, file): manifesttest.YAML(root),
		path.Join(parent.Path, kustFile): manifesttest.Resources(source.Name, child.Name),
		path.Join(imported, kustFile): manifesttest.YAML(
			types.Kustomization{Namespace: source.Namespace, Resources: []string{relativeTo(tb, imported, producer)}},
		),
		path.Join(producer, kustFile): manifesttest.Resources(file),
		path.Join(producer, file):     manifesttest.YAML(input),
		path.Join(folder, kustFile): manifesttest.YAML(
			types.Kustomization{Namespace: child.Namespace, Resources: []string{file}},
		),
		path.Join(folder, file):     manifesttest.YAML(reader),
		edited:                      manifesttest.Resources(file),
		path.Join(child.Path, file): manifesttest.YAML(release),
	}
	writeChart(tree, release.Spec.Chart.Spec.Chart, chart)
	directory := directoryComparison(r.plan, r.command.Entry, tree, tree)
	r.edit(edited, tree[edited]+"# "+r.value+"\n")
	reader.Namespace = child.Namespace
	reader.Labels = ownerLabels(parent.identity())
	release.Labels = ownerLabels(child.identity())
	id := testutil.HelmReleaseID(release.Namespace, release.Name)
	docs := []map[string]any{
		configMapModel(parent.identity(), input.Name, input.Data),
		modeledObject(reader),
		modeledObject(release),
		configMapModel(id, chart.Name(), map[string]string{providerValue: r.value}),
	}
	for _, changed := range []bool{false, true} {
		command := r.command
		command.Target = ""
		test := command.step(testVerb, cliScope{})
		invocations := []*testfixture.Invocation{
			r.invoke(test, &CLIProperty{Stdout: passedTests(parent.identity(), child.identity(), id)}),
			r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, docs))}),
		}
		for _, inv := range invocations {
			inv.Argv = append(inv.Argv, strictSubstitutions)
			if changed {
				inv.Argv = append(inv.Argv, baseFlag, plumbing.HEAD.String())
			}
		}
	}
	for _, route := range []comparisonInput{{flag: baseFlag + "=" + plumbing.HEAD.String()}, directory} {
		inv := r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: new("")})
		inv.Argv = append(inv.Argv, strictSubstitutions)
	}
}

func (r *entryScope) sharedVariables(tb testing.TB) {
	tb.Helper()
	namespace := r.app.Namespace
	input := Owner{Name: r.value, Namespace: namespace, Path: r.value}
	gate := Owner{Name: r.value + "-" + r.app.Name, Namespace: namespace, Path: r.value + "-" + r.app.Name}
	shared := r.value + "-" + r.peer.Name
	file := r.app.Name + ".yaml"
	roster := r.writeDependencyInputs(&input, &gate, shared, file)
	var before []map[string]any
	var deltas []string
	for i, value := range []string{r.app.Name, r.peer.Name} {
		target := path.Join(input.Path, file)
		settings := manifesttest.YAML(
			manifesttest.ConfigMap(namespace, input.Name, map[string]string{providerValue: value}),
		)
		if i == 0 {
			r.plan.Files[path.Join(repository, target)] = settings
		} else {
			r.edit(target, settings)
		}
		docs := make([]map[string]any, 0, len(roster)-1)
		for _, id := range roster {
			content, dir := value, shared
			switch id.Name {
			case r.app.Name:
				continue
			case input.Name:
				dir = input.Path
			case gate.Name, r.peer.Name:
				content = namespace
			}
			doc := configMapModel(id, id.Name, map[string]string{providerValue: content})
			if i == 1 && content == value {
				deltas = append(deltas, testutil.UnifiedResource(tb, dir, before[len(docs)], doc))
			}
			docs = append(docs, doc)
		}
		r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: new(documentStream(tb, docs))})
		before = docs
	}
	delta := strings.Join(deltas, "\n")
	r.committedChange(delta, roster...)
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb),
		&CLIProperty{Stdout: &delta},
	)
}

func (r *entryScope) writeDependencyInputs(input, gate *Owner, shared, file string) []manifest.NamedResource {
	namespace := r.app.Namespace
	files := map[string]string{}
	r.peer.Namespace = namespace
	prerequisites := []kustomizev1.DependencyReference{{Name: input.Name}, {Name: gate.Name}}
	marker := fluxKustomization(gate, manifest.BootstrapSourceID)
	marker.Spec.DependsOn = prerequisites[:1]
	parent := fluxKustomization(&r.app, manifest.BootstrapSourceID)
	parent.Spec.DependsOn = prerequisites
	declarations := []runtime.Object{
		fluxKustomization(input, manifest.BootstrapSourceID),
		marker,
		parent,
		fluxKustomization(&r.peer, manifest.BootstrapSourceID),
	}
	roster := make([]manifest.NamedResource, 0, len(r.allOwners)+len(prerequisites))
	for _, root := range []*Owner{input, gate, &r.app, &r.peer} {
		roster = append(roster, root.identity())
		files[path.Join(root.Path, kustFile)] = manifesttest.Resources(file)
	}
	var readers []runtime.Object
	files[path.Join(r.command.Entry, file)] = manifesttest.Manifests(declarations...)
	files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(file)
	for i := range r.allOwners {
		owner := r.allOwners[i]
		if owner.Name == r.app.Name || owner.Name == r.peer.Name {
			continue
		}
		owner.Namespace, owner.Path = namespace, shared
		roster = append(roster, owner.identity())
		reader := fluxKustomization(&owner, manifest.BootstrapSourceID)
		reader.Spec.DependsOn = prerequisites
		reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, input.Name)
		reader.Spec.PostBuild.Substitute = map[string]string{substitutionKey: owner.Name}
		readers = append(readers, reader)
	}
	files[path.Join(r.app.Path, file)] = manifesttest.Manifests(readers...)
	files[path.Join(shared, kustFile)] = manifesttest.Resources(file)
	files[path.Join(shared, file)] = manifesttest.YAML(
		manifesttest.ConfigMap(
			namespace,
			"${"+substitutionKey+"}",
			map[string]string{providerValue: "${" + providerValue + "}"},
		),
	)
	for _, owner := range []*Owner{gate, &r.peer} {
		files[path.Join(owner.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(namespace, owner.Name, map[string]string{providerValue: namespace}),
		)
	}
	copyFiles(r.plan.Files, repository, files)
	slices.SortFunc(roster, manifest.NamedResource.Compare)
	return roster
}

// A default expression in an ordering edge is literal. A post-build value
// supplied by the consumer or a different package cannot rewrite its own input.
func (r *entryScope) literalOrdering(tb testing.TB, layout uint64) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	app, peer := r.app, r.peer
	peer.Namespace = app.Namespace
	key := substitutionKey
	suffix := peer.Name
	fallback := ""
	if layout == literalDefault || layout == emittedDefault || layout == suppliedDefault {
		fallback = r.value + "-"
	}
	if layout == emptyDefault {
		suffix = ""
	}
	target := testutil.KustomizationID(app.Namespace, "${"+key+":-"+fallback+"}"+suffix)
	value := app.Name + "-"
	if layout == emittedDefault {
		value = fallback
	}
	peer.Name = value + peer.Name
	reader := fluxKustomization(&app, source)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: target.Name}}
	files := map[string]string{}
	outputs := publishedDocuments{}
	if layout != emptyDefault {
		publishMarker(files, &peer)
		files[path.Join(r.command.Entry, peer.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&peer, source))
		outputs[peer.identity()] = configMapModel(peer.identity(), peer.Name, nil)
	}
	if layout == emittedDefault || layout == suppliedDefault {
		parent := Owner{Name: r.value, Namespace: app.Namespace, Path: r.value}
		producer := fluxKustomization(&parent, source)
		producer.Spec.Patches = []fluxpatch.Patch{
			{
				Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: app.Name},
				Patch:  manifesttest.JSONPatch(patchAdd, dependencyPath, reader.Spec.DependsOn),
			},
		}
		outputs[parent.identity()] = parent.ownedDocument(tb, reader)
		reader.Spec.DependsOn = nil
		files[path.Join(r.command.Entry, parent.Name+".yaml")] = manifesttest.YAML(producer)
		files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(app.Name + ".yaml")
		files[path.Join(parent.Path, app.Name+".yaml")] = manifesttest.YAML(reader)
		if layout == suppliedDefault {
			extra := Owner{Name: r.peer.Name, Namespace: app.Namespace, Path: path.Join(parent.Path, r.peer.Name)}
			supplier := fluxKustomization(&extra, source)
			supplier.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: value}}
			files[path.Join(r.command.Entry, extra.Name+".yaml")] = manifesttest.YAML(supplier)
			publishMarker(files, &extra)
			outputs[extra.identity()] = configMapModel(extra.identity(), extra.Name, nil)
		}
	} else {
		reader.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: value}}
		files[path.Join(r.command.Entry, app.Name+".yaml")] = manifesttest.YAML(reader)
	}
	file := publishMarker(files, &app)
	copyFiles(r.plan.Files, repository, files)
	if layout != literalPrefix {
		file = ""
	}
	r.blockedDependency(tb, target, publishedStream(tb, outputs), file)
}

func (r *entryScope) blockedDependency(tb testing.TB, target manifest.NamedResource, stdout *string, file string) {
	tb.Helper()
	app := r.app
	failure := dependencyFailure{
		inputs:  []manifest.NamedResource{target},
		blocked: []string{app.identity().NamespacedName()},
	}
	err := failure.diagnostic("") + persistenceNotice() + failure.summary(1)
	r.build(nil, "", &CLIProperty{Code: 1, Stdout: stdout, Stderr: err})
	if file == "" {
		return
	}
	r.edit(
		file,
		manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: r.value})),
	)
	inv := r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(string), Stderr: err})
	route := comparisonInput{flag: baseFlag + "=HEAD"}
	inv.Argv = append(inv.Argv, route.flag)
	note := failedSnapshots(app.identity(), "dependencies failed: "+target.String()+": dependency not found")
	before := failure.diagnostic(sideOrig + " snapshot: ")
	current := failure.diagnostic(sideCurrent + " snapshot: ")
	const sides = 2
	both := before + current + persistenceNotice(suppressionMessage(&note)) + failure.summary(sides)
	r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Code: 1, Stdout: new(string), Stderr: both}).ProbeExits = [2]int{
		1,
		1,
	}
}

type publishedDocuments map[manifest.NamedResource]map[string]any

func publishedStream(tb testing.TB, outputs publishedDocuments) *string {
	tb.Helper()
	docs := make([]map[string]any, 0, len(outputs))
	for _, id := range slices.SortedFunc(maps.Keys(outputs), manifest.NamedResource.Compare) {
		docs = append(docs, outputs[id])
	}
	return new(documentStream(tb, docs))
}

func publishMarker(files map[string]string, app *Owner) string {
	file := app.Name + ".yaml"
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
	item := path.Join(app.Path, file)
	files[item] = manifesttest.YAML(manifesttest.ConfigMap(app.Namespace, app.Name, nil))
	return item
}

func (r *entryScope) directOrdering(tb testing.TB) {
	tb.Helper()
	app, dep := &r.app, &r.peer
	dep.Namespace = app.Namespace
	unrelated := Owner{Name: r.value, Namespace: app.Namespace, Path: r.value}
	files := map[string]string{}
	docs := publishedDocuments{}
	self := fluxKustomization(app, manifest.BootstrapSourceID)
	target := fluxKustomization(dep, manifest.BootstrapSourceID)
	peer := fluxKustomization(&unrelated, manifest.BootstrapSourceID)
	key := substitutionKey
	self.Spec.DependsOn = []kustomizev1.DependencyReference{
		{
			Name: dep.Name,
			ReadyExpr: fmt.Sprintf(
				"self.spec.postBuild.substitute.%[1]s.startsWith(dep.spec.postBuild.substitute.%[1]s) && dep.metadata.generation == dep.status.observedGeneration",
				key,
			),
		},
	}
	target.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: r.value}}
	for _, id := range []*Owner{dep, &unrelated} {
		publishMarker(files, id)
		docs[id.identity()] = configMapModel(id.identity(), id.Name, nil)
	}
	declaration := path.Join(r.command.Entry, app.Name+".yaml")
	version := func(token string) map[string]any {
		val := r.value + "-" + token
		self.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: val}}
		return configMapModel(app.identity(), app.Name, map[string]string{providerValue: val})
	}
	original := version(dep.Name)
	docs[app.identity()] = original
	files[declaration] = manifesttest.YAML(self)
	files[path.Join(r.command.Entry, dep.Name+".yaml")] = manifesttest.Manifests(target, peer)
	input := publishMarker(files, app)
	files[input] = manifesttest.YAML(
		manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: "${" + key + "}"}),
	)
	copyFiles(r.plan.Files, repository, files)
	r.build(nil, "", &CLIProperty{Stdout: publishedStream(tb, docs)})
	current := version(app.Name)
	r.edit(declaration, manifesttest.YAML(self))
	route := comparisonInput{flag: baseFlag + "=HEAD"}
	inv := r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{current}))})
	inv.Argv = append(inv.Argv, route.flag)
	delta := testutil.UnifiedResource(tb, app.Path, original, current)
	r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
	var result strings.Builder
	for _, id := range slices.SortedFunc(maps.Keys(docs), manifest.NamedResource.Compare) {
		if id == app.identity() {
			result.WriteString(passedRows(id))
		} else {
			fmt.Fprintf(&result, "  ‒  %s  %s  unchanged\n", id.Kind, id.NamespacedName())
		}
	}
	step := r.command.step(testVerb, cliScope{})
	step.Invoke.Argv = append(step.Invoke.Argv, route.flag)
	r.invoke(step, &CLIProperty{Stdout: new("\n" + result.String() + "\n  ✓ 1 passed · 2 skipped   <DUR>\n")})
}

func (r *entryScope) indexedOrdering(tb testing.TB, suspended bool) {
	tb.Helper()
	app, dep := r.app, r.peer
	app.Namespace = app.Name
	dep.Namespace = app.Namespace
	source := manifest.BootstrapSourceID
	parent := Owner{Name: r.value, Namespace: system, Path: r.value}
	indexer := Owner{Name: r.peer.Name, Namespace: system, Path: path.Join(parent.Path, r.peer.Name)}
	extra := Owner{Name: r.peer.Name + "-" + r.app.Name, Namespace: app.Namespace, Path: path.Join(r.value, r.app.Name)}
	producer, index := fluxKustomization(&parent, source), fluxKustomization(&indexer, source)
	index.Spec.Suspend = suspended
	settings := manifesttest.ConfigMap(app.Namespace, r.value, map[string]string{substitutionKey: dep.Name})
	self, target := fluxKustomization(&app, source), fluxKustomization(&dep, source)
	key := providerValue
	self.Spec.DependsOn = []kustomizev1.DependencyReference{
		{
			Name: dep.Name,
			ReadyExpr: fmt.Sprintf(
				"self.metadata.namespace == '%s' && self.metadata.namespace == dep.metadata.namespace && self.spec.postBuild.substitute.%s == dep.spec.postBuild.substitute.%s",
				app.Namespace,
				key,
				key,
			),
		},
	}
	self.Spec.TargetNamespace = app.Namespace
	self.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, settings.Name)
	self.Spec.PostBuild.Substitute = map[string]string{key: r.value}
	target.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{key: r.value}}
	producer.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: app.Name},
			Patch:  manifesttest.JSONPatch("replace", "/spec/postBuild/substitute/"+key, r.value),
		},
	}
	published := parent.ownedDocument(tb, self)
	self.Namespace = system
	self.Spec.PostBuild.Substitute[key] = dep.Name
	file := app.Name + ".yaml"
	depFile := path.Join(indexer.Path, file)
	files := map[string]string{
		path.Join(parent.Path, kustFile): manifesttest.YAML(
			types.Kustomization{Resources: []string{file}, Namespace: app.Namespace},
		),
		path.Join(parent.Path, file):      manifesttest.YAML(self),
		path.Join(indexer.Path, kustFile): manifesttest.Resources(file),
		depFile:                           manifesttest.YAML(target),
		path.Join(r.command.Entry, file): manifesttest.Manifests(
			producer,
			index,
			settings,
			fluxKustomization(&extra, source),
		),
	}
	publishMarker(files, &dep)
	publishMarker(files, &extra)
	input := publishMarker(files, &app)
	output := manifesttest.ConfigMap(
		"",
		app.Name,
		map[string]string{providerValue: "${" + key + "}-${" + substitutionKey + "}", substitutionKey: dep.Name},
	)
	files[input] = manifesttest.YAML(output)
	copyFiles(r.plan.Files, repository, files)
	docs := publishedDocuments{parent.identity(): published}
	if suspended {
		docs[extra.identity()] = configMapModel(extra.identity(), extra.Name, nil)
		failure := dependencyFailure{
			inputs:  []manifest.NamedResource{dep.identity()},
			blocked: []string{app.identity().NamespacedName()},
		}
		orphan := fmt.Sprintf(
			"[%s] %s %s: resource orphaned\n      %s, dependencies failed: %s: declaration not emitted",
			manifest.WarnOrphanedResource,
			manifest.KindKustomization,
			dep.identity().NamespacedName(),
			depFile,
			indexer.identity(),
		)
		r.build(
			nil,
			"",
			&CLIProperty{
				Code:   1,
				Stdout: publishedStream(tb, docs),
				Stderr: failure.diagnostic("") + persistenceNotice(orphan) + failure.summary(1),
			},
		)
		return
	}
	output.Data[substitutionKey] = app.Name
	r.edit(input, manifesttest.YAML(output))
	output.Data[providerValue] = r.value + "-" + dep.Name
	docs[app.identity()] = configMapModel(app.identity(), app.Name, output.Data)
	inv := r.build(nil, "", &CLIProperty{Stdout: publishedStream(tb, docs)})
	inv.Argv = append(inv.Argv, baseFlag+"=HEAD")
}

func (r *entryScope) producedOrdering(tb testing.TB, seed, mode uint64) {
	tb.Helper()
	external := mode == publishedSourceInterval || mode == publishedSourceSubstitution
	substitute := mode == publishedSourceSubstitution || mode == publishedGateSubstitution
	app, producer := r.app, r.peer
	reader := fluxKustomization(&app, manifest.BootstrapSourceID)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: producer.Name}}
	var warnings []string
	var remote manifest.NamedResource
	if external {
		remote = repositorySource(seed)
		remote.Name, remote.Namespace = producer.Name, app.Namespace
		warnings = externalSnapshotWarnings(app.identity(), remote)
	}
	docs := publishedDocuments{}
	declarations := r.publishPrerequisite(tb, reader, remote, docs)
	prior := declarations[app.identity()]
	before := configMapModel(app.identity(), app.Name, map[string]string{providerValue: producer.Name})
	docs[app.identity()] = before
	r.fullDependency(tb, docs, declarations)
	if substitute {
		reader.Spec.PostBuild.Substitute[substitutionKey] = app.Name
	} else {
		reader.Spec.Interval.Duration += time.Minute
	}
	r.edit(path.Join(r.command.Entry, app.Name+".yaml"), manifesttest.YAML(reader))
	declarations[app.identity()] = modeledObject(reader)
	after := configMapModel(
		app.identity(),
		app.Name,
		map[string]string{providerValue: reader.Spec.PostBuild.Substitute[substitutionKey]},
	)
	docs[app.identity()] = after
	r.fullDependency(tb, docs, declarations)
	route := comparisonInput{flag: baseFlag + "=HEAD"}
	changed := *publishedStream(tb, declarations)
	current := declarations[app.identity()]
	if substitute {
		changed = documentStream(tb, []map[string]any{after}) + changed
	}
	inv := r.build(nil, "", &CLIProperty{Stdout: &changed})
	inv.Argv = append(inv.Argv, route.flag)
	if substitute {
		delta := testutil.UnifiedResource(
			tb,
			r.command.Entry,
			prior,
			current,
		) + "\n" + testutil.UnifiedResource(
			tb,
			app.Path,
			before,
			after,
		)
		r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
		return
	}
	r.intervalEdit(tb, prior, current, warnings)
}

func (r *entryScope) intervalEdit(tb testing.TB, prior, current map[string]any, warnings []string) {
	tb.Helper()
	parent := diff.Parent{Path: r.command.Entry}
	report := diffReport{
		Changes:    []diff.Change{documentChange(&parent, prior, current)},
		Suppressed: []diff.Suppression{},
	}
	route := comparisonInput{flag: baseFlag + "=HEAD"}
	cmd := r.command
	cmd.Target, cmd.Scope = "ks", cliScope{Name: r.app.Name, Namespace: r.app.Namespace}
	err := persistenceNotice(warnings...)
	for range 2 {
		r.invoke(r.command.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report), Stderr: err})
		r.invoke(cmd.diff(route, diffVerb), &CLIProperty{Stdout: new(string), Stderr: err})
	}
}

func (r *entryScope) fullDependency(tb testing.TB, docs, declarations publishedDocuments) {
	tb.Helper()
	stream := *publishedStream(tb, docs) + *publishedStream(tb, declarations)
	r.build(nil, "", &CLIProperty{Stdout: &stream})
	r.build(&r.app, "", &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{docs[r.app.identity()]}))})
}

func (r *entryScope) publishPrerequisite(
	tb testing.TB,
	reader *kustomizev1.Kustomization,
	remote manifest.NamedResource,
	docs publishedDocuments,
) publishedDocuments {
	tb.Helper()
	source := manifest.BootstrapSourceID
	app, producer := r.app, r.peer
	producer.Namespace = app.Namespace
	other := Owner{Name: r.value, Namespace: app.Namespace, Path: r.value}
	files := map[string]string{}
	publishMarker(files, &other)
	docs[other.identity()] = configMapModel(other.identity(), other.Name, nil)
	packageFile := producer.Name + ".yaml"
	packageIndex := nativeKustomization([]string{packageFile})
	service := manifesttest.ConfigMap(
		app.Namespace,
		app.Name,
		map[string]string{providerValue: "${" + substitutionKey + "}"},
	)
	workload := map[string]string{}
	workload[publishMarker(workload, &app)] = manifesttest.YAML(service)
	if remote.Name != "" {
		git := gitRepository(remote, gitURL(remote, "git"), &sourcev1.GitRepositoryRef{Branch: app.Name})
		publishGit(r.plan, git, plumbing.NewBranchReferenceName(app.Name), nil)
		copyFiles(r.plan.Files, remote.Name, workload)
		files[path.Join(producer.Path, packageFile)] = manifesttest.YAML(git)
		docs[producer.identity()] = producer.ownedDocument(tb, git)
		reader.Spec.SourceRef = manifesttest.GitSource("", git.Name)
	} else {
		maps.Copy(files, workload)
		gate := Owner{Name: app.Name, Namespace: app.Namespace, Path: path.Join(other.Path, producer.Name)}
		dependency := fluxKustomization(&gate, source)
		files[path.Join(producer.Path, packageFile)] = manifesttest.YAML(dependency)
		packageIndex.NamePrefix = producer.Name + "-"
		packageIndex.NameSuffix = "-" + r.value
		gate.Name = packageIndex.NamePrefix + gate.Name + packageIndex.NameSuffix
		dependency.Name = gate.Name
		reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: gate.Name}}
		docs[producer.identity()] = producer.ownedDocument(tb, dependency)
		docs[gate.identity()] = configMapModel(gate.identity(), gate.Name, nil)
		publishMarker(files, &gate)
	}
	files[path.Join(producer.Path, kustFile)] = manifesttest.YAML(packageIndex)
	members := []*kustomizev1.Kustomization{
		reader,
		fluxKustomization(&producer, source),
		fluxKustomization(&other, source),
	}
	declarations := make(publishedDocuments, len(members))
	paths := make([]string, len(members))
	for i, member := range members {
		paths[i] = member.Name + ".yaml"
		files[path.Join(r.command.Entry, paths[i])] = manifesttest.YAML(member)
		declarations[testutil.KustomizationID(member.Namespace, member.Name)] = modeledObject(member)
	}
	files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(paths...)
	copyFiles(r.plan.Files, repository, files)
	return declarations
}
