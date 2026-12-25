package fluxgen

import (
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/testfixture"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (n *partition) syncPackage(tb testing.TB, instance *fluxopv1.FluxInstance, dir string, classic bool) string {
	tb.Helper()
	git, sync := syncResources(instance, &n.app, n.source)
	name := instance.Name + ".yaml"
	body := manifesttest.Manifests(instance)
	if classic {
		body = manifesttest.Manifests(git, sync)
		n.state.docs = n.app.ownedDocuments(tb, git, sync)
	} else {
		n.state.docs = []map[string]any{n.app.ownedDocument(tb, instance), syncDeclaration(git), syncDeclaration(sync)}
	}
	n.state.files = map[string]string{
		path.Join(dir, name):     body,
		path.Join(dir, kustFile): manifesttest.Resources(name),
	}
	return name
}

func (r *entryScope) clusterBuilders(tb testing.TB, layout uint64) {
	tb.Helper()
	roots := r.clusterRoots()
	entry := r.command.Entry
	cmd := r.command
	cmd.Entry, cmd.Format = ".", jsonFormat
	nested := layout != partitionAuthoredParent
	if nested {
		roots = []string{path.Join(entry, roots[0])}
	}
	nodes := make([]*partition, len(roots))
	files := map[string]string{}
	for i, root := range roots {
		source := manifest.BootstrapSourceID
		dir, name := path.Join(root, system), source.Name
		if !nested {
			dir, name, source.Name = root, root, r.value+"-"+root
		}
		n := &partition{root: root, app: Owner{Name: name, Namespace: system, Path: root}, source: source}
		nodes[i] = n
		instance := syncInstance(r.plan, source, "./"+root)
		file := n.syncPackage(tb, instance, dir, layout != partitionInstanceBuilder)
		marker := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: root})
		member := marker.Name + ".yaml"
		n.state.files[path.Join(root, member)] = manifesttest.Manifests(marker)
		n.state.docs = append(n.app.ownedDocuments(tb, marker), n.state.docs...)
		if !nested {
			n.state.files[path.Join(root, kustFile)] = manifesttest.Resources(file, member)
		}
		maps.Copy(files, n.state.files)
	}
	if !nested {
		files[kustFile] = manifesttest.Resources(roots...)
	}
	copyFiles(r.plan.Files, repository, files)
	if layout == partitionClassicBuilder {
		r.edit(path.Join(roots[0], kustFile), manifesttest.Resources(system, r.app.Name+".yaml"))
	}
	r.buildClusters(tb, &cmd, nodes)
	if nested {
		cmd.Entry = roots[0]
		r.buildClusters(tb, &cmd, nodes)
	}
	if layout == partitionClassicBuilder {
		r.rootChanges(tb, []diff.Change{})
	}
}

func (r *entryScope) rootChanges(tb testing.TB, changes []diff.Change) {
	tb.Helper()
	cmd := r.command
	cmd.Entry = "."
	report := diffReport{Changes: changes, Suppressed: []diff.Suppression{}}
	r.invoke(cmd.diff(baseRoute(), jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, report)})
}

func (a *Owner) changedObject(tb testing.TB, before, after runtime.Object) diff.Change {
	tb.Helper()
	parent := diff.Parent{NamedResource: a.identity(), Path: a.Path}
	return documentChange(&parent, a.ownedDocument(tb, before), a.ownedDocument(tb, after))
}

func (r *entryScope) clusterValues(tb testing.TB, classic bool) {
	tb.Helper()
	root := path.Join(r.command.Entry, r.app.Name)
	source := manifest.BootstrapSourceID
	n := partition{root: root, app: Owner{Name: source.Name, Namespace: system, Path: root}, source: source}
	instance := syncInstance(r.plan, source, "./"+root)
	app := r.app
	app.Namespace = system
	reader := fluxKustomization(&app, source)
	supply := manifesttest.SubstituteFrom(manifest.KindConfigMap, r.peer.Name)
	if classic {
		reader.Spec.Components = []string{relativeTo(tb, app.Path, r.peer.Path)}
		reader.Spec.PostBuild = supply
	} else {
		patch := fluxpatch.Patch{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization},
			Patch:  addPatch("/spec/postBuild", supply),
		}
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
			Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: n.app.Name},
			Patch:  addPatch("/spec/patches", []fluxpatch.Patch{patch}),
		}}}
	}
	n.syncPackage(tb, instance, path.Join(root, system), classic)
	files := n.state.files
	files[path.Join(root, reader.Name+".yaml")] = manifesttest.Manifests(reader)
	file := r.value + ".yaml"
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(file)
	literal := "${" + substitutionKey + "}"
	work := manifesttest.ConfigMap(
		r.app.Namespace,
		r.value,
		map[string]string{providerValue: r.app.Name + "-" + literal},
	)
	member := path.Join(app.Path, file)
	files[member] = manifesttest.Manifests(work)
	input := manifesttest.ConfigMap(system, r.peer.Name, map[string]string{substitutionKey: r.peer.Name})
	edit := input.DeepCopy()
	edit.Data[substitutionKey] = r.value
	location := path.Join(root, input.Name+".yaml")
	next := manifesttest.Manifests(edit)
	oldValue, newValue := r.app.Name+"-"+r.peer.Name, r.app.Name+"-"+r.value
	if classic {
		recipe := nativeKustomization([]string{system, reader.Name + ".yaml"})
		recipe.ConfigMapGenerator = []types.ConfigMapArgs{
			{Name: input.Name, Namespace: system, LiteralSources: []string{substitutionKey + "=" + r.peer.Name}},
		}
		recipe.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		files[path.Join(root, kustFile)] = manifesttest.YAML(recipe)
		component := nativeKustomization([]string{file})
		component.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.YAML(component)
		location = path.Join(r.peer.Path, file)
		files[location] = files[member]
		files[member] = manifesttest.Manifests(manifesttest.ConfigMap(r.app.Namespace, r.app.Name, nil))
		work.Data[providerValue] = r.value + "-" + literal
		next = manifesttest.Manifests(work)
		newValue = r.value + "-" + r.peer.Name
	} else {
		files[location] = manifesttest.Manifests(input)
	}
	copyFiles(r.plan.Files, repository, files)
	r.edit(location, next)
	work.Data[providerValue] = oldValue
	after := work.DeepCopy()
	after.Data[providerValue] = newValue
	changes := []diff.Change{app.changedObject(tb, work, after)}
	if !classic {
		changes = append(changes, n.app.changedObject(tb, input, edit))
	}
	r.rootChanges(tb, changes)
}

func (r *entryScope) clusterMarker(owner *Owner) *corev1.ConfigMap {
	return manifesttest.ConfigMap(r.app.Namespace, owner.Name, map[string]string{providerValue: owner.Path})
}

func (r *entryScope) sharedApplication(tb testing.TB, classic bool) {
	tb.Helper()
	app, workload := r.app, r.peer
	app.Namespace, workload.Namespace, workload.Name = system, system, r.value
	source, alias := manifest.BootstrapSourceID, manifest.BootstrapSourceID
	alias.Name = r.peer.Name
	shared := fluxKustomization(&workload, alias)
	attach := fluxKustomization(&app, alias)
	child := app.ownedDocument(tb, shared)
	data := r.clusterMarker(&workload)
	payload := workload.ownedDocument(tb, data)
	member := r.value + ".yaml"
	files := map[string]string{
		path.Join(app.Path, kustFile):      manifesttest.Resources(member),
		path.Join(app.Path, member):        manifesttest.Manifests(shared),
		path.Join(workload.Path, kustFile): manifesttest.Resources(member),
		path.Join(workload.Path, member):   manifesttest.Manifests(data),
	}
	roots := r.clusterRoots()
	nodes := make([]*partition, len(roots))
	for i, folder := range roots {
		root := path.Join(folder, path.Base(r.command.Entry))
		n := &partition{root: root, app: Owner{Name: source.Name, Namespace: system, Path: root}, source: source}
		nodes[i] = n
		instance := syncInstance(r.plan, source, "./"+root)
		git := gitRepository(alias, instance.Spec.Sync.URL, nil)
		file := n.syncPackage(tb, instance, root, classic)
		marker := r.clusterMarker(&n.app)
		children := app.Name + ".yaml"
		n.state.files[path.Join(root, kustFile)] = manifesttest.Resources(file, member, children)
		n.state.files[path.Join(root, member)] = manifesttest.Manifests(marker)
		n.state.files[path.Join(root, children)] = manifesttest.Manifests(git, attach)
		docs := slices.Concat(n.state.docs, n.app.ownedDocuments(tb, git, attach, marker))
		sortDocuments(docs)
		n.state.docs = append(append([]map[string]any{child}, docs...), payload)
		maps.Copy(files, n.state.files)
	}
	copyFiles(r.plan.Files, repository, files)
	cmd := r.command
	cmd.Entry, cmd.Format = ".", jsonFormat
	r.buildClusters(tb, &cmd, nodes)
	for i, n := range nodes {
		cmd.Entry = roots[i]
		if !classic {
			r.invoke(cmd.build(), &CLIProperty{Stdout: jsonOutput(tb, []map[string]any{child, payload})})
			cmd.Entry = n.root
		}
		r.buildClusters(tb, &cmd, nodes[i:i+1])
	}
	r.sharedChanges(tb, nodes, &workload)
}

func (r *entryScope) sharedChanges(tb testing.TB, nodes []*partition, workload *Owner) {
	tb.Helper()
	cmd := r.command
	cmd.Entry = "."
	route := baseRoute()
	for i := range len(nodes) + 1 {
		owner := workload
		if i < len(nodes) {
			owner = &nodes[i].app
		}
		old := r.clusterMarker(owner)
		next := old.DeepCopy()
		next.Data[providerValue] = r.value
		file := path.Join(owner.Path, r.value+".yaml")
		r.edit(file, manifesttest.Manifests(next))
		change := owner.changedObject(tb, old, next)
		groups := make([]ChangeGroup, len(nodes))
		for j, n := range nodes {
			groups[j] = ChangeGroup{Cluster: n.root, Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
			if i == j || owner == workload {
				groups[j].Changes = []diff.Change{change}
			}
		}
		r.invoke(
			cmd.diff(route, jsonFormat),
			&CLIProperty{Stdout: jsonOutput(tb, groups), Stderr: persistenceNotice() + partitionSummary(nodes)},
		)
		if owner != workload {
			r.edit(file, manifesttest.Manifests(old))
		}
	}
}

func (r *entryScope) clusterRefs(tb testing.TB) {
	tb.Helper()
	tag := plumbing.NewTagReferenceName(r.value).String()
	source := repositorySource(*r.plan.Schema.Source.Seed)
	app := r.app
	app.Namespace = system
	marker := r.value + ".yaml"
	roots := r.clusterRoots()
	files := map[string]string{}
	primary, leaves := make([]map[string]any, len(roots)), make([]map[string]any, len(roots))
	for i, root := range roots {
		dir := path.Join(app.Path, root)
		owner := Owner{Name: r.value + "-" + root, Namespace: system, Path: path.Join(dir, r.peer.Name)}
		item := r.clusterMarker(&owner)
		files[path.Join(dir, marker)] = manifesttest.Manifests(fluxKustomization(&owner, source))
		files[path.Join(owner.Path, marker)] = manifesttest.Manifests(item)
		primary[i], leaves[i] = app.ownedDocument(tb, item), owner.ownedDocument(tb, item)
	}
	nodes := make([]*partition, len(roots))
	var conflicts, qualified []string
	for i, folder := range roots {
		root := path.Join(folder, path.Base(r.command.Entry))
		owner := Owner{Name: source.Name, Namespace: system, Path: root}
		instance := syncInstance(r.plan, source, "./"+root)
		if i == 0 {
			instance.Spec.Sync.Ref = tag
		}
		git, _ := syncResources(instance, &owner, source)
		attach := fluxKustomization(&app, source)
		input := r.clusterMarker(&owner)
		input.Data[providerValue] = folder
		files[path.Join(root, kustFile)] = manifesttest.Resources(marker)
		files[path.Join(root, marker)] = manifesttest.Manifests(instance, attach, input)
		docs := slices.Concat(primary, []map[string]any{owner.ownedDocument(tb, input), syncDeclaration(git)}, leaves)
		nodes[i] = &partition{root: root, app: owner, source: source, state: packageState{docs: docs}}
		if i == 0 {
			for _, doc := range owner.ownedDocuments(tb, input, instance, attach) {
				id := manifest.DocIdentity(doc)
				warning := entryConflict(owner.identity(), root, "", id)
				conflicts = append(conflicts, warning)
				qualified = append(qualified, strings.Replace(warning, id.Kind+" ", id.Kind+" "+root+": ", 1))
			}
		}
	}
	copyFiles(r.plan.Files, repository, files)
	schema := &r.plan.Schema
	schema.Commits[0].Refs = []string{tag}
	schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, "", 1))
	schema.Case.Setup = []testfixture.Operation{
		{Commit: headCommit},
		{Ref: &testfixture.Reference{Repository: repository, Name: plumbing.Main.String(), Commit: headCommit}},
	}
	cmd := r.command
	cmd.Entry, cmd.Format, cmd.Only.Argument = ".", yamlFormat, new(manifest.KindConfigMap+","+source.Kind)
	r.buildClusters(tb, &cmd, nodes, qualified...)
	for i, n := range nodes {
		cmd.Entry = n.root
		r.buildClusters(tb, &cmd, nodes[i:i+1], conflicts...)
		conflicts = nil
	}
}

func (r *cliRun) buildClusters(tb testing.TB, cmd *cliChoice, nodes []*partition, warnings ...string) {
	tb.Helper()
	r.invoke(
		cmd.build(),
		&CLIProperty{
			Stdout: partitionDocuments(tb, nodes, false, cmd.Format),
			Stderr: persistenceNotice(warnings...) + partitionSummary(nodes),
		},
	)
}

func (r *entryScope) sharedMember(tb testing.TB) {
	tb.Helper()
	roots := r.clusterRoots()
	source := repositorySource(*r.plan.Schema.Source.Seed)
	member := Owner{Name: roots[1], Namespace: system, Path: r.peer.Path}
	bridge := Owner{Name: roots[0], Namespace: system, Path: path.Join(roots[1], r.value)}
	child := fluxKustomization(&member, source)
	attach := fluxKustomization(&bridge, source)
	shared := r.clusterMarker(&member)
	payload := member.ownedDocument(tb, shared)
	file := r.value + ".yaml"
	files := map[string]string{
		path.Join(member.Path, kustFile): manifesttest.Resources(file),
		path.Join(member.Path, file):     manifesttest.Manifests(shared),
		path.Join(bridge.Path, kustFile): manifesttest.Resources(file),
		path.Join(bridge.Path, file):     manifesttest.Manifests(child),
	}
	nodes := make([]*partition, len(roots))
	git := gitRepository(source, r.plan.Schema.Repositories[0].Remotes[0].URL, nil)
	for i, folder := range roots {
		owner := Owner{Name: r.value + "-" + folder, Namespace: system, Path: folder}
		if i != 0 {
			owner.Path = r.app.Path
		}
		sync := fluxKustomization(&owner, source)
		n := &partition{root: folder, source: source, app: owner}
		nodes[i] = n
		if i == 0 {
			files[path.Join(folder, kustFile)] = manifesttest.Resources(file)
			files[path.Join(folder, file)] = manifesttest.Manifests(git, sync, attach)
			n.state.docs = append(
				[]map[string]any{bridge.ownedDocument(tb, child), payload},
				owner.ownedDocuments(tb, git, attach, sync)...)
		} else {
			private := r.clusterMarker(&owner)
			files[path.Join(folder, kustFile)] = manifesttest.Resources(file, r.value)
			files[path.Join(folder, file)] = manifesttest.Manifests(git, sync)
			files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
			files[path.Join(owner.Path, file)] = manifesttest.Manifests(private)
			n.state.docs = []map[string]any{
				payload,
				owner.ownedDocument(tb, private),
				modeledObject(git),
				modeledObject(child),
				modeledObject(sync),
			}
		}
	}
	copyFiles(r.plan.Files, repository, files)
	cmd := r.command
	cmd.Entry, cmd.Format = ".", jsonFormat
	r.buildClusters(tb, &cmd, nodes)
}
