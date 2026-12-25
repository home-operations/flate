package fluxgen

import (
	"math/rand/v2"
	"path"
	"slices"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	installerGitIgnore = 1 << iota
	installerSourceIgnore
	installerSpecIgnore
	// InstallerIgnorePolicies covers independent Git, source and spec ignore rules.
	InstallerIgnorePolicies
)

type installerDeclaration int

const (
	installerProvider installerDeclaration = iota
	installerInline
	installerDirect
	installerDeclarations
)

type installerChild struct {
	Owner      Owner
	Parent     Owner
	Source     manifest.NamedResource
	Dependency string
	Inline     bool
}

type installerGraph struct {
	app, manager, installer Owner
	children                []installerChild
	declaration             installerDeclaration
}

// GenerateInstallerChain draws a rooted graph of installer and workload declarations.
func GenerateInstallerChain(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	policy := seed % InstallerIgnorePolicies
	r := newEntryScope(seed, policy)
	r.command.cache = ""
	source := manifest.BootstrapSourceID
	graph := installerGraph{app: r.app, manager: r.peer}
	graph.app.Namespace, graph.manager.Namespace = system, system
	const stream = 24
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // A fixed stream makes the installer graph replayable.
	count := rng.IntN(len(r.allOwners) - 1)
	graph.declaration = installerDeclaration(rng.IntN(int(installerDeclarations)))
	alias := repositorySource(seed)
	graph.drawChildren(rng, count, r.allOwners, alias)
	instance := syncInstance(r.plan, source, r.command.Entry)
	instance.Spec.Sync.Name = ""
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version: fluxVersion, Registry: r.value + ".invalid/" + graph.app.Name,
	}
	graph.installer = Owner{
		Name: r.value + "-" + instance.Name, Namespace: system, Path: path.Join(instance.Name, graph.manager.Name),
	}
	payload := manifesttest.ConfigMap(r.app.Namespace, graph.app.Name, map[string]string{providerValue: r.value})
	files := map[string]string{
		path.Join(graph.app.Path, graph.app.Workload.File): manifesttest.YAML(payload),
	}
	r.installerIgnores(files, instance, policy)
	files[path.Join(graph.installer.Path, instance.Name+".yaml")] = manifesttest.YAML(instance)
	stderr := r.installerEntry(files, &graph)
	docs := slices.Concat(
		[]map[string]any{graph.app.ownedDocument(tb, payload), graph.installer.ownedDocument(tb, instance)},
		r.writeInstallerChildren(tb, files, &graph, alias),
	)
	copyFiles(r.plan.Files, repository, files)
	filter := ""
	if len(graph.children) > 0 {
		filters := [...]string{manifest.KindConfigMap, fluxopv1.FluxInstanceKind}
		filter = filters[rng.IntN(len(filters))]
	}
	r.plan.Schema.Source.Choices = manifesttest.JSON(map[string]any{
		appName:       graph.app,
		"manager":     graph.manager,
		"entry":       r.command.Entry,
		"installer":   graph.installer,
		"children":    graph.children,
		"policy":      policy,
		"declaration": graph.declaration,
		"filter":      filter,
		providerValue: r.value,
	}).Raw
	r.build(nil, manifest.KindConfigMap+","+fluxopv1.FluxInstanceKind, &CLIProperty{Documents: docs, Stderr: stderr})
	if filter != "" {
		filtered := make([]map[string]any, 0, len(docs))
		for _, doc := range docs {
			if manifest.DocKind(doc) == filter {
				filtered = append(filtered, doc)
			}
		}
		r.build(nil, filter, &CLIProperty{Documents: filtered, Stderr: stderr})
	}
	return r.plan, r.want
}

func (r *entryScope) installerIgnores(files map[string]string, instance *fluxopv1.FluxInstance, policy uint64) {
	ignore := "/" + r.value + ".md\n"
	if policy&installerGitIgnore != 0 {
		files[".gitignore"] = r.value + "/\n"
	}
	if policy&installerSourceIgnore != 0 {
		files[".sourceignore"] = ignore
	}
	if policy&installerSpecIgnore != 0 {
		source := manifest.BootstrapSourceID
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
			Target: &fluxpatch.Selector{Kind: source.Kind, Name: source.Name},
			Patch:  addPatch("/spec/ignore", ignore),
		}}}
	}
}

func (r *entryScope) installerEntry(files map[string]string, graph *installerGraph) string {
	entry := r.command.Entry
	source := manifest.BootstrapSourceID
	source.Namespace = ""
	app, manager, installer := &graph.app, &graph.manager, &graph.installer
	work, manage := fluxKustomization(app, source), fluxKustomization(manager, source)
	apply := fluxKustomization(installer, source)
	input := manifesttest.SetInput(map[string]any{providerValue: r.value})
	set := operatorSetObject(manager.Name, system)
	var stderr string
	if graph.declaration == installerProvider {
		provider := staticProvider(r.value, system, input)
		provider.Labels = map[string]string{manager.Name: app.Name}
		set.Spec.InputsFrom = []fluxopv1.InputProviderReference{selectedProviders(provider.Labels)}
		apply.Name = "<< inputs.provider.name >>-" + fluxopv1.DefaultInstanceName
		layers := operatorSetObject(app.Name, system)
		layers.Spec.Inputs = []fluxopv1.ResourceSetInput{input}
		layers.Spec.ResourcesTemplate = manifesttest.Manifests(work, manage)
		files[path.Join(entry, provider.Name+".yaml")] = manifesttest.YAML(provider)
		files[path.Join(entry, layers.Name+".yaml")] = manifesttest.YAML(layers)
		files[path.Join(entry, kustFile)] = manifesttest.Resources(provider.Name+".yaml", layers.Name+".yaml")
		sync := (&Owner{Name: source.Name, Namespace: system}).identity()
		stderr = warningNotice(
			entryConflict(sync, entry, "", manifest.DocIdentity(manifesttest.Document(layers))),
			entryConflict(sync, entry, "", manifest.DocIdentity(manifesttest.Document(provider))),
		)
	} else {
		files[path.Join(entry, app.Name+".yaml")] = manifesttest.YAML(work)
		files[path.Join(entry, manager.Name+".yaml")] = manifesttest.YAML(manage)
		set.Spec.Inputs = []fluxopv1.ResourceSetInput{input}
		if graph.declaration == installerInline {
			apply.Name = inputValue + "-" + fluxopv1.DefaultInstanceName
		}
	}
	member := path.Join(manager.Path, manager.Workload.File)
	if graph.declaration == installerDirect {
		files[member] = manifesttest.YAML(apply)
	} else {
		set.Spec.ResourcesTemplate = manifesttest.YAML(apply)
		files[member] = manifesttest.YAML(set)
	}
	return stderr
}

func (g *installerGraph) drawChildren(rng *rand.Rand, count int, owners []Owner, alias manifest.NamedResource) {
	g.children = make([]installerChild, 0, count)
	if count == 0 {
		return
	}
	candidates := slices.DeleteFunc(slices.Clone(owners), func(owner Owner) bool {
		return owner.Name == g.app.Name || owner.Name == g.manager.Name
	})
	rng.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	parents := []Owner{g.manager}
	dependencies := []string{g.app.Name, g.manager.Name}
	bootstrap := manifest.BootstrapSourceID
	bootstrap.Namespace = ""
	sources := [...]manifest.NamedResource{bootstrap, alias}
	for _, owner := range candidates[:count] {
		owner.Namespace = system
		parent := parents[rng.IntN(len(parents))]
		child := installerChild{
			Owner: owner, Parent: parent, Source: sources[rng.IntN(len(sources))], Inline: rng.Uint64()&1 == 0,
		}
		if rng.Uint64()&1 == 0 {
			child.Dependency = dependencies[rng.IntN(len(dependencies))]
		}
		if parent.Name == g.manager.Name {
			parents = append(parents, owner)
		}
		dependencies = append(dependencies, owner.Name)
		g.children = append(g.children, child)
	}
}

func (r *entryScope) writeInstallerChildren(
	tb testing.TB, files map[string]string, graph *installerGraph, alias manifest.NamedResource,
) []map[string]any {
	tb.Helper()
	docs := make([]map[string]any, 0, len(graph.children))
	for i := range graph.children {
		child := &graph.children[i]
		owner := &child.Owner
		apply := fluxKustomization(owner, child.Source)
		if child.Dependency != "" {
			apply.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: child.Dependency}}
		}
		if child.Source == alias {
			file := path.Join(graph.manager.Path, alias.Name+".yaml")
			if _, exists := files[file]; !exists {
				files[file] = manifesttest.YAML(localGitRepository(alias))
			}
		}
		file := path.Join(child.Parent.Path, owner.Name+".yaml")
		files[file] = manifesttest.YAML(apply)
		if child.Inline {
			set := operatorSetObject(owner.Name, system)
			set.Spec.Inputs = []fluxopv1.ResourceSetInput{
				manifesttest.SetInput(map[string]any{providerValue: owner.Name}),
			}
			set.Spec.ResourcesTemplate = manifesttest.Manifests(apply)
			files[file] = manifesttest.YAML(set)
		}
		payload := manifesttest.ConfigMap(r.app.Namespace, owner.Name, map[string]string{providerValue: r.value})
		files[path.Join(owner.Path, owner.Workload.File)] = manifesttest.YAML(payload)
		docs = append(docs, owner.ownedDocument(tb, payload))
	}
	return docs
}

func (r *releaseRun) installedEntry(tb testing.TB, mode uint64) {
	tb.Helper()
	r.command.cache, r.command.Format = "", yamlFormat
	r.source = manifest.BootstrapSourceID
	root := r.syncRoot()
	app := Owner{Name: r.id().Name, Namespace: r.value, Path: path.Join(root.Path, r.value, r.id().Name)}
	installer := Owner{Name: r.peer.Name, Namespace: system, Path: path.Join(root.Path, system, r.peer.Name)}
	files := map[string]string{}
	parent := installer
	ids := []manifest.NamedResource{root.identity(), installer.identity(), app.identity()}
	if mode == layeredSync {
		installer.Name += "-" + app.Name
		installer.Path = path.Join(root.Path, system, installer.Name)
		parent.Path = path.Join(r.peer.Path, parent.Name)
		ids = append(ids, installer.identity())
	}
	docs := r.syncInstallerDocs(tb, files, &parent, &installer)
	producer := r.namespaceReader(files, &parent)
	reader := r.namespaceReader(files, &app)
	reader.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: installer.Name, Namespace: installer.Namespace}}
	files[path.Join(root.Path, system, parent.Name, parent.Name+".yaml")] = manifesttest.YAML(producer)
	declaration := path.Join(app.Path, app.Name+".yaml")
	files[declaration] = manifesttest.YAML(reader)
	cm := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: app.Namespace})
	file := app.Namespace + ".yaml"
	files[path.Join(app.Path, file)] = manifesttest.YAML(cm)
	listed := []string{file}
	if mode != unlistedSync {
		listed = append(listed, path.Base(declaration))
	}
	files[path.Join(app.Path, kustFile)] = manifesttest.Resources(listed...)
	if mode == componentSync {
		r.installedComponent(tb, files, &app)
		return
	}
	appDeclaration := reader.DeepCopy()
	producer.Namespace, appDeclaration.Namespace, cm.Namespace = system, app.Namespace, app.Namespace
	docs = append(docs, root.ownedDocuments(tb, producer, appDeclaration)...)
	docs = append(docs, app.ownedDocument(tb, cm))
	if mode != unlistedSync {
		docs = append(docs, app.ownedDocument(tb, appDeclaration))
	}
	want := &CLIProperty{Stdout: passedTests(ids...)}
	if mode != autoSync {
		files[path.Join(root.Path, kustFile)] = manifesttest.Resources(system, app.Namespace)
		want.Stderr = warningNotice(
			entryConflict(root.identity(), root.Path, "", parent.identity()),
			entryConflict(root.identity(), root.Path, "", app.identity()),
		)
	}
	copyFiles(r.plan.Files, repository, files)
	r.testInstalled(tb, mode, want, docs)
	if mode != packagedSync {
		return
	}
	r.intervalChange(declaration, reader, app.identity())
}

func (r *cliRun) intervalChange(declaration string, reader *kustomizev1.Kustomization, id manifest.NamedResource) {
	before := reader.Spec.Interval.Duration.String()
	reader.Spec.Interval.Duration += time.Minute
	r.edit(declaration, manifesttest.YAML(reader))
	delta := "\n" + syncChange(
		"spec.interval",
		kustomizev1.GroupVersion.String()+"/"+manifest.KindKustomization+"/"+id.NamespacedName(),
		before,
		reader.Spec.Interval.Duration.String(),
	)
	r.invoke(r.command.diff(baseRoute(), ""), &CLIProperty{Stdout: &delta})
}

func (r *releaseRun) installedComponent(tb testing.TB, files map[string]string, app *Owner) {
	tb.Helper()
	entry := path.Dir(app.Path)
	other := Owner{Name: r.peer.Name, Namespace: app.Namespace, Path: path.Join(entry, r.peer.Name, app.Name)}
	declaration := fluxKustomization(&other, r.source)
	declaration.Namespace = ""
	declaration.Spec.TargetNamespace = other.Namespace
	file := other.Name + ".yaml"
	files[path.Join(entry, other.Name, file)] = manifesttest.YAML(declaration)
	index := nativeKustomization([]string{path.Join(other.Name, file), path.Join(app.Name, app.Name+".yaml")})
	index.Namespace = app.Namespace
	index.Components = []string{relativeTo(tb, entry, r.peer.Path)}
	files[path.Join(entry, kustFile)] = manifesttest.YAML(index)
	imported := nativeKustomization(nil)
	imported.Components = []string{relativeTo(tb, other.Path, r.peer.Path)}
	imported.NamePrefix = other.Name + "-"
	files[path.Join(other.Path, kustFile)] = manifesttest.YAML(imported)
	change := r.componentEdit(files, componentSync)
	prefix := app.Namespace + "/"
	both := "\n" + change(prefix+app.Name) + change(prefix+imported.NamePrefix+app.Name)
	r.invoke(r.command.diff(baseRoute(), ""), &CLIProperty{Stdout: &both})
	r.command.Target = "ks"
	all := r.command
	all.Entry = "."
	r.invoke(all.diff(baseRoute(), ""), &CLIProperty{Stdout: &both})
	r.command.Scope = cliScope{Namespace: other.Namespace, Name: other.Name}
	single := "\n" + change("")
	r.invoke(r.command.diff(baseRoute(), ""), &CLIProperty{Stdout: &single})
	r.command.Scope.Name = app.Name
	r.invoke(r.command.diff(baseRoute(), ""), &CLIProperty{Stdout: new("")})
}

func (r *releaseRun) syncInstallerDocs(
	tb testing.TB,
	files map[string]string,
	parent, installer *Owner,
) []map[string]any {
	tb.Helper()
	root := r.syncRoot()
	instance := syncInstance(r.plan, r.source, root.Path)
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + r.peer.Name,
	}
	instance.Spec.Sync.Name = ""

	var docs []map[string]any
	if parent.Name != installer.Name {
		child := fluxKustomization(installer, r.source)
		child.Spec.TargetNamespace = system
		member := installer.Name + ".yaml"
		files[path.Join(parent.Path, member)] = manifesttest.YAML(child)
		files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(member)
		docs = append(docs, parent.ownedDocument(tb, child))
	}
	git, ks := syncResources(instance, &root, r.source)
	docs = append(docs, installer.ownedDocument(tb, instance), syncDeclaration(git), syncDeclaration(ks))
	files[path.Join(installer.Path, instance.Name+".yaml")] = manifesttest.YAML(instance)
	files[path.Join(installer.Path, kustFile)] = manifesttest.Resources(instance.Name + ".yaml")

	return docs
}

func (r *releaseRun) namespaceReader(files map[string]string, owner *Owner) *kustomizev1.Kustomization {
	obj := fluxKustomization(owner, r.source)
	obj.Spec.TargetNamespace = owner.Namespace
	obj.Namespace = ""
	index := nativeKustomization([]string{path.Join(owner.Name, owner.Name+".yaml")})
	index.Namespace = owner.Namespace
	files[path.Join(r.command.Entry, owner.Namespace, kustFile)] = manifesttest.YAML(index)
	return obj
}

func (r *releaseRun) testInstalled(tb testing.TB, mode uint64, want *CLIProperty, docs []map[string]any) {
	tb.Helper()
	r.invoke(r.command.step(testVerb, cliScope{}), want)
	cmd := r.command
	cmd.workingDirectory = true
	r.plan.Schema.Case.Directory = repoToken
	if mode == autoSync {
		r.invoke(cmd.step(testVerb, cliScope{}), want)
		return
	}
	r.invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, docs)), Stderr: want.Stderr})
}
