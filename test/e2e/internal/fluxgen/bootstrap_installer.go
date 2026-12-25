package fluxgen

import (
	"path"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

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

func (r *releaseRun) intervalChange(declaration string, reader *kustomizev1.Kustomization, id manifest.NamedResource) {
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
