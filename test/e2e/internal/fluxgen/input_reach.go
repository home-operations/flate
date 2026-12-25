package fluxgen

import (
	"maps"
	"path"
	"strings"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) componentReach(tb testing.TB, shared bool) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	cmd := &r.command
	cmd.Target = "ks"
	app, peer := &r.app, &r.peer
	app.Namespace, peer.Namespace = system, system
	if app.Name > peer.Name {
		app, peer = peer, app
	}
	component := r.value
	file := component + ".yaml"
	index := types.Kustomization{
		Kind:       types.ComponentKind,
		APIVersion: types.ComponentVersion,
		Resources:  []string{file},
	}
	base := map[string]string{
		path.Join(component, kustFile): manifesttest.YAML(index),
		path.Join(cmd.Entry, file):     manifesttest.YAML(localGitRepository(source)),
	}
	left, right := presentation{}, presentation{}
	edits := map[string]string{}
	change := func(owner *Owner, name, dir string, edit bool) {
		input := manifesttest.ConfigMap("", name, map[string]string{providerValue: name})
		member := path.Join(dir, name+".yaml")
		base[member] = manifesttest.YAML(input)
		input.Namespace = owner.Name
		left.documents = append(left.documents, owner.ownedDocument(tb, input))
		if edit {
			input.Data[providerValue] = r.value + "-" + name
			edits[member] = manifesttest.YAML(manifesttest.ConfigMap("", name, input.Data))
		}
		right.documents = append(right.documents, owner.ownedDocument(tb, input))
	}
	for _, owner := range []*Owner{app, peer} {
		declare := fluxKustomization(owner, source)
		declare.Spec.TargetNamespace = owner.Name
		member := owner.Name + ".yaml"
		recipe := nativeKustomization([]string{member})
		recipe.Components = []string{relativeTo(tb, owner.Path, component)}
		base[path.Join(cmd.Entry, member)] = manifesttest.YAML(declare)
		base[path.Join(owner.Path, kustFile)] = manifesttest.YAML(recipe)
		change(owner, owner.Name, owner.Path, !shared && owner == app)
		change(owner, component, component, shared)
	}
	format, output := diff.FormatHuman, ""
	if shared {
		format, output = diff.FormatGitHub, string(diff.FormatGitHub)
	}
	head := maps.Clone(base)
	maps.Copy(head, edits)
	route := directoryComparison(r.plan, cmd.Entry, base, head)
	r.invoke(cmd.diff(route, output), &CLIProperty{Stdout: left.nativeReport(tb, format, &right, false)})
}

func (r *entryScope) settingsReach(tb testing.TB, mode uint64) {
	tb.Helper()
	cmd, app, peer := &r.command, &r.app, &r.peer
	cmd.Target, cmd.Format = "ks", yamlFormat
	peer.Namespace = app.Namespace
	source := repositorySource(*r.plan.Schema.Source.Seed)
	key := strings.ReplaceAll(app.Name, "-", "_")
	settings := manifesttest.ConfigMap(
		app.Namespace,
		r.value,
		map[string]string{substitutionKey: r.value, key: peer.Name},
	)
	shared := r.value + ".yaml"
	decl := app.Name + ".yaml"
	other := peer.Name + ".yaml"
	reader := fluxKustomization(app, source)
	reader.Spec.TargetNamespace = app.Namespace
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, settings.Name)
	independent := fluxKustomization(peer, source)
	independent.Spec.TargetNamespace = peer.Namespace
	output := manifesttest.ConfigMap(
		app.Namespace,
		app.Name,
		map[string]string{providerValue: "${" + substitutionKey + "}"},
	)
	settingsPath, readerPath := path.Join(cmd.Entry, shared), path.Join(cmd.Entry, decl)
	files := map[string]string{
		path.Join(cmd.Entry, kustFile): manifesttest.Resources(decl, other, shared),
		settingsPath:                   manifesttest.YAML(settings),
		readerPath:                     manifesttest.YAML(reader),
		path.Join(cmd.Entry, other):    manifesttest.YAML(independent),
		path.Join(app.Path, kustFile):  manifesttest.Resources(decl),
		path.Join(app.Path, decl):      manifesttest.YAML(output),
		path.Join(peer.Path, kustFile): manifesttest.Resources(other),
		path.Join(peer.Path, other): manifesttest.YAML(
			manifesttest.ConfigMap(peer.Namespace, peer.Name, map[string]string{providerValue: peer.Name}),
		),
	}
	if mode == detachedReader {
		delete(files, settingsPath)
		files[path.Join(cmd.Entry, kustFile)] = manifesttest.Resources(decl, other)
		files[path.Join(peer.Path, other)] = manifesttest.YAML(settings)
	}
	route := directoryComparison(r.plan, cmd.Entry, files, files)
	build := func() map[string]any {
		output.Data[providerValue] = settings.Data[substitutionKey]
		doc := app.ownedDocument(tb, output)
		r.build(app, "", &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{doc}))})
		return doc
	}
	first := build()
	original := manifesttest.Document(settings)
	cmd.Scope = cliScope{Name: app.Name, Namespace: app.Namespace}
	var delta string
	switch mode {
	case detachedReader:
		reader.Spec.PostBuild = &kustomizev1.PostBuild{
			Substitute: map[string]string{substitutionKey: settings.Data[substitutionKey]},
		}
		r.edit(readerPath, manifesttest.YAML(reader))
		build()
	case readerInterval:
		reader.Spec.Interval.Duration += time.Minute
		r.edit(readerPath, manifesttest.YAML(reader))
	case unusedVariable:
		settings.Data[key] = app.Name
		r.edit(settingsPath, manifesttest.YAML(settings))
	case readVariable:
		settings.Data[substitutionKey] = app.Name
		r.edit(settingsPath, manifesttest.YAML(settings))
		last := build()
		cmd.Scope.Name = ""
		delta = testutil.UnifiedResource(
			tb,
			cmd.Entry,
			original,
			manifesttest.Document(settings),
		) + "\n" + testutil.UnifiedResource(
			tb,
			app.Path,
			first,
			last,
		)
	}
	r.invoke(cmd.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
}
