package fluxgen

import (
	"path"
	"slices"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	copyPackage = iota
	copyRoot
	copyRenamed
	copyOutside
	copyReader
	copyProducer
	copyStatic
	copyRevision
	copyExplicit
	// CopyLayouts spans producer, source, reader and payload changes.
	CopyLayouts
)

type artifactRevision struct {
	files               map[string]string
	app                 Owner
	output, declaration map[string]any
	docs, unrelated     []map[string]any
}

// GenerateArtifactHistory compares the copied tree with the Git paths that populated it.
func GenerateArtifactHistory(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	mode := seed % CopyLayouts
	if mode == copyExplicit {
		mode = copyProducer
	}
	r.peer.Namespace = r.app.Namespace
	r.command.cache = repository
	r.command.Skip.Argument = new("")
	before, after := r.artifactTree(tb, mode, Base), r.artifactTree(tb, mode, Head)
	history := mode == copyRoot || mode == copyRevision || mode == copyPackage
	routes := r.snapshotRoutes(before.files, after.files, history || mode == copyProducer)
	s := &r.plan.Schema
	scenario := &s.Case
	scenario.ReuseCache = true
	if mode == copyRevision {
		s.Commits[0].Refs = append(s.Commits[0].Refs, plumbing.NewTagReferenceName(r.app.Name).String())
		s.Commits[1].Refs = append(s.Commits[1].Refs, plumbing.NewTagReferenceName(r.peer.Name).String())
		r.baselineTag(r.app.Name)
	}
	if mode == copyRoot {
		scenario.Setup = append(scenario.Setup, testfixture.Operation{Shallow: baseCommit})
	}
	kinds := manifest.KindConfigMap
	if mode == copyRevision || mode == copyProducer || mode == copyStatic {
		kinds = ""
	}
	if mode == copyRevision {
		r.command.root = baselineToken
		r.build(nil, kinds, &CLIProperty{Documents: append(before.docs, before.unrelated...)})
		r.command.root = repoToken
	}
	if mode != copyReader && mode != copyOutside {
		r.build(nil, kinds, &CLIProperty{Documents: append(after.docs, after.unrelated...)})
	}
	if mode == copyPackage || mode == copyRoot {
		r.build(nil, kinds, &CLIProperty{Documents: after.docs})
	}
	if mode == copyStatic {
		routes = append(routes, routes[0])
	}
	if kinds == "" {
		for _, route := range routes {
			build := r.build(nil, kinds, &CLIProperty{Documents: after.docs})
			build.Argv = append(build.Argv, route.flag)
		}
	}
	if mode != copyStatic {
		r.artifactDiffs(tb, &before, &after, routes)
	}
	if mode == copyProducer || mode == copyRevision || mode == copyRoot {
		r.command.root = baselineToken
		reverse := []comparisonInput{{flag: "--path-orig=" + path.Join(repoToken, r.command.Entry)}}
		r.artifactDiffs(tb, &after, &before, reverse)
	}
	if history {
		scenario.Steps = append(
			scenario.Steps,
			testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
		)
		r.command.root = repoToken
		r.artifactDiffs(tb, &after, &before, []comparisonInput{{flag: baseFlag + "=@@commit:" + headCommit + "@@"}})
		r.build(nil, kinds, &CLIProperty{Documents: append(before.docs, before.unrelated...)})
	}
	s.Source.Choices = manifesttest.JSON([]any{r.app, r.peer, mode}).Raw
	return r.plan, r.want
}

func (r *sourceRun) artifactTree(tb testing.TB, mode uint64, side Side) artifactRevision {
	tb.Helper()
	app, parent := r.app, r.peer
	folder, value := app.Path, r.value
	if side == Head {
		value = r.peer.Name
	}
	next := artifactRevision{files: make(map[string]string)}
	git := localGitRepository(r.source)
	git.Spec.Reference = nil
	ref := artifactSource(&parent)
	producer := artifactGenerator(ref, r.source, folder+"/**")
	reader := fluxKustomization(&app, ref)
	data, generate := r.source.Name+".yaml", path.Join(parent.Path, r.source.Name+".yaml")
	output := manifesttest.ConfigMap(app.Namespace, r.source.Name, map[string]string{providerValue: value})
	entry := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
	next.files[path.Join(r.command.Entry, data)] = manifesttest.Manifests(
		git,
		fluxKustomization(&entry, r.source),
		fluxKustomization(&parent, r.source),
	)
	switch mode {
	case copyRoot:
		producer = artifactGenerator(ref, r.source, "**")
	case copyRenamed:
		app.Path = app.Name
		reader.Spec.Path = "./" + app.Path
		producer.Spec.OutputArtifacts[0].Copy[0].To = "@" + watcherv1.ArtifactAlias + "/" + app.Path + "/"
	case copyOutside:
		next.files[path.Join(parent.Name, r.source.Name+".txt")] = value
		output.Data[providerValue] = r.value
	case copyStatic, copyReader:
		output.Data[providerValue] = r.value
		if side == Head {
			reader.Spec.CommonMetadata = &kustomizev1.CommonMetadata{Labels: map[string]string{r.source.Name: app.Name}}
		}
		if mode == copyStatic {
			generate = path.Join(r.command.Entry, parent.Name+".yaml")
			next.files[path.Join(r.command.Entry, data)] = manifesttest.YAML(reader)
			next.files[generate] = manifesttest.YAML(producer)
			next.unrelated = []map[string]any{publishedArtifact(producer, ref, nil, nil)}
		} else {
			next.declaration = parent.ownedDocument(tb, reader)
		}
	case copyProducer:
		r.emittedCopy(tb, &next, reader, side)
	case copyRevision:
		generate = r.pinnedCopy(tb, &next, producer, side)
	}
	if mode != copyProducer && mode != copyStatic {
		next.files[generate] = manifesttest.Manifests(producer, reader)
	}
	next.files[path.Join(folder, kustFile)] = manifesttest.Resources(data)
	if mode != copyProducer {
		next.files[path.Join(folder, data)] = manifesttest.YAML(output)
	}
	output.Labels = ownerLabels(app.identity())
	if reader.Spec.CommonMetadata != nil {
		output.Labels[r.source.Name] = app.Name
	}
	next.app, next.output = app, modeledObject(output)
	next.docs = append(next.docs, next.output)
	return next
}

func (r *sourceRun) emittedCopy(tb testing.TB, next *artifactRevision, reader *kustomizev1.Kustomization, side Side) {
	tb.Helper()
	app, parent := r.app, r.peer
	data, folder := r.source.Name+".yaml", app.Path
	ref := artifactSource(&parent)
	producer := artifactGenerator(ref, r.source, path.Join(folder, kustFile), path.Join(folder, data))
	producer.UID = ktypes.UID(r.source.Name)
	name := app.Name
	if side == Head {
		name = parent.Name
	}
	producer.Spec.OutputArtifacts[0].Copy[1].From = "@" + r.source.Name + "/" + name + ".yaml"
	for _, key := range []string{app.Name, parent.Name} {
		cm := manifesttest.ConfigMap(app.Namespace, r.source.Name, map[string]string{providerValue: r.value})
		if key == parent.Name {
			cm.Data[providerValue] = parent.Name
		}
		next.files[key+".yaml"] = manifesttest.YAML(cm)
	}
	next.declaration = parent.ownedDocument(tb, producer)
	marker := manifesttest.ConfigMap(parent.Namespace, parent.Name, nil)
	idle := Owner{Name: r.source.Name, Namespace: app.Namespace, Path: r.source.Name}
	sibling := manifesttest.ConfigMap(app.Namespace, app.Name, nil)
	next.files[path.Join(idle.Path, data)] = manifesttest.YAML(sibling)
	next.unrelated = idle.ownedDocuments(tb, sibling)
	owner := fluxKustomization(&parent, r.source)
	owner.Spec.Components = []string{relativeTo(tb, parent.Path, app.Name)}
	owner.Spec.TargetNamespace = app.Namespace
	next.files[path.Join(r.command.Entry, data)] = manifesttest.YAML(owner)
	next.files[path.Join(r.command.Entry, app.Name+".yaml")] = manifesttest.YAML(reader)
	next.files[path.Join(r.command.Entry, parent.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&idle, r.source))
	component := nativeKustomization([]string{data})
	component.TypeMeta = types.TypeMeta{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
	next.files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(data)
	next.files[path.Join(parent.Path, data)] = manifesttest.YAML(marker)
	next.files[path.Join(app.Name, kustFile)] = manifesttest.YAML(component)
	declared := producer.DeepCopy()
	if *r.plan.Schema.Source.Seed%CopyLayouts == copyProducer {
		declared.Namespace = ""
	}
	next.files[path.Join(app.Name, data)] = manifesttest.YAML(declared)
	next.docs = []map[string]any{
		next.declaration,
		parent.ownedDocument(tb, marker),
		publishedArtifact(producer, ref, nil, nil),
	}
}

func (r *sourceRun) pinnedCopy(
	tb testing.TB,
	next *artifactRevision,
	producer *watcherv1.ArtifactGenerator,
	side Side,
) string {
	tb.Helper()
	app, parent := r.app, r.peer
	data := r.source.Name + ".yaml"
	ref := artifactSource(&parent)
	reader := fluxKustomization(&app, ref)
	producer.UID = ktypes.UID(r.source.Name)
	git := localGitRepository(r.source)
	git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: app.Name}
	if side == Head {
		git.Spec.Reference.Tag = parent.Name
	}
	generate := path.Join(r.command.Entry, parent.Name+".yaml")
	independent := git.DeepCopy()
	independent.Name, independent.Spec.Reference = parent.Name, nil
	sibling := fluxKustomization(&parent, r.remote)
	next.files[path.Join(r.command.Entry, data)] = manifesttest.Manifests(git, independent, sibling)
	next.files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(data, path.Base(generate))
	next.declaration = modeledObject(git)
	next.docs = []map[string]any{
		next.declaration,
		modeledObject(independent),
		modeledObject(reader),
		modeledObject(sibling),
		modeledObject(producer),
		publishedArtifact(producer, ref, nil, nil),
	}
	marker := manifesttest.ConfigMap(parent.Namespace, parent.Name, nil)
	next.files[path.Join(parent.Path, data)] = manifesttest.YAML(marker)
	next.unrelated = parent.ownedDocuments(tb, marker)
	return generate
}

func (r *sourceRun) artifactDiffs(tb testing.TB, from, to *artifactRevision, routes []comparisonInput) {
	tb.Helper()
	result := testutil.UnifiedResource(tb, to.app.Path, from.output, to.output)
	all := result
	if to.declaration != nil {
		id := manifest.DocIdentity(to.declaration)
		parent := r.peer.Path
		if id.Kind == sourcev1.GitRepositoryKind {
			parent = r.command.Entry
		}
		extra := testutil.UnifiedResource(tb, parent, from.declaration, to.declaration)
		parts := []string{result, extra}
		if id.Kind == sourcev1.GitRepositoryKind || r.peer.Name < r.app.Name {
			slices.Reverse(parts)
		}
		all = parts[0] + "\n" + parts[1]
	}
	for _, route := range routes {
		r.command.Target = allTarget
		r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &all})
		if to.declaration == nil || manifest.DocIdentity(to.declaration).Kind == manifest.KindKustomization {
			r.command.Target = "ks"
			if to.declaration != nil {
				r.command.Scope.Name = to.app.Name
			}
			r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &result})
			r.command.Scope.Name = ""
		}
	}
	r.command.Target = allTarget
}
