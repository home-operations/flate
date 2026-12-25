package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"testing"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateDelayedPin keeps the upstream tree valid while deleting, corrupting and editing three checkout files.
func GenerateDelayedPin(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	const (
		first = iota
		last
		aliasFirst
		aliasLast
		working
		remote
		modes
	)
	r := newSourceRun(seed, sourcev1.GitRepositoryKind)
	mode := seed % modes
	lastReader := mode == last || mode == aliasLast
	if (r.app.Name > r.peer.Name) != lastReader {
		r.app, r.peer = r.peer, r.app
	}
	r.git.Spec.URL = r.plan.Schema.Repositories[0].Remotes[0].URL
	r.git.Spec.Reference = &sourcev1.GitRepositoryRef{Tag: r.app.Name}
	if mode == working {
		r.git.Spec.Reference = nil
	}
	if mode == remote {
		r.git.Spec.URL = gitURL(r.remote, "git")
	}
	bootstrap := r.source
	if mode != aliasFirst && mode != aliasLast {
		bootstrap.Name, bootstrap.Namespace = system, system
	}
	app, pub := r.app, r.peer
	file := r.source.Name + ".yaml"
	filenames := []string{app.Name + ".yaml", pub.Name + ".yaml", file}
	files := map[string]string{
		path.Join(r.command.Entry, app.Name+".yaml"): manifesttest.YAML(fluxKustomization(&app, r.remote)),
		path.Join(r.command.Entry, pub.Name+".yaml"): manifesttest.YAML(fluxKustomization(&pub, bootstrap)),
		path.Join(pub.Path, kustFile):                manifesttest.Resources(file),
		path.Join(pub.Path, file):                    manifesttest.YAML(r.git),
		path.Join(app.Path, kustFile):                manifesttest.Resources(filenames...),
	}
	docs := make([]map[string]any, 1, len(filenames)+1)
	docs[0] = pub.ownedDocument(tb, r.git)
	dirty := map[string]string{}
	for i, name := range []string{app.Name, pub.Name, r.source.Name} {
		cm := manifesttest.ConfigMap(app.Namespace, name, map[string]string{providerValue: r.value})
		file := path.Join(app.Path, filenames[i])
		files[file] = manifesttest.YAML(cm)
		docs = append(docs, app.ownedDocument(tb, cm))
		switch name {
		case pub.Name:
			dirty[file] = manifesttest.Truncated(cm)
		case r.source.Name:
			cm.Data[providerValue] = pub.Name
			dirty[file] = manifesttest.YAML(cm)
		}
	}
	next := maps.Clone(files)
	delete(next, path.Join(app.Path, filenames[0]))
	r.tagHistory(files, next, r.app.Name, r.source.Name)
	r.checkout(nil, dirty)
	build, delta := &CLIProperty{Documents: docs}, &CLIProperty{Stdout: new("")}
	if mode == working || mode == remote {
		build.Documents = docs[:1]
		r.unresolvedPin(build, delta, filenames[0], mode == remote)
	}
	r.parallelPin(build, delta)
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{app, pub, bootstrap, r.git, mode}).Raw
	return r.plan, r.want, mode == remote
}

func (r *sourceRun) parallelPin(build, delta *CLIProperty) {
	workers := []string{"2", "8"}
	if delta == nil {
		workers = append(workers, "1")
	}
	for _, count := range workers {
		invocation := r.build(nil, "", build)
		invocation.Argv[slices.Index(invocation.Argv, concurrencyFlag)+1] = count
		if delta != nil {
			step := r.command.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb)
			step.Invoke.Argv[slices.Index(step.Invoke.Argv, concurrencyFlag)+1] = count
			step.Invoke.ProbeExits = [2]int{build.Code, build.Code}
			r.invoke(step, delta)
		}
	}
}

func (r *sourceRun) unresolvedPin(build, delta *CLIProperty, deleted string, external bool) {
	id := r.app.identity().NamespacedName()
	build.Code = 1
	if external {
		build.Stderr = fmt.Sprintf(
			"\n  ✗  %s  %s  fetch revision: repository not found\n         blocks %s\n\n  ✗ 1 failed · 1 blocked\n",
			r.remote.Kind,
			r.remote.NamespacedName(),
			id,
		)
		delta.Stderr = warningNotice(externalSnapshotWarnings(r.app.identity(), r.remote)...)
		return
	}
	cause := missingEntryResource("./"+r.app.Path, deleted, false)
	row := fmt.Sprintf("%s  %s  %s\n", manifest.KindKustomization, id, cause)
	build.Stderr = "\n  ✗  " + row + "\n  ✗ 1 failed\n"
	delta.Code = 1
	delta.Stderr = fmt.Sprintf(
		"\n  ✗  orig snapshot: %[1]s\n  ✗  current snapshot: %[1]s\n  ⚠ warnings (1)\n    [%[2]s] %[3]s %[4]s: 0 objects withheld; diff suppressed (failed on both sides: orig: %[5]s; current: %[5]s)\n\n  ✗ 2 failed\n",
		row,
		manifest.WarnDiffSuppressed,
		manifest.KindKustomization,
		id,
		cause,
	)
}

// GenerateInheritedPin lets a namespace-free declaration inherit its reader's placement at either publisher depth.
func GenerateInheritedPin(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newTaggedRun(seed)
	const nested = 2
	direct := seed&nested == 0
	source := r.remote
	if seed&1 != 0 {
		source.Namespace = ""
	}
	r.git.Namespace = ""
	app := fluxKustomization(&r.app, source)
	app.Namespace = ""
	bootstrap := r.source
	bootstrap.Namespace, bootstrap.Name = system, system
	publisher := fluxKustomization(&r.peer, bootstrap)
	publisher.Spec.TargetNamespace = r.app.Namespace
	file := r.source.Name + ".yaml"
	data := manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
	target := path.Join(r.app.Path, file)
	files := map[string]string{
		path.Join(r.peer.Name, file):    manifesttest.Truncated(data),
		target:                          manifesttest.YAML(data),
		path.Join(r.app.Path, kustFile): manifesttest.Resources(file),
		path.Join(r.peer.Path, file): manifesttest.Manifests(
			app,
			r.git,
		),
		path.Join(r.peer.Path, kustFile): manifesttest.Resources(file),
	}
	const patched = 4
	if seed&patched != 0 {
		stub := manifesttest.Kustomization("", app.Name, "")
		stub.Spec.Interval, stub.Spec.Prune = app.Spec.Interval, app.Spec.Prune
		files[path.Join(r.peer.Path, file)] = manifesttest.Manifests(stub, r.git)
		k := nativeKustomization([]string{file})
		k.Patches = []types.Patch{recipePatch(app.Kind, app.Name,
			fluxpatch.JSON6902{Op: patchAdd, Path: "/spec/path", Value: manifesttest.JSON(app.Spec.Path)},
			fluxpatch.JSON6902{Op: patchAdd, Path: "/spec/sourceRef", Value: manifesttest.JSON(app.Spec.SourceRef)})}
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.YAML(k)
	}
	r.git.Namespace, app.Namespace = r.app.Namespace, r.app.Namespace
	docs := []map[string]any{
		r.app.ownedDocument(tb, data),
		r.peer.ownedDocument(tb, app),
		r.peer.ownedDocument(tb, r.git),
	}
	if direct {
		files[path.Join(r.command.Entry, file)] = manifesttest.YAML(publisher)
	} else {
		outer := Owner{Name: r.source.Name, Namespace: publisher.Namespace, Path: r.source.Name}
		files[path.Join(r.command.Entry, file)] = manifesttest.YAML(fluxKustomization(&outer, bootstrap))
		files[path.Join(outer.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(outer.Path, file)] = manifesttest.YAML(publisher)
		docs = append(docs, outer.ownedDocument(tb, publisher))
	}
	r.checkout(files, map[string]string{target: manifesttest.Truncated(data)})
	r.parallelPin(&CLIProperty{Documents: docs}, nil)
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{app, publisher, direct}).Raw
	return r.plan, r.want
}
