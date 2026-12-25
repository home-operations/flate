package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type entryTree struct {
	*entryScope

	anchor        string
	owner, remote Owner
	source        manifest.NamedResource
}

type entrySnapshot struct {
	packageState

	leaf     Owner
	selected []map[string]any
}

func (r *entryScope) nested(tb testing.TB, role uint64) {
	tb.Helper()
	tree := entryTree{entryScope: r, anchor: r.command.Entry, owner: r.app}
	tree.owner.Namespace, tree.owner.Path = system, tree.anchor
	if role >= targetPayload {
		tree.owner.Path = r.app.Path
	}
	tree.source = manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.GitRepositoryKind,
		Namespace: system,
		Name:      r.value,
	}
	tree.remote = Owner{Name: r.value + "-" + r.peer.Name, Namespace: system, Path: tree.owner.Path}
	if role == externalWideRoot {
		tree.wideRoot()
		return
	}
	if role >= localOrphan {
		tree.unowned(tb, role)
		return
	}
	r.command.Entry, r.command.Format = ".", yamlFormat
	next := tree.snapshot(tb, role, Head)
	if role <= commentedApp {
		tree.probe(&next)
	} else {
		prev := tree.snapshot(tb, role, Base)
		tree.changes(role, &prev, &next)
	}
	for _, step := range r.plan.Schema.Case.Steps {
		if step.Invoke != nil {
			step.Invoke.Argv = append(
				step.Invoke.Argv,
				"--allow-missing-kinds",
				manifest.KindSecret+","+manifest.KindConfigMap,
			)
		}
	}
}

func (e *entryTree) snapshot(tb testing.TB, role uint64, side Side) entrySnapshot {
	tb.Helper()
	s := entrySnapshot{
		files: map[string]string{kustFile: manifesttest.Resources(e.anchor)},
		leaf:  e.peer,
	}
	s.leaf.Namespace = system
	owner := declarePackage(s.files, e.anchor, &e.owner)
	resources := []string{owner.Name + ".yaml", e.source.Name + ".yaml"}
	if role >= targetPayload {
		s.leaf.Namespace = e.app.Namespace
		if role == changeNamespace && side == Head || role == restoreNamespace && side == Base {
			s.leaf.Namespace = e.value
		}
		owner.Spec.TargetNamespace = s.leaf.Namespace
		s.files[path.Join(e.anchor, resources[0])] = manifesttest.YAML(owner)
	} else {
		resources = append(resources, relativeTo(tb, e.anchor, e.app.Path))
	}
	git, other := e.externalOwner(owner.Spec.Path)
	s.files[path.Join(e.anchor, resources[1])] = manifesttest.Manifests(git, other)
	s.files[path.Join(e.anchor, kustFile)] = manifesttest.Resources(resources...)
	if role >= targetPayload {
		s.docs = []map[string]any{modeledObject(owner), modeledObject(git), modeledObject(other)}
	} else {
		s.docs = append([]map[string]any{modeledObject(owner)}, e.owner.ownedDocuments(tb, owner, git, other)...)
	}
	e.branches(tb, &s, role, side)
	return s
}

func (e *entryTree) branches(tb testing.TB, s *entrySnapshot, role uint64, side Side) {
	tb.Helper()
	file := e.value + ".yaml"
	marker := manifesttest.ConfigMap(system, e.app.Name, map[string]string{providerValue: e.value})
	s.files[path.Join(e.app.Path, file)] = manifesttest.YAML(marker)
	marker.Namespace = s.leaf.Namespace
	s.docs = append(s.docs, e.owner.ownedDocument(tb, marker))
	k := nativeKustomization([]string{file})
	if role >= targetPayload {
		k.Namespace = e.peer.Name
	}
	active := role != absentApp && role != commentedApp && (role != nestedRemove || side != Head) &&
		(role != nestedRestore || side != Base)
	input := e.peer.Name + ".yaml"
	if active {
		k.Resources = append(k.Resources, input)
	}
	body := manifesttest.YAML(k)
	if role == commentedApp {
		body += "# " + manifesttest.YAML([]string{input})
	}
	s.files[path.Join(e.app.Path, kustFile)] = body
	for _, name := range []string{e.app.Name + "-" + e.value, e.peer.Name, e.peer.Name + "-" + e.app.Name} {
		dir := path.Join(path.Dir(e.peer.Path), name)
		if name == e.peer.Name {
			dir = e.peer.Path
		}
		ks := manifesttest.KustomizationFrom(system, name, "./"+dir, manifesttest.GitSource(system, system))
		s.files[path.Join(e.app.Path, ks.Name+".yaml")] = manifesttest.YAML(ks)
		value := e.app.Name
		if side == Head && (role == nestedPayload || role == targetPayload) {
			value = e.peer.Name
		}
		cm := manifesttest.ConfigMap(e.peer.Name, name, map[string]string{providerValue: value})
		s.files[path.Join(dir, kustFile)] = manifesttest.Resources(file)
		s.files[path.Join(dir, file)] = manifesttest.YAML(cm)
		if name == e.peer.Name && active {
			ks.Namespace = s.leaf.Namespace
			s.selected = []map[string]any{e.owner.ownedDocument(tb, ks), s.leaf.ownedDocument(tb, cm)}
			s.docs = append(s.docs, s.selected...)
		}
	}
}

func missingTransport(id manifest.NamedResource, missing, snapshot string) string {
	if snapshot != "" {
		snapshot += " snapshot: "
	}
	return fmt.Sprintf(
		"[%s] %s%s %s: secret %s/%s not found",
		manifest.WarnSourceCredentialsUnavailable,
		snapshot,
		id.Kind,
		id.NamespacedName(),
		id.Namespace,
		missing,
	)
}

func (e *entryTree) probe(s *entrySnapshot) {
	copyFiles(e.plan.Files, repository, s.files)
	warning := persistenceNotice(missingTransport(e.source, e.app.Name, ""))
	for _, dir := range []string{".", e.anchor} {
		e.command.Entry = dir
		docs := s.docs
		if dir != "." {
			docs = docs[1:]
		}
		for range 2 {
			e.build(nil, "", &CLIProperty{Documents: docs, Stderr: warning})
		}
		if len(s.selected) > 0 {
			e.invoke(
				e.command.step(testVerb, cliScope{}),
				&CLIProperty{Stdout: new(e.testReport(&s.leaf)), Stderr: warning},
			)
		}
	}
	if len(s.selected) == 0 {
		return
	}
	e.command.Entry = "."
	issue := e.breakPayload()
	message := fmt.Sprintf("\n  ✗  %s  %s  %s\n", manifest.KindKustomization, s.leaf.identity().NamespacedName(), issue)
	e.build(
		nil,
		"",
		&CLIProperty{Code: 1, Documents: s.docs[:len(s.docs)-1], Stderr: message + warning + "\n  ✗ 1 failed\n"},
	)
}

func (e *entryTree) testReport(child *Owner) string {
	secret := "secret " + path.Join(system, e.app.Name) + " not found"
	var report strings.Builder
	report.WriteByte('\n')
	actors := []manifest.NamedResource{e.owner.identity(), child.identity(), e.remote.identity()}
	slices.SortFunc(actors, manifest.NamedResource.Compare)
	for _, actor := range actors {
		id := actor.NamespacedName()
		if actor == e.remote.identity() {
			fmt.Fprintf(
				&report,
				"  ‒  %s  %s  source %s skipped: %s\n",
				manifest.KindKustomization,
				id,
				e.source,
				secret,
			)
		} else {
			fmt.Fprintf(&report, "  ✓  %s  %s\n", manifest.KindKustomization, id)
		}
	}
	fmt.Fprintf(
		&report,
		"  ‒  %s  %s  %s\n\n  ✓ 2 passed · 2 skipped   <DUR>\n",
		e.source.Kind,
		e.source.NamespacedName(),
		secret,
	)
	return report.String()
}

func (e *entryTree) changes(role uint64, old, next *entrySnapshot) {
	cmd := &e.command
	route := directoryComparison(e.plan, cmd.Entry, old.files, next.files)
	if role == targetPayload {
		cmd.root = baselineToken
		for range 2 {
			e.build(
				nil,
				"",
				&CLIProperty{
					Documents: old.docs,
					Stderr:    persistenceNotice(missingTransport(e.source, e.app.Name, "")),
				},
			)
		}
		cmd.root = repoToken
	}
	build := &CLIProperty{Documents: next.selected}
	want := &CLIProperty{
		Before:    old.docs,
		Documents: next.docs,
		Stderr:    persistenceNotice(externalSnapshotWarnings(e.remote.identity(), e.source)...),
	}
	switch role {
	case nestedRemove, nestedRestore:
		build.Documents = next.docs
		build.Stderr = persistenceNotice(missingTransport(e.source, e.app.Name, ""))
		want.Stderr = persistenceNotice(
			missingTransport(e.source, e.app.Name, sideOrig),
			missingTransport(e.source, e.app.Name, sideCurrent),
		)
	case changeNamespace, restoreNamespace:
		build.Documents = next.docs
		want.Moves = []testfixture.ProducerMove{
			{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       manifest.KindConfigMap,
				Namespace:  e.peer.Name,
				Name:       e.peer.Name,
				From: testfixture.Producer{
					NamedResource: old.leaf.identity(),
				},
				To: testfixture.Producer{NamedResource: next.leaf.identity()},
			},
		}
	}
	step := e.build(nil, "", build)
	step.Argv = append(step.Argv, route.flag)
	e.invoke(cmd.diff(route, jsonFormat), want)
}

func (e *entryTree) externalOwner(target string) (*sourcev1.GitRepository, *kustomizev1.Kustomization) {
	git := manifesttest.GitRepository(e.source.Namespace, e.source.Name, "https://"+e.value+".invalid")
	git.Spec.Provider = sourcev1.GitProviderGitHub
	git.Spec.SecretRef = &meta.LocalObjectReference{Name: e.app.Name}
	other := manifesttest.KustomizationFrom(
		system,
		e.remote.Name,
		target,
		manifesttest.GitSource("", git.Name),
	)

	return git, other
}

func (e *entryTree) unowned(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &e.command
	cmd.Entry, cmd.Format = ".", jsonFormat
	c := &e.plan.Schema.Case
	c.Setup = append(c.Setup, testfixture.Operation{NoGit: repository})
	parent, peer := &e.owner, &e.peer
	folder := path.Join(parent.Path, peer.Name)
	ks := fluxKustomization(parent, manifest.BootstrapSourceID)
	files := map[string]string{path.Join(e.anchor, parent.Name+".yaml"): manifesttest.YAML(ks)}
	input := e.app.Name + ".yaml"
	cm := manifesttest.ConfigMap("", e.value, map[string]string{providerValue: e.app.Name})
	docs := parent.ownedDocuments(tb, cm)
	resources := []string{input}
	files[path.Join(parent.Path, input)] = manifesttest.YAML(cm)
	omit := func(name, dir string) {
		missing := manifesttest.KustomizationFrom(
			system,
			name,
			"./"+path.Join(dir, e.value),
			manifesttest.GitSource("", system),
		)
		missing.Spec.TargetNamespace = name
		files[path.Join(dir, name+".yaml")] = manifesttest.YAML(missing)
	}
	if role == excludedPeers {
		const decoys = 8
		for i := range decoys {
			omit(fmt.Sprintf("%s-%d", peer.Name, i), parent.Path)
		}
	} else {
		omit(peer.Name, folder)
	}
	warning := persistenceNotice()
	switch role {
	case externalOrphan:
		git, other := e.externalOwner("./" + folder)
		resources = append(resources, other.Name+".yaml")
		files[path.Join(parent.Path, resources[1])] = manifesttest.Manifests(git, other)
		docs = append(docs, parent.ownedDocuments(tb, git, other)...)
		warning = persistenceNotice(missingTransport(e.source, e.app.Name, ""))
	case missingChild:
		delete(files, path.Join(parent.Path, input))
		wired := Owner{Name: e.value, Namespace: system, Path: path.Join(parent.Path, e.value, e.app.Name)}
		child := fluxKustomization(&wired, manifest.BootstrapSourceID)
		child.Spec.TargetNamespace = wired.Name
		resources = []string{path.Join(wired.Name, input)}
		files[path.Join(parent.Path, resources[0])] = manifesttest.YAML(child)
		for _, dir := range []string{wired.Path, path.Join(folder, e.app.Name)} {
			files[path.Join(dir, input)] = manifesttest.YAML(cm)
			files[path.Join(dir, kustFile)] = manifesttest.Resources(input)
		}
		cmd.Target = "ks"
		e.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(parent.identity(), wired.identity())})
	}
	files[path.Join(parent.Path, kustFile)] = manifesttest.Resources(resources...)
	copyFiles(e.plan.Files, repository, files)
	switch role {
	case localOrphan, externalOrphan:
		inv := e.build(nil, "", &CLIProperty{Documents: docs, Stderr: warning})
		inv.Argv = append(inv.Argv, "--allow-missing-kinds", manifest.KindSecret+","+manifest.KindConfigMap)
	case excludedPeers:
		e.buildTest(docs, parent.identity())
	}
}

func (e *entryTree) wideRoot() {
	child := e.peer
	child.Path = path.Join(e.owner.Path, child.Name)
	git, remote := e.externalOwner("./" + path.Dir(e.owner.Path))
	git.Spec.URL = "ssh://git@" + e.value + ".invalid/" + e.peer.Name + ".git"
	git.Spec.Provider = ""
	root := fluxKustomization(&e.owner, manifest.BootstrapSourceID)
	member := fluxKustomization(&child, manifest.BootstrapSourceID)
	declaration, side := child.Name+".yaml", git.Name+".yaml"
	payload := manifesttest.ConfigMap(child.Namespace, e.value, nil)
	copyFiles(e.plan.Files, repository, map[string]string{
		path.Join(e.anchor, e.owner.Name+".yaml"): manifesttest.Manifests(root),
		path.Join(e.owner.Path, kustFile):         manifesttest.Resources(declaration, side),
		path.Join(e.owner.Path, declaration):      manifesttest.Manifests(member),
		path.Join(e.owner.Path, side):             manifesttest.Manifests(git, remote),
		path.Join(child.Path, kustFile):           manifesttest.Resources(declaration),
		path.Join(child.Path, declaration):        manifesttest.Manifests(payload),
	})
	e.command.Entry = "."
	report := e.testReport(&child)
	probe := e.invoke(
		e.command.step(testVerb, cliScope{}),
		&CLIProperty{Stdout: &report, Stderr: persistenceNotice(missingTransport(e.source, e.app.Name, ""))},
	)
	probe.Argv = append(probe.Argv, "--allow-missing-kinds", manifest.KindSecret+","+manifest.KindConfigMap)
}
