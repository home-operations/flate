package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	networkingv1 "k8s.io/api/networking/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) remoteTransition(tb testing.TB, checkout manifest.NamedResource, role uint64) {
	tb.Helper()
	r.command.root = repoToken
	r.command.cache = r.value
	root := Owner{Name: checkout.Name, Namespace: checkout.Namespace, Path: r.command.Entry}
	r.app.Namespace = checkout.Namespace
	app := &r.app
	ref := checkout
	ref.Name = app.Name
	git := gitRepository(ref, gitURL(ref, "git"), &sourcev1.GitRepositoryRef{Tag: r.value})
	publishGit(r.plan, git, plumbing.NewTagReferenceName(r.value), nil)
	file := app.Name + ".yaml"
	before := r.remoteState(tb, app.Workload.Image)
	copyFiles(r.plan.Files, git.Name, before.files)
	pathToSource := path.Join(root.Path, r.value, file)
	base := r.taggedDeclarations(&root, app, git, role)
	from := modeledObject(git)
	if role != independentCheckout {
		from = root.ownedDocument(tb, git)
	}
	git.Spec.Reference.Tag = r.peer.Name
	after := r.remoteState(tb, r.peer.Workload.Image)
	r.advanceTag(git.Name, r.value, r.peer.Name, after.files)
	s := &r.plan.Schema
	original := syncCommit(baseline, "", "", 0)
	original.Repository = baseline
	s.Commits = append(s.Commits, original)
	s.Case.ReuseCache = true
	s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Commit: baseline})
	head := maps.Clone(base)
	head[pathToSource] = manifesttest.YAML(git)
	to := modeledObject(git)
	if role != independentCheckout {
		to = root.ownedDocument(tb, git)
	}
	route := directoryComparison(r.plan, root.Path, base, head)
	delta := func(prev, next, old, current map[string]any) *CLIProperty {
		documents := testutil.UnifiedResource(tb, app.Path, prev, next)
		source := testutil.UnifiedResource(tb, root.Path, old, current)
		if role == independentCheckout {
			source, documents = documents, source
		}
		return &CLIProperty{Stdout: new(documents + "\n" + source), Stderr: persistenceNotice()}
	}
	r.invoke(r.command.diff(route, diffVerb), delta(before.resource, after.resource, from, to))
	if role != taggedCheckout {
		return
	}
	reverse := r.command
	reverse.root, reverse.cache = baselineToken, r.peer.Name
	route.flag = "--path-orig=" + path.Join(repoToken, root.Path)
	r.invoke(reverse.diff(route, diffVerb), delta(after.resource, before.resource, to, from))
	r.command.cache = app.Name
	r.taggedFailure(tb, &root, git, after.resource)
}

func (r *entryScope) taggedDeclarations(root, app *Owner, git *sourcev1.GitRepository, role uint64) map[string]string {
	files := map[string]string{}
	entry := nativeKustomization([]string{r.value, r.peer.Name})
	if role != bareCheckout {
		entry.Patches = []types.Patch{
			recipePatch(manifest.KindKustomization, "", replaceOperation("/spec/prune", false)),
		}
	}
	files[path.Join(root.Path, kustFile)] = manifesttest.YAML(entry)
	publish := func(owner *Owner, source *sourcev1.GitRepository) {
		obj := fluxKustomization(
			owner,
			manifest.NamedResource{Name: source.Name, Namespace: source.Namespace, Kind: sourcev1.GitRepositoryKind},
		)
		obj.Spec.SourceRef.Namespace = ""
		file := owner.Name + ".yaml"
		files[path.Join(root.Path, r.value, file)] = manifesttest.YAML(source)
		files[path.Join(root.Path, r.peer.Name, file)] = manifesttest.YAML(obj)
	}
	publish(app, git)
	checkout := manifest.NamedResource{Name: root.Name, Namespace: root.Namespace, Kind: sourcev1.GitRepositoryKind}
	publish(root, localGitRepository(checkout))
	resources := []string{app.Name + ".yaml"}
	if role != independentCheckout {
		resources = append(resources, root.Name+".yaml")
	}
	for _, dir := range entry.Resources {
		files[path.Join(root.Path, dir, kustFile)] = manifesttest.Resources(resources...)
	}
	return files
}

func (r *entryScope) taggedFailure(
	tb testing.TB,
	root *Owner,
	git *sourcev1.GitRepository,
	workload map[string]any,
) {
	tb.Helper()
	app := &r.app
	id := manifest.NamedResource{Name: root.Name, Namespace: root.Namespace, Kind: sourcev1.GitRepositoryKind}
	owner := func(target *Owner) *kustomizev1.Kustomization {
		obj := fluxKustomization(target, id)
		obj.Spec.SourceRef.Name = target.Name
		obj.Spec.SourceRef.Namespace = ""
		obj.Spec.Prune = false
		return obj
	}
	docs := append(
		[]map[string]any{workload},
		root.ownedDocuments(tb, git, localGitRepository(id), owner(app), owner(root))...)
	r.build(nil, "", &CLIProperty{Stdout: new(documentStream(tb, docs)), Stderr: persistenceNotice()})
	r.command.cache = root.Name
	git.Spec.Reference.Tag = root.Name
	r.edit(path.Join(root.Path, r.value, app.Name+".yaml"), manifesttest.YAML(git))
	id.Name = app.Name
	failure := fmt.Sprintf(
		"\n  ✗  %s  %s  fetch revision: couldn't find remote ref: %s\n         blocks %s\n",
		id.Kind,
		id.NamespacedName(),
		plumbing.NewTagReferenceName(root.Name),
		app.identity().NamespacedName(),
	)
	docs[1] = root.ownedDocument(tb, git)
	r.build(
		nil,
		"",
		&CLIProperty{
			Code:   1,
			Stdout: new(documentStream(tb, docs[1:])),
			Stderr: failure + persistenceNotice() + "\n  ✗ 1 failed · 1 blocked\n",
		},
	)
}

func (r *entryScope) remoteState(tb testing.TB, image string) packageState {
	tb.Helper()
	app := &r.app
	file := app.Name + ".yaml"

	workload := app.Workload
	workload.Image = image
	obj := deployment(workload, app.Namespace, r.value)
	files := map[string]string{
		path.Join(app.Path, kustFile): manifesttest.Resources(file),
		path.Join(app.Path, file):     manifesttest.YAML(obj),
	}
	return packageState{files: files, resource: app.ownedDocument(tb, obj)}
}

func (r *entryScope) siblingSources(tb testing.TB) {
	tb.Helper()
	self := manifest.BootstrapSourceID
	r.command.cache = ""
	roots := r.clusterRoots()
	nodes := make([]*partition, len(roots))
	for i, folder := range roots {
		n := &partition{root: path.Join(r.command.Entry, folder), app: r.app, source: self}
		n.app.Namespace, n.app.Path = self.Namespace, path.Join(r.value, folder)
		r.siblingPackage(tb, n, i == 0)
		nodes[i] = n
	}
	result := func() *CLIProperty {
		return &CLIProperty{Stdout: partitionDocuments(tb, nodes, false, yamlFormat), Stderr: partitionSummary(nodes)}
	}
	kinds := manifest.KindConfigMap + "," + sourcev1.GitRepositoryKind
	r.build(nil, kinds+","+sourcev1.HelmRepositoryKind+","+manifest.KindHelmRelease, result())
	nodes[0].state.docs = nodes[0].state.docs[:1]
	nodes[1].state.docs = nil
	changed := r.build(nil, kinds, result())
	changed.Argv = append(changed.Argv, baseFlag, plumbing.HEAD.String())
}

func (r *entryScope) siblingPackage(tb testing.TB, n *partition, changed bool) {
	tb.Helper()
	root := Owner{Name: n.source.Name, Namespace: n.source.Namespace, Path: n.root}
	folder := path.Base(n.root)
	checkout := localGitRepository(n.source)
	checkout.Spec.URL = sshAddress(tb, strings.TrimSuffix(r.plan.Schema.Repositories[0].Remotes[0].URL, ".git"))
	checkout.Spec.SecretRef = &fluxmeta.LocalObjectReference{Name: r.peer.Name}
	if changed {
		checkout.Spec.Interval.Duration *= 2
	}
	charts := manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: r.peer.Name, Namespace: root.Namespace}
	origin := ChartOrigin{Name: folder, Source: charts}
	origin.Source.Kind = sourcev1.OCIRepositoryKind
	repo := &sourcev1.HelmRepository{
		Name:      charts.Name,
		Namespace: charts.Namespace,
		Spec: sourcev1.HelmRepositorySpec{
			URL:      origin.url(),
			Interval: checkout.Spec.Interval,
			Type:     sourcev1.HelmRepositoryTypeOCI,
		},
	}
	policy := &networkingv1.NetworkPolicy{
		Kind: "NetworkPolicy", APIVersion: networkingv1.SchemeGroupVersion.String(),
		Name:      r.value,
		Namespace: root.Namespace,
	}
	file := root.Name + ".yaml"
	files := map[string]string{
		path.Join(root.Path, root.Name, file): manifesttest.Manifests(
			checkout,
			fluxKustomization(&root, n.source),
			repo,
			policy,
		),
		path.Join(root.Path, n.app.Name+".yaml"): manifesttest.YAML(fluxKustomization(&n.app, n.source)),
	}
	release := testutil.HelmRelease(r.value, root.Namespace, n.app.Name, charts)
	release.Spec.Suspend = true
	cm := manifesttest.ConfigMap(root.Namespace, folder, map[string]string{providerValue: folder})
	member := path.Join(n.app.Path, file)
	files[path.Join(n.app.Path, kustFile)] = manifesttest.Resources(file)
	files[member] = manifesttest.Manifests(cm, release)
	if changed {
		cm.Data[providerValue] = r.value
		r.edit(member, manifesttest.Manifests(cm, release))
	}
	n.state.docs = n.app.ownedDocuments(tb, cm, release)
	entry := nativeKustomization([]string{file})
	entry.Patches = []types.Patch{
		recipePatch(
			policy.Kind,
			policy.Name,
			fluxpatch.JSON6902{
				Op:    patchAdd,
				Path:  "/spec/ingress",
				Value: manifesttest.JSON([]networkingv1.NetworkPolicyIngressRule{{}}),
			},
		),
	}
	if changed {
		r.siblingRemote(tb, n, &root, files)
		entry.Resources = append(entry.Resources, r.peer.Name+".yaml")
	}
	files[path.Join(root.Path, root.Name, kustFile)] = manifesttest.YAML(entry)
	n.state.docs = append(n.state.docs, root.ownedDocuments(tb, checkout, repo)...)
	copyFiles(r.plan.Files, repository, files)
}

func (r *entryScope) siblingRemote(tb testing.TB, n *partition, root *Owner, files map[string]string) {
	tb.Helper()
	remote := n.source
	remote.Name = n.app.Name + "-" + r.peer.Name
	git := gitRepository(remote, gitURL(remote, "git"), &sourcev1.GitRepositoryRef{Branch: plumbing.Main.Short()})
	publishGit(r.plan, git, plumbing.Main, nil)
	s := &r.plan.Schema.Case
	s.Setup = append(s.Setup, testfixture.Operation{Commit: plumbing.Main.Short()})
	peer := Owner{Name: git.Name, Namespace: git.Namespace, Path: root.Path}
	files[path.Join(root.Path, root.Name, r.peer.Name+".yaml")] = manifesttest.Manifests(
		git,
		fluxKustomization(&peer, remote),
	)
	cm := manifesttest.ConfigMap(git.Namespace, git.Name, map[string]string{providerValue: git.Name})
	r.plan.Files[path.Join(git.Name, root.Path, git.Name+".yaml")] = manifesttest.YAML(cm)
	n.state.docs = append(n.state.docs, peer.ownedDocument(tb, cm), root.ownedDocument(tb, git))
}
