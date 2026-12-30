package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/sourceignore"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/format/gitignore"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	untrackedIgnored = iota
	trackedMode
	trackedDotfile
	declaredExclusion
	treeExclusion
	missingExcluded
	declaredSibling
	templatesSibling
	dirtyBranch
	namedBranch
	detachedRevision
	nestedBranch
	implicitAddition
	implicitRemoval
	sharedBranch
	worktreeGroup
)

// CheckoutMemberships repeats the first three worktree edits across all generated owners.
const CheckoutMemberships = worktreeGroup + trackedDotfile + 1

// GenerateCheckoutMembership checks the effect of local file policy on discovery and selected output.
func GenerateCheckoutMembership(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	layout := seed % CheckoutMemberships
	r := newEntryScope(seed, layout)
	mode := layout % worktreeGroup
	r.peer.Namespace = r.app.Namespace
	if mode <= trackedDotfile {
		r.worktreeEdit(tb, mode, r.packageOwners(layout, worktreeGroup))
		return r.plan, r.want
	}
	source := repositorySource(seed)
	source.Namespace = r.app.Namespace
	if mode == sharedBranch {
		r.plan.Schema.Repositories[0] = fixtureRepository(manifest.BootstrapSourceID)
		r.peer.Namespace = manifest.BootstrapSourceID.Namespace
		r.sharedBranch(tb, manifest.BootstrapSourceID, seed)
		return r.plan, r.want
	}
	if mode >= dirtyBranch {
		r.selfBranch(tb, source, mode)
		return r.plan, r.want
	}
	r.plan.Schema.Case.Directory = repoToken
	r.plan.Schema.Case.ReuseCache = true
	r.command.root = "."
	if mode <= missingExcluded {
		r.localExclusion(tb, source, mode)
	} else {
		r.siblingEdit(source, mode == templatesSibling)
	}
	return r.plan, r.want
}

func (r *entryScope) worktreeEdit(tb testing.TB, mode uint64, owners []Owner) {
	tb.Helper()
	r.command.Target, r.command.Format, r.command.cache = "ks", yamlFormat, ""
	entry := r.command.Entry
	ns, file := r.app.Namespace, r.app.Name+".yaml"
	files := map[string]string{}
	docs := make([]map[string]any, 0, len(owners))
	for i := range owners {
		owner := &owners[i]
		files[path.Join(entry, owner.Name+".yaml")] = manifesttest.YAML(
			fluxKustomization(owner, manifest.BootstrapSourceID),
		)
		files[path.Join(owner.Path, kustFile)] = manifesttest.Resources(file)
		files[path.Join(owner.Path, file)] = manifesttest.YAML(
			manifesttest.ConfigMap(owner.Namespace, owner.Name, map[string]string{providerValue: r.value}),
		)
		if owner.Name != r.app.Name {
			docs = append(docs, configMapModel(owner.identity(), owner.Name, map[string]string{providerValue: r.value}))
		}
	}
	member := path.Join(r.app.Path, file)
	before := manifesttest.ConfigMap(ns, r.app.Name, map[string]string{providerValue: r.value})
	after := before.DeepCopy()
	after.Data[providerValue] = r.peer.Name
	body := manifesttest.YAML(after)
	ignored, noise := r.value+".yaml", "."+r.app.Name
	switch mode {
	case untrackedIgnored:
		files[gitignore.IgnoreFile] = ignored + "\n" + noise + "\n"
	case trackedMode:
		after = before
	case trackedDotfile:
		member, body = path.Join(r.app.Path, noise), r.peer.Name
		files[member] = r.value
		k := nativeKustomization(nil)
		k.ConfigMapGenerator = []types.ConfigMapArgs{
			{Name: r.app.Name, Namespace: ns, FileSources: []string{providerValue + "=" + noise}},
		}
		k.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		files[path.Join(r.app.Path, kustFile)] = manifesttest.YAML(k)
		before.Annotations = generatorOrigin(
			tb,
			kustFile,
			manifesttest.Builtin("", &builtins.ConfigMapGeneratorPlugin{}),
		)
		after.Annotations = before.Annotations
	}
	copyFiles(r.plan.Files, repository, files)
	if mode == trackedMode {
		const executable = 0o755
		scenario := &r.plan.Schema.Case
		scenario.Setup = append(
			scenario.Setup,
			testfixture.Operation{Chmod: &testfixture.Mode{Path: path.Join(repository, member), Mode: executable}},
		)
	} else {
		r.edit(member, body)
	}
	original, current := r.app.ownedDocument(tb, before), r.app.ownedDocument(tb, after)
	r.build(nil, "", &CLIProperty{Documents: append(docs, current)})
	delta := testutil.UnifiedResource(tb, r.app.Path, original, current)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	compare := func() {
		inv := r.build(nil, "", &CLIProperty{Documents: []map[string]any{current}})
		inv.Argv = append(inv.Argv, route.flag)
		r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &delta})
	}
	if mode != untrackedIgnored {
		compare()
		return
	}
	r.ignoredFiles(ignored, noise, owners, compare)
}

func (r *entryScope) ignoredFiles(ignored, noise string, owners []Owner, compare func()) {
	entry := r.command.Entry
	inventory := r.command
	inventory.Format = cliNameKey
	names := packageNames(owners)
	roster := &CLIProperty{Stdout: new(strings.Join(names, "\n") + "\n")}
	r.invoke(inventory.get(), roster)
	compare()
	r.edit(path.Join(entry, noise), r.value)
	r.edit(path.Join(entry, r.peer.Name, noise), r.value)
	compare()
	other := r.peer
	other.Name = r.value
	r.edit(path.Join(entry, ignored), manifesttest.YAML(fluxKustomization(&other, manifest.BootstrapSourceID)))
	r.invoke(inventory.get(), roster)
}

func (r *entryScope) localExclusion(tb testing.TB, source manifest.NamedResource, mode uint64) {
	tb.Helper()
	entry := r.command.Entry
	root := Owner{Name: source.Name, Namespace: source.Namespace, Path: entry}
	origin := localGitRepository(source)
	parent := fluxKustomization(&root, source)
	reader := fluxKustomization(&r.app, source)
	keep := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value})
	omit := manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, keep.Data)
	file, drop := r.app.Name+".yaml", r.peer.Name+".yaml"
	child := path.Join(r.app.Path, r.peer.Name)
	selected := path.Join(r.app.Path, r.app.Name, file)
	files := map[string]string{selected: manifesttest.YAML(keep), path.Join(child, drop): manifesttest.YAML(omit)}
	filter := "/" + child + "/\n"
	switch mode {
	case declaredExclusion:
		origin.Spec.Ignore = &filter
	case treeExclusion:
		files[sourceignore.IgnoreFile] = filter
	case missingExcluded:
		origin.Spec.Ignore = new("/" + path.Join(child, drop) + "\n")
		files[sourceignore.IgnoreFile] = "/" + path.Join(r.app.Path, r.app.Name) + "/\n"
		files[path.Join(child, kustFile)] = manifesttest.Resources(file, drop)
		files[path.Join(child, file)] = manifesttest.YAML(keep)
	}
	files[path.Join(entry, file)] = manifesttest.Manifests(parent, origin, reader)
	copyFiles(r.plan.Files, repository, files)
	want := &CLIProperty{Documents: root.ownedDocuments(tb, parent, origin, reader)}
	if mode != missingExcluded {
		want.Documents = append(want.Documents, r.app.ownedDocument(tb, keep))
	} else {
		_, cause, _ := strings.Cut(missingEntryResource(child, drop, false), ": ")
		reason := fmt.Sprintf(
			"kustomize build %s: accumulating resources: accumulation err='accumulating resources from './%s': readfile %s: invalid argument': recursed accumulation of path '%s': %s",
			reader.Spec.Path,
			r.peer.Name,
			child,
			path.Join(repoToken, child),
			cause,
		)
		id := r.app.identity()
		want.Code = 1
		want.Stderr = fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n",
			id.Kind,
			id.NamespacedName(),
			reason,
		) + persistenceNotice() + "\n  ✗ 1 failed\n"
	}
	r.build(nil, "", want)
}

func (r *entryScope) siblingEdit(source manifest.NamedResource, templates bool) {
	entry := r.command.Entry
	root := Owner{Name: source.Name, Namespace: source.Namespace, Path: entry}
	sibling := r.peer.Name
	if templates {
		sibling = chartutil.TemplatesDir
	}
	leaf := Owner{Name: r.value, Namespace: r.app.Namespace, Path: path.Join(r.app.Path, r.value)}
	declaration := fluxKustomization(&r.app, source)
	declaration.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: r.peer.Name}}
	file := r.app.Name + ".yaml"
	data := map[string]string{providerValue: r.app.Name}
	cm := manifesttest.ConfigMap(leaf.Namespace, leaf.Name, data)
	location := path.Join(leaf.Path, file)
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(entry, root.Name, kustFile): manifesttest.Resources(file),
		path.Join(entry, root.Name, file): manifesttest.Manifests(
			localGitRepository(source),
			fluxKustomization(&root, source),
		),
		path.Join(entry, sibling, file):    manifesttest.YAML(fluxKustomization(&r.peer, source)),
		path.Join(entry, r.app.Name, file): manifesttest.YAML(declaration),
		path.Join(r.peer.Path, file): manifesttest.YAML(
			manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, nil),
		),
		path.Join(leaf.Path, leaf.Name+".yaml"): manifesttest.YAML(fluxKustomization(&leaf, source)),
		location:                                manifesttest.YAML(cm),
	})
	data[providerValue] = r.peer.Name
	r.edit(location, manifesttest.YAML(cm))
	expected := "\n" + syncChange(
		"data."+providerValue,
		corev1.SchemeGroupVersion.String()+"/"+manifest.KindConfigMap+"/"+leaf.identity().NamespacedName(),
		r.app.Name,
		r.peer.Name,
	)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &expected})
}

func (r *entryScope) selfBranch(tb testing.TB, source manifest.NamedResource, mode uint64) {
	tb.Helper()
	entry, file := r.command.Entry, r.app.Name+".yaml"
	reader := fluxKustomization(&r.app, source)
	git := localGitRepository(source)
	cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.value})
	member := path.Join(r.app.Path, file)
	files := map[string]string{member: manifesttest.YAML(cm)}
	before := r.app.ownedDocument(tb, cm)
	var after map[string]any
	schema := &r.plan.Schema
	if mode >= implicitAddition {
		files[path.Join(entry, file)] = manifesttest.Manifests(git, reader)
		extra := manifesttest.ConfigMap(r.app.Namespace, r.peer.Name, cm.Data)
		added := path.Join(r.app.Path, extra.Name+".yaml")
		before = r.app.ownedDocument(tb, extra)
		if mode == implicitAddition {
			before, after = nil, before
			r.edit(added, manifesttest.YAML(extra))
		} else {
			files[added] = manifesttest.YAML(extra)
			schema.Case.Setup = append(
				schema.Case.Setup,
				testfixture.Operation{Delete: path.Join(repository, added)},
			)
		}
		copyFiles(r.plan.Files, repository, files)
	} else {
		if mode == nestedBranch {
			root := Owner{Name: source.Name, Namespace: source.Namespace, Path: entry}
			files[path.Join(entry, source.Name+".yaml")] = manifesttest.YAML(fluxKustomization(&root, source))
			files[path.Join(entry, kustFile)] = manifesttest.Resources(source.Name+".yaml", source.Name)
			entry = path.Join(entry, source.Name)
			r.command.Entry = entry
		}
		files[path.Join(entry, kustFile)] = manifesttest.Resources(file)
		files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources(file)
		git.Spec.Ignore = new("/" + r.value + "\n")
		fixed := git.DeepCopy()
		fixed.Name = r.peer.Name
		remote := plumbing.NewRemoteReferenceName(remoteName, plumbing.Main.Short())
		fixed.Spec.Reference.Branch, fixed.Spec.Reference.Name = "", remote.String()
		sibling := fluxKustomization(&r.peer, source)
		sibling.Spec.SourceRef.Name = fixed.Name
		files[path.Join(entry, file)] = manifesttest.Manifests(git, fixed, reader, sibling)
		peer := manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, cm.Data)
		peerMember := path.Join(r.peer.Path, file)
		files[peerMember] = manifesttest.YAML(peer)
		files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file)
		copyFiles(r.plan.Files, repository, files)
		cm.Data[providerValue] = r.peer.Name
		after = r.app.ownedDocument(tb, cm)
		schema.Commits[0].Refs = append(schema.Commits[0].Refs, remote.String())
		r.branchCommits(mode, map[string]string{member: manifesttest.YAML(cm), peerMember: manifesttest.YAML(peer)})
	}
	parent := diff.Parent{NamedResource: r.app.identity(), Path: r.app.Path}
	delta := documentChange(&parent, before, after)
	report := diffReport{Changes: []diff.Change{delta}, Suppressed: []diff.Suppression{}}
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=@@commit:base@@"}, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report)},
	)
}

func (r *entryScope) branchCommits(mode uint64, edit map[string]string) {
	s := &r.plan.Schema
	branch := plumbing.NewBranchReferenceName(r.value)
	setup := map[string]string{r.value: r.value}
	s.Overlays = []testfixture.Overlay{
		writeOverlay(r.plan.Files, r.value, nil, setup),
		writeOverlay(r.plan.Files, headCommit, nil, edit),
	}
	branchPoint := syncCommit(r.value, baseCommit, r.value, 1)
	check := &s.Case
	if mode == dirtyBranch {
		branchPoint.Branch = branch
		s.Commits = append(s.Commits, branchPoint)
		check.Setup = []testfixture.Operation{{Commit: branchPoint.Name}, {Overlay: headCommit}}
		return
	}
	head := syncCommit(headCommit, r.value, headCommit, len(s.Overlays))
	if mode == detachedRevision {
		s.Commits[0].Refs = s.Commits[0].Refs[1:]
		head.Refs = []string{branch.String()}
	} else {
		head.Branch = branch
	}
	s.Commits = append(s.Commits, branchPoint, head)
	check.Setup = []testfixture.Operation{{Commit: headCommit}}
}

func (r *entryScope) sharedBranch(tb testing.TB, source manifest.NamedResource, seed uint64) {
	tb.Helper()
	dir := r.value
	r.command.Entry = path.Join(dir, r.command.Entry)
	root := Owner{Name: r.value, Namespace: source.Namespace, Path: r.command.Entry}
	git := localGitRepository(source)
	git.Spec.Ignore = new("/*\n!/" + dir + "\n")
	file := r.app.Name + ".yaml"
	shared := path.Join(dir, source.Name)
	chartDir := path.Join(dir, chartutil.ChartsDir, r.peer.Name)
	chart := manifestChart(
		r.peer.Name,
		"1.0."+strconv.FormatUint(seed, 10),
		manifesttest.ConfigMap(
			"{{ .Release.Namespace }}",
			"{{ .Release.Name }}",
			map[string]string{providerValue: valueExpression},
		),
	)
	files := map[string]string{
		path.Join(root.Path, file): manifesttest.Manifests(git, fluxKustomization(&root, source)),
		path.Join(shared, kustFile): manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{file},
			},
		),
		path.Join(shared, file): manifesttest.YAML(manifesttest.ExternalSecret("", r.value, "")),
		r.peer.Name:             r.value,
	}
	writeChart(files, chartDir, chart)
	r.app.Namespace = r.app.Name
	owners := []*Owner{&r.app, &r.peer}
	members := make([]string, 1, len(owners)+1)
	members[0] = file
	var selected *kustomizev1.Kustomization
	for _, owner := range owners {
		base := path.Join(dir, owner.Name)
		owner.Path = path.Join(base, root.Name)
		members = append(members, relativeTo(tb, root.Path, base))
		child := fluxKustomization(owner, source)
		child.Spec.TargetNamespace = owner.Name
		child.Spec.Components = []string{relativeTo(tb, owner.Path, shared)}
		value := r.value
		if owner == &r.app {
			selected = child
			child.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: value}}
			value = "${" + substitutionKey + "}"
		}
		hr := testutil.HelmRelease(owner.Name, "", chartDir, source)
		hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
		files[path.Join(base, kustFile)] = manifesttest.Resources(file)
		files[path.Join(base, file)] = manifesttest.YAML(child)
		files[path.Join(owner.Path, file)] = manifesttest.YAML(hr)
	}
	files[path.Join(root.Path, kustFile)] = manifesttest.Resources(members...)
	copyFiles(r.plan.Files, repository, files)
	r.branchRelease(tb, &root, selected, chartDir)
}

func (r *entryScope) branchRelease(tb testing.TB, root *Owner, child *kustomizev1.Kustomization, chart string) {
	tb.Helper()
	id := testutil.HelmReleaseID(child.Spec.TargetNamespace, r.app.Name)
	src := manifest.NamedResource{
		Kind:      child.Spec.SourceRef.Kind,
		Namespace: child.Spec.SourceRef.Namespace,
		Name:      child.Spec.SourceRef.Name,
	}
	release := testutil.HelmRelease(id.Name, id.Namespace, chart, src)
	render := func(value string) []map[string]any {
		child.Spec.PostBuild.Substitute[substitutionKey] = value
		release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
		return []map[string]any{
			configMapModel(id, id.Name, map[string]string{providerValue: value}),
			root.ownedDocument(tb, child), r.app.ownedDocument(tb, release),
		}
	}
	before, after := render(r.value), render(r.peer.Name)
	r.edit(path.Join(path.Dir(r.app.Path), r.app.Name+".yaml"), manifesttest.YAML(child))
	changes := make([]string, 0, len(before))
	for i, dir := range []string{"", root.Path, r.app.Path} {
		changes = append(changes, testutil.UnifiedResource(tb, dir, before[i], after[i]))
	}
	if r.app.identity().Compare(root.identity()) < 0 {
		changes[1], changes[2] = changes[2], changes[1]
	}
	work := pairedWork(manifest.WorkHelm)
	work.paired(manifest.WorkHelm, id, 1)
	const sourceRootAndReaders = 4
	work.Discovered = sourceRootAndReaders
	work.Excluded = "./" + path.Dir(r.peer.Path)
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=@@commit:base@@"}, diffVerb),
		&CLIProperty{Stdout: new(strings.Join(changes, "\n")), Work: work},
	)
}
