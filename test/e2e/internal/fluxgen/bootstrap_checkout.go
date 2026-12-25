package fluxgen

import (
	"fmt"
	"path"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	authenticatedCheckout = 4
	taggedCheckout        = 14
	bareCheckout          = 15
	independentCheckout   = 16
	siblingCheckout       = independentCheckout + 1
	// CheckoutLayouts covers local, explicit, retagged and sibling sources.
	CheckoutLayouts = siblingCheckout + 1
)

// GenerateCheckoutSource crosses declaration depth with source identity and checkout history.
func GenerateCheckoutSource(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty, bool) {
	tb.Helper()
	const granted, bundles, broken = 2, 8, 13
	role := seed % CheckoutLayouts
	r := newEntryScope(seed, role)
	r.plan.Schema.Case.Directory = repoToken
	r.command.Format, r.command.root = yamlFormat, "."
	switch {
	case role == siblingCheckout:
		r.siblingSources(tb)
	case role >= taggedCheckout:
		r.remoteTransition(tb, repositorySource(seed), role)
	case role == broken:
		r.separateEnvironment(repositorySource(seed))
	case role >= bundles:
		r.namespaceBundle(tb, repositorySource(seed), role-bundles)
	case role < granted:
		r.relativeGrants(tb, role == 1)
	default:
		const canonical = 2
		source := repositorySource(seed)
		if seed&canonical != 0 && seed&authenticatedCheckout != 0 {
			source = manifest.BootstrapSourceID
		}
		r.declaredCheckout(tb, seed, source)
	}
	return r.plan, r.want, role >= taggedCheckout
}

func (r *entryScope) relativeGrants(tb testing.TB, git bool) {
	tb.Helper()
	project, via, target := r.app.Name, r.peer.Name, r.value
	r.command.Entry, r.command.Target, r.command.cache = project, "", ""

	grant := manifest.BootstrapSourceID
	app := r.app
	app.Namespace = grant.Namespace
	app.Path = app.Name
	dir := path.Join(project, app.Path)
	file := grant.Name + ".yaml"
	unused := manifesttest.Kustomization(r.peer.Namespace, r.peer.Name, "./"+r.value)
	cm := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, nil)
	s := &r.plan.Schema
	if git {
		r.command.Entry, r.command.Target = ".", allTarget
		s.Repositories = append(s.Repositories, testfixture.Repository{Name: via, Directory: via})
		s.Case.Setup = append(s.Case.Setup, testfixture.Operation{NoGit: via})
		remote := plumbing.NewRemoteReferenceName(remoteName, plumbing.Main.Short())
		s.Commits[0].Refs = append(s.Commits[0].Refs, remote.String())
		root := path.Join(repository, app.Path)
		recipe := types.Kustomization{
			Resources:         []string{relativeTo(tb, root, via)},
			CommonAnnotations: map[string]string{providerValue: app.Name},
		}
		r.plan.Files[path.Join(repository, file)] = manifesttest.YAML(fluxKustomization(&app, grant))
		r.plan.Files[path.Join(root, kustFile)] = manifesttest.YAML(recipe)
		r.plan.Files[path.Join(via, kustFile)] = manifesttest.Resources(file)
		r.plan.Files[path.Join(via, file)] = manifesttest.YAML(cm)
		recipe.CommonAnnotations[providerValue] = target
		r.edit(path.Join(app.Path, kustFile), manifesttest.YAML(recipe))
		text := fmt.Sprintf(
			"\nmetadata.annotations.%s\n  ± value change\n    - %s\n    + %s\n\n",
			providerValue,
			app.Name,
			target,
		)
		for _, explicit := range []bool{true, false} {
			selection := comparisonInput{implicitBase: baseCommit}
			scope := repoToken + "/.."
			if explicit {
				selection = comparisonInput{flag: "--base=" + remote.Short()}
				scope += "/" + via
			}
			step := r.command.diff(selection, "")
			step.Invoke.Argv = append(step.Invoke.Argv, "--source-root", scope)
			r.invoke(step, &CLIProperty{Stdout: &text})
		}
		return
	}
	s.Case.Setup = []testfixture.Operation{{NoGit: repository}}
	s.Commits = nil
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(project, file):     manifesttest.YAML(fluxKustomization(&app, grant)),
		path.Join(dir, kustFile):     manifesttest.Resources(relativeTo(tb, dir, via)),
		path.Join(via, kustFile):     manifesttest.Resources(relativeTo(tb, via, path.Join(target, file))),
		path.Join(via, target, file): manifesttest.YAML(unused),
		path.Join(target, file):      manifesttest.YAML(cm),
	})
	want := new(cliModelYAML(tb, app.ownedDocuments(tb, cm)))
	call := r.build(nil, "", &CLIProperty{Stdout: want})
	for _, scope := range []string{grant.Name + "=.", via, target} {
		call.Argv = append(call.Argv, "--source-root", scope)
	}
}

func (r *entryScope) declaredCheckout(tb testing.TB, seed uint64, source manifest.NamedResource) {
	tb.Helper()
	const nested, baselineModes = 1, 3
	app, parent := r.app, r.peer
	app.Namespace, parent.Namespace = source.Namespace, source.Namespace
	parent.Path = r.command.Entry
	manifestDir := parent.Path
	if seed&nested != 0 {
		manifestDir = path.Join(parent.Path, parent.Name)
	}
	owner := fluxKustomization(&parent, source)
	child := fluxKustomization(&app, source)
	owner.Spec.SourceRef.Namespace, child.Spec.SourceRef.Namespace = "", ""
	repo := r.checkoutRepository(source, seed&authenticatedCheckout != 0, manifestDir == parent.Path)
	file := source.Name + ".yaml"
	target := path.Join(app.Path, file)
	sibling := app.Name + ".yaml"
	members := []string{file}
	if manifestDir == parent.Path {
		members = append(members, sibling)
	}
	cm := manifesttest.ConfigMap(r.app.Namespace, app.Name, map[string]string{providerValue: r.peer.Name})
	files := map[string]string{
		path.Join(manifestDir, file):     manifesttest.Manifests(repo, owner),
		path.Join(manifestDir, kustFile): manifesttest.Resources(members...),
		path.Join(parent.Path, sibling):  manifesttest.YAML(child),
		path.Join(app.Path, kustFile):    manifesttest.Resources(file),
		target:                           manifesttest.YAML(cm),
	}
	copyFiles(r.plan.Files, repository, files)
	baselineMode := seed % baselineModes
	before, comparison := r.checkoutBaseline(source, cm, target, baselineMode)
	after := source.Name
	cm.Data[providerValue] = after
	r.edit(target, manifesttest.YAML(cm))
	workload := cliModelYAML(tb, app.ownedDocuments(tb, cm))
	allow := func(inv *testfixture.Invocation) {
		if repo.Spec.SecretRef != nil {
			inv.Argv = append(inv.Argv, "--allow-missing-kinds", manifest.KindSecret)
		}
	}
	allow(r.build(&app, "", &CLIProperty{Stdout: new(workload)}))
	if repo.Spec.SecretRef != nil {
		var out string
		if app.Name < parent.Name {
			out = workload + cliModelYAML(tb, parent.ownedDocuments(tb, repo, child, owner))
		} else {
			out = cliModelYAML(tb, parent.ownedDocuments(tb, repo, owner, child)) + workload
		}
		want := &CLIProperty{Stdout: &out}
		allow(r.build(nil, "", want))
		r.command.Entry = "."
		allow(r.build(nil, "", want))
		r.command.Entry = parent.Path
	}
	heading := "data." + providerValue
	if baselineMode != 0 {
		r.command.Entry, r.command.Target = ".", "ks"
		r.command.Scope = cliScope{Name: app.Name, Namespace: app.Namespace}
	} else {
		heading += fmt.Sprintf("  (v1/ConfigMap/%s/%s)", cm.Namespace, cm.Name)
	}
	delta := fmt.Sprintf("\n%s\n  ± value change\n    - %s\n    + %s\n\n", heading, before, after)
	allow(r.invoke(r.command.diff(comparison, ""), &CLIProperty{Stdout: &delta}))
}

func (r *entryScope) checkoutBaseline(
	source manifest.NamedResource,
	cm *corev1.ConfigMap,
	target string,
	mode uint64,
) (string, comparisonInput) {
	before := cm.Data[providerValue]

	comparison := comparisonInput{flag: baseFlag + "=HEAD"}
	if mode != 0 {
		base := fixtureRepository(source)
		base.Name, base.Directory = baseline, repository
		base.Remotes[0].URL = gitURL(manifest.NamedResource{Name: r.app.Name}, "https")
		s := &r.plan.Schema
		s.Repositories = append(s.Repositories, base)
		commit := syncCommit(baseline, "", "", 1)
		commit.Repository = baseline
		s.Commits = append(s.Commits, commit)
		c := &s.Case
		c.Setup = append(c.Setup, testfixture.Operation{Commit: baseline})
		if mode == 1 {
			c.Setup = append(c.Setup, testfixture.Operation{NoGit: baseline})
		} else {
			before = r.value
			cm.Data[providerValue] = before
			s.Overlays = append(s.Overlays, testfixture.Overlay{Name: baseline, Directory: baseline})
			r.plan.Files[path.Join(baseline, baseline, target)] = manifesttest.YAML(cm)
			c.Setup = append(c.Setup, testfixture.Operation{Overlay: baseline})
		}
		comparison.flag = "--path-orig=" + baselineToken
	}
	return before, comparison
}

func (r *entryScope) checkoutRepository(
	source manifest.NamedResource,
	protected, colocated bool,
) *sourcev1.GitRepository {
	repo := localGitRepository(source)
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	if protected {
		repo.Spec.SecretRef = &fluxmeta.LocalObjectReference{Name: r.peer.Name}
		r.plan.Schema.Case.ReuseCache = true
	} else {
		r.command.cache = ""
		repo.Spec.URL = gitURL(source, "git")
		if colocated {
			r.plan.Schema.Repositories[0].Remotes[0].URL = repo.Spec.URL
		}
	}
	return repo
}

func (r *entryScope) namespaceBundle(tb testing.TB, source manifest.NamedResource, role uint64) {
	tb.Helper()
	const parent = 2
	entry := r.command.Entry
	installer := path.Join(entry, source.Name)
	root := Owner{Name: source.Namespace, Namespace: source.Namespace, Path: entry}
	dispatcher, app := r.peer, r.app
	dispatcher.Namespace, app.Namespace = source.Namespace, source.Namespace
	dispatcher.Path = path.Join(dispatcher.Name, app.Name)
	git := localGitRepository(source)
	sync := fluxKustomization(&root, source)
	ns := &corev1.Namespace{Name: source.Namespace}
	file, space := source.Name+".yaml", r.value+".yaml"
	setup := nativeKustomization([]string{file, space})
	if role%2 == 0 {
		setup.Patches = []types.Patch{labelPatch(watcherv1.NamespaceKind, ns.Name, r.value, app.Name)}
	}
	entryPoint := setup
	if role < parent {
		r.command.Entry = installer
	}
	if role == parent || role == parent+1 {
		entryPoint = nativeKustomization([]string{source.Name})
	}
	bundleDir := path.Dir(dispatcher.Path)
	from := installer
	if entryPoint != setup {
		from = entry
	}
	entryPoint.Resources = append(entryPoint.Resources, relativeTo(tb, from, bundleDir))
	target := path.Join(app.Path, file)
	workload := manifesttest.ConfigMap(r.app.Namespace, app.Name, map[string]string{providerValue: source.Name})
	files := map[string]string{
		path.Join(installer, file):       manifesttest.Manifests(git, sync),
		path.Join(installer, space):      manifesttest.YAML(ns),
		path.Join(installer, kustFile):   manifesttest.YAML(setup),
		path.Join(bundleDir, kustFile):   manifesttest.Resources(file),
		path.Join(bundleDir, file):       manifesttest.YAML(fluxKustomization(&dispatcher, source)),
		path.Join(dispatcher.Path, file): manifesttest.YAML(fluxKustomization(&app, source)),
		path.Join(app.Path, kustFile):    manifesttest.Resources(file),
		target:                           manifesttest.YAML(workload),
	}
	if entryPoint != setup {
		files[path.Join(entry, kustFile)] = manifesttest.YAML(entryPoint)
	}
	copyFiles(r.plan.Files, repository, files)
	r.plan.Schema.Case.ReuseCache = true
	render := func() {
		r.build(
			nil,
			manifest.KindConfigMap,
			&CLIProperty{Stdout: new(cliModelYAML(tb, app.ownedDocuments(tb, workload)))},
		)
	}
	render()
	workload.Data[providerValue] = r.value
	r.edit(target, manifesttest.YAML(workload))
	render()
	id := corev1.SchemeGroupVersion.String() + "/" + manifest.KindConfigMap + "/" + workload.Namespace + "/" + workload.Name
	delta := "\n" + syncChange("data."+providerValue, id, source.Name, r.value)
	r.invoke(r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, ""), &CLIProperty{Stdout: &delta})
}

func (r *entryScope) separateEnvironment(source manifest.NamedResource) {
	r.plan.Schema.Case.ReuseCache = true
	selected := path.Join(path.Dir(r.command.Entry), r.app.Name)
	sibling := path.Join(path.Dir(r.command.Entry), r.peer.Name)
	platform, active := r.app, r.peer
	platform.Namespace, active.Namespace = source.Namespace, source.Namespace
	active.Path = sibling
	input := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: source.Namespace, Name: r.value}
	ref := source
	ref.Kind, ref.Name = sourcev1.OCIRepositoryKind, source.Namespace
	reader := fluxKustomization(&platform, ref)
	reader.Spec.SourceRef.Namespace = ""
	reader.Spec.Prune = false
	reader.Spec.PostBuild = manifesttest.SubstituteFrom(input.Kind, input.Name)
	consumer := (&manifest.ResourceSet{Name: active.Name, Namespace: source.Namespace}).Named()
	output := &sourcev1.HelmRepository{
		Name:      "<< inputs.name >>",
		Namespace: "<< inputs.provider.namespace >>",
		Spec:      sourcev1.HelmRepositorySpec{URL: "<< inputs.chart.url >>", Type: sourcev1.HelmRepositoryTypeOCI},
	}
	gate := &fluxopv1.ResourceSet{Name: consumer.Name, Namespace: consumer.Namespace, Spec: fluxopv1.ResourceSetSpec{
		DependsOn: []fluxopv1.Dependency{
			{
				APIVersion: kustomizev1.GroupVersion.String(),
				Kind:       manifest.KindKustomization,
				Name:       reader.Name,
				Namespace:  reader.Namespace,
			},
		},
		ResourcesTemplate: "<<- if hasPrefix \"oci://\" inputs.chart.url >>\n" + manifesttest.YAML(
			output,
		) + "<<- end >>\n",
	}}
	key := source.Name + ".yaml"
	missing := "." + input.Name + ".env"
	blocked := nativeKustomization([]string{key})
	blocked.ConfigMapGenerator = []types.ConfigMapArgs{
		{Name: input.Name, Namespace: input.Namespace, EnvSources: []string{missing}},
	}
	file := active.Name + ".env"
	live := nativeKustomization([]string{key})
	live.ConfigMapGenerator = []types.ConfigMapArgs{{Name: active.Name, EnvSources: []string{file}}}
	live.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
	live.Patches = []types.Patch{labelPatch(manifest.KindKustomization, active.Name, input.Name, platform.Name)}
	sync := fluxKustomization(&active, source)
	sync.Spec.SourceRef.Namespace = ""
	sync.Spec.Prune = false
	r.plan.Schema.Commits = nil
	route := writeComparison(r.plan, Committed, selected, func(side Side) map[string]string {
		value := platform.Name
		if side == Head {
			value = active.Name
		}
		return map[string]string{
			path.Join(selected, kustFile): manifesttest.YAML(blocked),
			path.Join(selected, key):      manifesttest.Manifests(reader, gate),
			path.Join(sibling, kustFile):  manifesttest.YAML(live),
			path.Join(sibling, key):       manifesttest.Manifests(localGitRepository(source), sync),
			path.Join(sibling, file):      providerValue + "=" + value + "\n",
		}
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*route.prepare}
	r.command.Entry = selected
	id := platform.identity()
	note := func(side string) string {
		return fmt.Sprintf(
			"[%s] %s snapshot: %s %s: not found; required by\n      %s, %s",
			manifest.WarnUnrelatedFailure,
			side,
			input.Kind,
			input.NamespacedName(),
			id.String(),
			consumer.String(),
		)
	}
	noteDropped := failedSnapshots(id, unavailableReason(input))
	dropped := suppressionMessage(&noteDropped)
	warnings := persistenceNotice(note(sideOrig), note(sideCurrent), dropped)
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: new(""), Stderr: warnings}).ProbeExits = [2]int{1, 1}
	r.command.Entry = "."
	identity := corev1.SchemeGroupVersion.String() + "/" + input.Kind + "/" + active.Name
	delta := "\n" + syncChange("data."+providerValue, identity, platform.Name, active.Name)
	r.invoke(r.command.diff(route, ""), &CLIProperty{Stdout: &delta})
	r.command.Entry = selected
	err := "\n" + failedEntry(selected, environmentFailure(selected, missing))
	err += missingInputRow(
		"",
		input,
		id.NamespacedName(),
		consumer.NamespacedName(),
	)
	err += persistenceNotice() + "\n  ✗ 2 failed · 2 blocked\n"
	r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(""), Stderr: err})
}

func labelPatch(kind, name, key, value string) types.Patch {
	return types.Patch{
		Target: &types.Selector{Kind: kind, Name: name},
		Patch:  addPatch(objectLabelsPath, map[string]string{key: value}),
	}
}
