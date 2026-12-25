package fluxgen

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) selection(tb testing.TB, role uint64) {
	tb.Helper()
	dir := r.command.Entry
	before := r.selectedPackage(tb, role, Base)
	after := r.selectedPackage(tb, role, Head)
	cmd := r.command
	route := directoryComparison(r.plan, dir, before.files, after.files)
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: before.docs, Documents: after.docs})
	switch role {
	case referencedImage:
		cmd.Target = imagesTarget
		images := []string{r.app.Workload.Image, r.peer.Workload.Image}
		slices.Sort(images)
		step := r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Stdout: jsonOutput(tb, images)})
		step.Argv = append(step.Argv, "--include-removed")
	case indexedFile, indexedList, indexedOwner:
		cmd.root = baselineToken
		reverse := comparisonInput{flag: "--path-orig=" + path.Join(repoToken, dir)}
		r.invoke(cmd.diff(reverse, jsonFormat), &CLIProperty{Before: after.docs, Documents: before.docs})
	}
}

func (r *entryScope) selectedPackage(tb testing.TB, role uint64, side Side) packageState {
	tb.Helper()
	dir := r.command.Entry
	app, peer := r.app, r.peer
	k := nativeKustomization([]string{app.Workload.File})
	obj := deployment(app.Workload, "", r.value)
	input := peer.Name + ".yaml"
	cm := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: r.value})
	sibling := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: app.Name})
	if side == Head && (role == unlistedEdit || role == plainOwner) {
		sibling.Data[providerValue] = peer.Name
	}
	state := packageState{files: map[string]string{
		path.Join(dir, app.Workload.File):                      manifesttest.YAML(obj),
		path.Join(dir, input):                                  manifesttest.YAML(cm),
		path.Join(dir, peer.Workload.Name+"-"+r.value+".yaml"): manifesttest.YAML(sibling),
	}}
	present := side == Head
	switch role {
	case plainOwner:
		app.Path = dir
		owner := declarePackage(state.files, dir, &app)
		state.docs = app.ownedDocuments(tb, owner, obj, cm, sibling)
		return state
	case referencedImage:
		patch := r.value + ".yaml"
		k.Patches = []types.Patch{{Path: patch}}
		if present {
			obj.Spec.Template.Spec.Containers[0].Image = peer.Workload.Image
		}
		state.files[path.Join(dir, patch)] = manifesttest.YAML(obj)
		present = true
	case unlistedEdit:
		present = true
	case indexedList:
		list := &corev1.ConfigMapList{Items: []corev1.ConfigMap{}}
		if present {
			cm.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind(manifest.KindConfigMap))
			list.Items = append(list.Items, *cm)
		}
		state.files[path.Join(dir, input)] = manifesttest.YAML(list)
	case indexedOwner:
		k.NameSuffix = "-" + r.value
		obj.Name += k.NameSuffix
		child := declarePackage(state.files, dir, &peer)
		state.files[path.Join(peer.Path, kustFile)] = manifesttest.Resources(input)
		state.files[path.Join(peer.Path, input)] = manifesttest.YAML(cm)
		if present {
			child.Name += k.NameSuffix
			peer.Name = child.Name
			state.docs = append(state.docs, modeledObject(child), peer.ownedDocument(tb, cm))
		}
	}
	if present || role == indexedList {
		k.Resources = append(k.Resources, input)
	}
	state.files[path.Join(dir, kustFile)] = manifesttest.YAML(k)
	state.docs = append(state.docs, modeledObject(obj))
	if present && role != indexedOwner {
		state.docs = append(state.docs, modeledObject(cm))
	}
	return state
}

func declarePackage(files map[string]string, dir string, owner *Owner) *kustomizev1.Kustomization {
	ks := manifesttest.Kustomization(owner.Namespace, owner.Name, "./"+owner.Path)
	files[path.Join(dir, owner.Name+".yaml")] = manifesttest.YAML(ks)
	return ks
}

func (r *entryScope) ownership(tb testing.TB, role uint64) {
	tb.Helper()
	if role == sharedOwnerCycle {
		r.ownershipCycle(tb)
		return
	}
	a, b := r.app, r.peer
	if b.Name < a.Name {
		a, b = b, a
	}
	a.Path, b.Path = r.command.Entry, r.command.Entry
	a.Namespace, b.Namespace = r.app.Namespace, r.app.Namespace
	before, after := []Owner{a}, []Owner{b}
	switch role {
	case ownerArrives, childOwnerArrives:
		before = nil
	case ownerLeaves, childOwnerLeaves:
		after = nil
	case coownerLeaves:
		before = []Owner{a, b}
	case coownerArrives:
		before, after = []Owner{b}, []Owner{a, b}
	case ownerRenamed, childOwnerRenamed, nestedOwnerRenamed:
		if r.app.Name == b.Name {
			before, after = after, before
		}
	}
	if role >= childOwnerArrives {
		r.lostChild(tb, before, after, role == nestedOwnerRenamed)
		return
	}
	r.move(tb, before, after)
}

func (r *entryScope) owners(tb testing.TB, owners []Owner, value string) packageState {
	tb.Helper()
	dir := r.command.Entry
	state := packageState{files: make(map[string]string)}
	input := r.value + ".yaml"
	cm := manifesttest.ConfigMap(r.app.Namespace, r.value, map[string]string{providerValue: value})
	state.files[path.Join(dir, input)] = manifesttest.YAML(cm)
	documents := slices.Grow([]runtime.Object{cm}, len(owners))
	resources := slices.Grow([]string{input}, len(owners))
	for i := range owners {
		documents = append(documents, declarePackage(state.files, dir, &owners[i]))
		resources = append(resources, owners[i].Name+".yaml")
	}
	state.files[path.Join(dir, kustFile)] = manifesttest.Resources(resources...)
	if len(owners) == 0 {
		state.docs = []map[string]any{modeledObject(cm)}
	}
	for i := range owners {
		state.docs = append(state.docs, owners[i].ownedDocuments(tb, documents...)...)
	}
	return state
}

func entryProducer(owners []Owner, dir string) testfixture.Producer {
	if len(owners) == 0 {
		return testfixture.Producer{Path: dir}
	}
	return testfixture.Producer{NamedResource: owners[0].identity()}
}

func (r *entryScope) move(tb testing.TB, before, after []Owner) {
	tb.Helper()
	cmd := &r.command
	left, right := r.owners(tb, before, r.app.Name), r.owners(tb, after, r.peer.Name)
	route := directoryComparison(r.plan, cmd.Entry, left.files, right.files)
	for i, root := range []string{baselineToken, repoToken} {
		cmd.root = root
		expected := &CLIProperty{Documents: [][]map[string]any{left.docs, right.docs}[i]}
		if len([][]Owner{before, after}[i]) == 0 {
			expected.Stderr = persistenceNotice(emptyScanMessage())
		}
		r.build(nil, "", expected)
	}
	want := &CLIProperty{Before: left.docs, Documents: right.docs}
	if len(before) <= 1 {
		want.Moves = []testfixture.ProducerMove{
			{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       manifest.KindConfigMap,
				Namespace:  r.app.Namespace,
				Name:       r.value,
				From:       entryProducer(before, cmd.Entry),
				To:         entryProducer(after, cmd.Entry),
				Suppressed: len(after) > 1,
			},
		}
	}
	r.invoke(cmd.diff(route, jsonFormat), want)
	missing := r.value + "-" + r.app.Name + ".yaml"
	files := slices.Grow([]string{missing, r.value + ".yaml"}, len(after))
	for _, o := range after {
		files = append(files, o.Name+".yaml")
	}
	r.edit(path.Join(cmd.Entry, kustFile), manifesttest.Resources(files...))
	var notes []diff.Suppression
	if len(before) > 1 {
		for i := range before {
			notes = append(
				notes,
				diff.Suppression{
					Parent: diff.Parent{NamedResource: before[i].identity(), Path: cmd.Entry},
					Count:  len(left.docs) / len(before),
				},
			)
		}
	} else {
		owner := entryProducer(after, cmd.Entry)
		notes = []diff.Suppression{
			{Parent: diff.Parent{NamedResource: owner.NamedResource, Path: owner.Path}, Count: len(left.docs)},
		}
	}
	rejected := r.rejectedEntry(tb, after, missing, notes)
	r.invoke(cmd.diff(route, jsonFormat), rejected).ProbeExits = [2]int{0, 1}
}

func (r *entryScope) lostChild(tb testing.TB, before, after []Owner, nested bool) {
	tb.Helper()
	cmd := &r.command
	dir := cmd.Entry
	child := Owner{Name: r.value, Namespace: r.app.Namespace, Path: r.peer.Path}
	base, head := make(map[string]string), make(map[string]string)
	file := child.Name + ".yaml"
	base[path.Join(child.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap(child.Namespace, child.Name, nil))
	base[path.Join(child.Path, kustFile)] = manifesttest.Resources(file)
	entry := &child
	if nested {
		driver := Owner{Name: r.app.Name + "-" + r.peer.Name, Namespace: child.Namespace, Path: r.app.Path}
		declarePackage(base, driver.Path, &child)
		base[path.Join(driver.Path, kustFile)] = manifesttest.Resources(file)
		entry = &driver
	}
	declarePackage(base, dir, entry)
	inputs := []string{entry.Name + ".yaml"}
	if len(before) > 0 {
		declarePackage(base, dir, &before[0])
		inputs = append(inputs, before[0].Name+".yaml")
	}
	base[path.Join(dir, kustFile)] = manifesttest.Resources(inputs...)
	missing := child.Name + ".yaml"
	inputs = []string{missing}
	if len(after) > 0 {
		declarePackage(head, dir, &after[0])
		inputs = append(inputs, after[0].Name+".yaml")
	}
	head[path.Join(dir, kustFile)] = manifesttest.Resources(inputs...)
	route := directoryComparison(r.plan, dir, base, head)
	cmd.Target, cmd.Scope = "ks", cliScope{Name: child.Name}
	notes := []diff.Suppression{{Parent: diff.Parent{NamedResource: child.identity(), Path: child.Path}, Count: 1}}
	r.invoke(cmd.diff(route, jsonFormat), r.rejectedEntry(tb, after, missing, notes))
}

func (r *entryScope) rejectedEntry(
	tb testing.TB,
	owners []Owner,
	missing string,
	notes []diff.Suppression,
) *CLIProperty {
	tb.Helper()
	dir := r.command.Entry
	if len(owners) > 0 {
		dir = "./" + dir
	}
	reason := missingEntryResource(dir, missing, false)
	var failure strings.Builder
	failure.WriteByte('\n')
	if len(owners) == 0 {
		fmt.Fprintf(&failure, "  ✗  %s snapshot: entry  path %q  %s\n", sideCurrent, dir, reason)
	}
	for i := range owners {
		name := owners[i].identity()
		fmt.Fprintf(&failure, "  ✗  %s snapshot: %s  %s  %s\n", sideCurrent, name.Kind, name.NamespacedName(), reason)
	}
	for i := range notes {
		notes[i].Side, notes[i].Reason = sideCurrent, reason
	}
	return withheld(tb, failure.String(), fmt.Sprintf("\n  ✗ %d failed\n", max(1, len(owners))), notes...)
}

func (r *entryScope) selfOwned(tb testing.TB, role uint64) {
	tb.Helper()
	cmd := &r.command
	files := map[string]string{}
	owner := r.app
	owner.Path = ""
	dir := cmd.Entry
	if role == plainAncestor {
		dir = path.Join(dir, r.value)
	}
	cm := manifesttest.ConfigMap("", r.value, nil)
	file := r.value + ".yaml"
	files[path.Join(r.peer.Path, file)] = manifesttest.YAML(cm)
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(file)
	if role == excludedParent {
		owner.Path = r.peer.Path
		dir = owner.Path
	}
	ks := declarePackage(files, dir, &owner)
	files[path.Join(dir, kustFile)] = manifesttest.Resources(owner.Name + ".yaml")
	files[kustFile] = manifesttest.Resources(dir, r.peer.Path)
	want := &CLIProperty{Documents: owner.ownedDocuments(tb, cm, ks)}
	switch role {
	case selectedAncestor:
		want.Documents = append(want.Documents, modeledObject(ks))
	case excludedParent:
		files[path.Join(dir, kustFile)] = manifesttest.Resources(owner.Name+".yaml", file)
		files[kustFile] = manifesttest.Resources(cmd.Entry)
		marker := manifesttest.ConfigMap(owner.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
		files[path.Join(cmd.Entry, file)] = manifesttest.YAML(marker)
		files[path.Join(cmd.Entry, kustFile)] = manifesttest.Resources(file)
		foreign := owner
		foreign.Name = r.peer.Name
		declarePackage(files, cmd.Entry, &foreign)
		cmd.Entry = "."
		want = &CLIProperty{
			Documents: []map[string]any{modeledObject(marker)},
			Stderr:    persistenceNotice(emptyScanMessage()),
		}
	}
	copyFiles(r.plan.Files, repository, files)
	r.build(nil, "", want)
}

func (r *entryScope) nestedOwner(tb testing.TB) {
	tb.Helper()
	dir := r.command.Entry
	child := r.peer
	child.Path = path.Join(dir, child.Name)
	files := map[string]string{}
	file := r.value + ".yaml"
	outer := manifesttest.ConfigMap(child.Namespace, r.app.Name, nil)
	inner := manifesttest.ConfigMap(child.Namespace, r.value, nil)
	ks := declarePackage(files, dir, &child)
	k := nativeKustomization([]string{child.Name + ".yaml", file, child.Name})
	k.NameSuffix = "-" + r.app.Name
	files[path.Join(dir, kustFile)] = manifesttest.YAML(k)
	files[path.Join(dir, file)] = manifesttest.YAML(outer)
	files[path.Join(child.Path, file)] = manifesttest.YAML(inner)
	files[path.Join(child.Path, kustFile)] = manifesttest.Resources(file)
	copyFiles(r.plan.Files, repository, files)
	ks.Name += k.NameSuffix
	outer.Name += k.NameSuffix
	child.Name = ks.Name
	owned := child.ownedDocument(tb, inner)
	inner.Name += k.NameSuffix
	r.build(
		nil,
		"",
		&CLIProperty{Documents: []map[string]any{owned, modeledObject(outer), modeledObject(inner), modeledObject(ks)}},
	)
}

func (r *entryScope) suspendedRow(target string, row map[string]any) {
	cmd := r.command
	cmd.Target, cmd.Format = target, jsonFormat
	row["suspend"] = true
	if target == "ks" {
		row[cliPruneKey] = false
	}
	r.invoke(cmd.get(), &CLIProperty{Format: jsonFormat, Documents: []map[string]any{row}})
}

func (r *entryScope) suspended(tb testing.TB, source manifest.NamedResource) {
	tb.Helper()
	driver := Owner{Name: r.app.Name, Path: r.app.Path, Namespace: system}
	driverPath, cmd := r.command.Entry, &r.command
	cmd.Entry, cmd.Format = driver.Path, yamlFormat
	owner := manifesttest.KustomizationFrom(
		system,
		driver.Name,
		"./"+driver.Path,
		manifesttest.GitSource("", source.Name),
	)
	child := Owner{Name: r.peer.Name, Namespace: r.app.Namespace, Path: r.value}
	ks := manifesttest.Kustomization(child.Namespace, child.Name, "./"+child.Path)
	ks.Spec.Suspend = true
	childFile := child.Name + ".yaml"
	hidden := manifesttest.Kustomization(child.Namespace, r.value, "./"+r.value)
	rng := rand.New(rand.NewPCG(*r.plan.Schema.Source.Seed, 1)) //nolint:gosec // Seeded chart choices.
	chart := chooseChart(rng, pinsPerOrigin, &r.app, &child)
	chart.Source.Namespace = child.Namespace
	ref := chart.Source
	ref.Namespace = ""
	release := testutil.HelmRelease(r.app.Name, child.Namespace, chart.Name, ref)
	release.Spec.Chart.Spec.Version = chart.Versions[0]
	release.Spec.Suspend = true
	repo := &sourcev1.HelmRepository{
		Name:      ref.Name,
		Namespace: child.Namespace,
		Spec:      sourcev1.HelmRepositorySpec{URL: chart.url(), Suspend: true},
	}
	artifact := release.Name + ".yaml"
	unlisted := release.DeepCopy()
	unlisted.Name = r.value
	k := nativeKustomization([]string{artifact, childFile})
	k.NameSuffix = "-" + r.value
	version := chart.Versions[chart.Selected]
	k.Patches = []types.Patch{
		recipePatch(manifest.KindHelmRelease, release.Name, replaceOperation("/spec/chart/spec/version", version)),
	}
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(driverPath, kustFile):            manifesttest.Resources(driver.Name + ".yaml"),
		path.Join(driverPath, driver.Name+".yaml"): manifesttest.YAML(owner),
		path.Join(cmd.Entry, childFile):            manifesttest.YAML(ks),
		path.Join(cmd.Entry, r.value+".yaml"):      manifesttest.YAML(hidden),
		path.Join(cmd.Entry, artifact):             manifesttest.Manifests(release, repo),
		path.Join(cmd.Entry, chart.Name+".yaml"):   manifesttest.YAML(unlisted),
		path.Join(cmd.Entry, kustFile):             manifesttest.YAML(k),
	})
	release.Spec.Chart.Spec.Version = version
	release.Name, repo.Name = release.Name+k.NameSuffix, repo.Name+k.NameSuffix
	child.Name, ks.Name = child.Name+k.NameSuffix, ks.Name+k.NameSuffix
	r.suspendedRow("hr", chart.inventory(&Owner{Name: release.Name, Namespace: release.Namespace}))
	artifacts := []map[string]any{modeledObject(repo), modeledObject(release)}
	for range 2 {
		r.build(nil, "", &CLIProperty{Documents: append(slices.Clone(artifacts), modeledObject(ks))})
	}
	r.suspendedRow("ks", child.inventory(manifest.NamedResource{Namespace: child.Namespace}))
	cmd.Entry = driverPath
	docs := driver.ownedDocuments(tb, repo, release, ks)
	r.build(nil, "", &CLIProperty{Documents: append(docs, modeledObject(owner))})
	cmd.Target, cmd.Entry = "hr", r.app.Path
	message := fmt.Sprintf(
		"\n  ‒  %s  %s/%s  suspended\n\n  ✓ 0 passed · 1 skipped   <DUR>\n",
		manifest.KindHelmRelease,
		release.Namespace,
		release.Name,
	)
	r.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: &message})
	r.activate(tb, k, &child, artifacts)
}

func (r *entryScope) activate(tb testing.TB, k *types.Kustomization, child *Owner, artifacts []map[string]any) {
	tb.Helper()
	cmd := &r.command
	cmd.Target = allTarget
	child.Path = r.peer.Path
	ks := manifesttest.Kustomization(child.Namespace, r.peer.Name, "./"+child.Path)
	childFile := r.peer.Name + ".yaml"
	file := r.app.Name + "-" + r.peer.Name + ".yaml"
	input := manifesttest.ConfigMap(child.Namespace, r.app.Name, map[string]string{substitutionKey: r.value})
	output := manifesttest.ConfigMap("", r.value, nil)
	k.Resources = append(k.Resources, file)
	r.edit(path.Join(cmd.Entry, file), manifesttest.YAML(input))
	r.edit(path.Join(cmd.Entry, kustFile), manifesttest.YAML(k))
	r.edit(path.Join(cmd.Entry, childFile), manifesttest.YAML(ks))
	r.edit(path.Join(child.Path, kustFile), manifesttest.Resources(file))
	r.edit(path.Join(child.Path, file), manifesttest.YAML(output))
	ks.Name = child.Name
	input.Name += k.NameSuffix
	leaf := child.ownedDocument(tb, output)
	docs := append(slices.Clone(artifacts), modeledObject(input), modeledObject(ks), leaf)
	for range 2 {
		r.build(nil, "", &CLIProperty{Documents: docs})
	}
	r.build(child, "", &CLIProperty{Documents: []map[string]any{leaf}})
	k.Resources, k.Patches = []string{childFile, file}, nil
	ks.Name = r.peer.Name
	ks.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, input.Name)
	account := &corev1.ServiceAccount{
		Name:        r.value,
		Annotations: map[string]string{providerValue: "$" + "{" + substitutionKey + "}"},
	}
	r.edit(path.Join(cmd.Entry, kustFile), manifesttest.YAML(k))
	r.edit(path.Join(cmd.Entry, childFile), manifesttest.YAML(ks))
	r.edit(path.Join(child.Path, file), manifesttest.YAML(account))
	ks.Name = child.Name
	account.Annotations[providerValue] = r.value
	cmd.Skip.Argument = new(manifest.KindConfigMap)
	for range 2 {
		r.build(nil, "", &CLIProperty{Documents: []map[string]any{modeledObject(ks), child.ownedDocument(tb, account)}})
	}
}

func (r *entryScope) ownershipCycle(tb testing.TB) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	r.plan.Schema.Repositories[0] = fixtureRepository(source)
	dir := r.command.Entry
	r.command.Entry = "."
	shared := []Owner{r.app, r.peer}
	slices.SortFunc(shared, func(a, b Owner) int { return strings.Compare(a.Name, b.Name) })
	files := map[string]string{
		path.Join(r.app.Path, source.Name+".yaml"): manifesttest.Manifests(localGitRepository(source)),
	}
	member := r.value + ".yaml"
	refs := slices.Grow([]string{member}, len(shared))
	for i := range shared {
		actor := &shared[i]
		actor.Path, actor.Namespace = dir, source.Namespace
		file := actor.Name + ".yaml"
		refs = append(refs, file)
		files[path.Join(dir, file)] = manifesttest.Manifests(fluxKustomization(actor, source))
	}
	files[path.Join(dir, kustFile)] = manifesttest.Resources(refs...)
	state := func(value string) packageState {
		inputs := maps.Clone(files)
		doc := manifesttest.ConfigMap(r.app.Namespace, r.value, map[string]string{providerValue: value})
		inputs[path.Join(dir, member)] = manifesttest.Manifests(doc)
		return packageState{files: inputs, resource: shared[0].ownedDocument(tb, doc)}
	}
	before, after := state(r.app.Name), state(r.peer.Name)
	route := directoryComparison(r.plan, r.command.Entry, before.files, after.files)
	hunk := testutil.UnifiedResource(tb, dir, before.resource, after.resource)
	r.invoke(r.command.diff(route, diffVerb), &CLIProperty{Stdout: &hunk})
}
