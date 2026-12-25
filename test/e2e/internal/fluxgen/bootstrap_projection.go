package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	detachedSync  = 13
	containedSync = 15
	// SyncProjectionLayouts counts the independent projection and reach shapes.
	SyncProjectionLayouts = containedSync + 1
)

// NamedSync identifies layouts with a separate sync name and declaration scope.
func NamedSync(seed uint64) bool { return seed%SyncProjectionLayouts >= detachedSync }

// GenerateSyncProjection compares direct, blocked and patched sync owners under different entry paths.
func GenerateSyncProjection(alias bool) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()
		const failedPatch, duplicate, implicit, integrated = 3, 4, 6, 10
		role := seed % SyncProjectionLayouts
		r := newEntryScope(seed, role)
		source := repositorySource(seed)

		r.command.cache = ""
		r.command.Format = yamlFormat
		switch {
		case role >= detachedSync:
			if !alias {
				source = manifest.BootstrapSourceID
			}
			r.scopeWorkloads(tb, source, role != detachedSync, role == containedSync)
		case role == failedPatch:
			r.invalidSyncPatch(tb, source)
		case role >= integrated:
			r.unavailableSync(source, role-integrated)
		case role >= implicit:
			r.aliasCheckout(tb, source, role-implicit)
		case role >= duplicate:
			r.reapplyCheckout(tb, source, role == duplicate)
		default:
			r.projectSync(source, role)
		}
		return r.plan, r.want
	}
}

func (r *entryScope) projectSync(source manifest.NamedResource, role uint64) {
	entry := r.command.Entry
	selected := path.Join(entry, r.peer.Name)
	app := r.app
	app.Namespace = source.Namespace
	owners := []Owner{app}
	if role == 1 {
		source.Kind, source.Name = sourcev1.OCIRepositoryKind, source.Namespace
		r.command.Entry = path.Join(r.value, selected)
		owners = r.allOwners
	}
	origin := ChartOrigin{Source: source, Name: r.peer.Name}
	instance := syncInstance(r.plan, source, selected)
	instance.Spec.Distribution = fluxopv1.Distribution{Version: fluxVersion, Registry: origin.host() + "/" + app.Name}
	instance.Spec.Sync.URL = origin.url()
	driver := r.value + ".yaml"
	producer := path.Join(selected, driver)
	appFile := app.Name + ".yaml"
	files := map[string]string{}
	if source.Kind == sourcev1.GitRepositoryKind {
		if role == 0 {
			r.plan.Schema.Repositories[0].Remotes[0].URL = instance.Spec.Sync.URL
		}
		files[path.Join(selected, kustFile)] = manifesttest.Resources(driver, appFile)
		files[path.Join(selected, appFile)] = manifesttest.YAML(fluxKustomization(&app, source))
		files[path.Join(app.Path, kustFile)] = manifesttest.Resources(driver)
		files[path.Join(app.Path, driver)] = manifesttest.YAML(manifesttest.ConfigMap(r.app.Namespace, app.Name, nil))
	} else {
		instance.Spec.Sync.Path = "./" + selected
		instance.Spec.Sync.Ref = r.value
		producer = path.Join(r.command.Entry, owners[0].Name, app.Name, driver)
		for i := range owners {
			o := &owners[i]
			o.Namespace = source.Namespace
			if i != 0 {
				o.Path = path.Join(selected, source.Namespace, o.Name, app.Name)
			}
			files[path.Join(r.command.Entry, o.Name, appFile)] = manifesttest.YAML(fluxKustomization(o, source))
		}
	}
	files[producer] = manifesttest.YAML(instance)
	copyFiles(r.plan.Files, repository, files)
	check := func(want *CLIProperty) { r.invoke(r.command.step(testVerb, cliScope{}), want) }
	if source.Kind == sourcev1.GitRepositoryKind {
		check(&CLIProperty{Stdout: passedTests(app.identity(), source)})
	} else {
		sync := Owner{Name: source.Name, Namespace: source.Namespace, Path: selected}
		check(projectionRows(source, append(slices.Clone(owners), sync), nil, syncUnavailable))
	}
	r.blockedProjection(&origin, owners, producer)
}

func (r *entryScope) blockedProjection(
	origin *ChartOrigin,
	owners []Owner,
	producer string,
) {
	source := origin.Source
	blocked := &fluxopv1.ResourceSet{
		Name:      r.peer.Name,
		Namespace: source.Namespace,
		Spec: fluxopv1.ResourceSetSpec{
			DependsOn: []fluxopv1.Dependency{
				{
					APIVersion: apix.SchemeGroupVersion.String(),
					Kind:       manifest.KindCustomResourceDefinition,
					Name:       "helmreleases." + helmv2.GroupVersion.Group,
				},
			},
			ResourcesTemplate: r.plan.Files[path.Join(repository, producer)],
		},
	}
	check := func(state projectionState) {
		r.edit(producer, manifesttest.YAML(blocked))
		r.invoke(r.command.step(testVerb, cliScope{}), projectionRows(source, owners, blocked, state))
	}
	state := syncUnavailable
	if source.Kind == sourcev1.OCIRepositoryKind || r.plan.Schema.Repositories[0].Remotes[0].URL != origin.url() {
		state = syncAbsent
	}
	check(state)
	if source.Kind == sourcev1.OCIRepositoryKind {
		chart := source
		chart.Name = owners[0].Name
		release := testutil.HelmRelease(chart.Name, source.Namespace, "", chart)
		blocked.Spec.ResourcesTemplate = manifesttest.YAML(release)
		check(syncUnavailable)
	}
}

type projectionState uint8

const (
	syncAvailable projectionState = iota
	syncUnavailable
	syncAbsent
)

func projectionRows(
	source manifest.NamedResource,
	owners []Owner,
	producer *fluxopv1.ResourceSet,
	state projectionState,
) *CLIProperty {
	slices.SortFunc(owners, func(a, b Owner) int { return strings.Compare(a.Name, b.Name) })
	var rows strings.Builder
	rows.WriteByte('\n')
	passed, failed, blocked := 0, 0, 0
	if state != syncAbsent && source.Kind == sourcev1.GitRepositoryKind {
		rows.WriteString(passedRows(owners[0].identity(), source))
		passed = 2
	} else {
		for i := range owners {
			o := &owners[i]
			id := o.identity()
			if state == syncAbsent {
				fmt.Fprintf(
					&rows,
					"  ⊘  %s  %s  blocked by %s (not found)\n",
					id.Kind,
					id.NamespacedName(),
					source.NamespacedName(),
				)
				blocked++
				continue
			}
			if state == syncAvailable && id.Name == source.Name {
				rows.WriteString(passedRows(id))
				passed++
				continue
			}
			fmt.Fprintf(&rows, "  ✗  %s  %s  %s\n", id.Kind, id.NamespacedName(), missingCheckoutPath(o.Path))
			failed++
		}
		if state != syncAbsent {
			rows.WriteString(passedRows(source))
			passed++
		}
	}
	if producer != nil {
		fmt.Fprintf(
			&rows,
			"  ⊘  %-13s  %s/%s  blocked by %s (not found)\n",
			manifest.KindResourceSet,
			producer.Namespace,
			producer.Name,
			producer.Spec.DependsOn[0].Name,
		)
		blocked++
	}
	fmt.Fprintf(&rows, "\n  ✗ %d passed", passed)
	if failed > 0 {
		fmt.Fprintf(&rows, " · %d failed", failed)
	}
	if blocked > 0 {
		fmt.Fprintf(&rows, " · %d blocked", blocked)
	}
	rows.WriteString("   <DUR>\n")
	return &CLIProperty{Code: 1, Stdout: new(rows.String())}
}

func (r *entryScope) invalidSyncPatch(tb testing.TB, source manifest.NamedResource) {
	tb.Helper()
	dir := r.command.Entry
	instance := syncInstance(r.plan, source, dir)
	instance.Spec.Distribution = fluxopv1.Distribution{
		Version:  fluxVersion,
		Registry: r.value + ".invalid/" + r.peer.Name,
	}
	badPath := "/" + r.value + "/" + r.peer.Name
	failed := fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Kind: manifest.KindKustomization, Name: source.Name},
		Patch:  addPatch(badPath, r.app.Name),
	}}}
	file := r.value + ".yaml"
	recipe := nativeKustomization([]string{file, r.app.Name})
	recipe.Patches = []types.Patch{
		{
			Target: &types.Selector{Kind: fluxopv1.FluxInstanceKind, Name: instance.Name},
			Patch:  addPatch("/spec/kustomize", failed),
		},
	}
	child := path.Join(dir, r.app.Name)
	data := manifesttest.ConfigMap("", r.app.Name, map[string]string{providerValue: r.peer.Name})
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(dir, kustFile):   manifesttest.YAML(recipe),
		path.Join(dir, file):       manifesttest.YAML(instance),
		path.Join(child, kustFile): manifesttest.Resources(file),
		path.Join(child, file):     manifesttest.YAML(data),
	})
	r.command.Entry = child
	r.build(
		nil,
		"",
		&CLIProperty{
			Stdout: new(cliModelYAML(tb, []map[string]any{modeledObject(data)})),
			Stderr: warningNotice(emptyScanMessage()),
		},
	)
	r.command.Entry = dir
	reason := fmt.Sprintf(
		"flate error: kustomize build: transform patch: add operation does not apply: doc is missing path: %q: missing value\n",
		badPath,
	)
	r.build(nil, "", &CLIProperty{Code: 1, Stdout: new(""), Stderr: reason})
}

func (r *entryScope) reapplyCheckout(tb testing.TB, source manifest.NamedResource, add bool) {
	tb.Helper()
	owner := r.app
	owner.Path, owner.Namespace = r.command.Entry, source.Namespace
	ks := fluxKustomization(&owner, source)
	ks.Spec.SourceRef.Namespace = ""
	git := localGitRepository(source)
	label := map[string]string{r.value + ".invalid/" + r.peer.Name: owner.Name}
	annotation := &kustomizev1.Kustomization{Name: ks.Name, Annotations: label}
	target := types.Patch{
		Target: &types.Selector{Kind: manifest.KindKustomization, Name: ks.Name},
		Patch:  manifesttest.MergePatch(annotation),
	}
	dir := path.Join(owner.Path, r.peer.Name)
	file := r.value + ".yaml"
	r.plan.Schema.Commits = nil
	comparison := writeComparison(r.plan, Committed, owner.Path, func(side Side) map[string]string {
		recipe := nativeKustomization([]string{r.peer.Name})
		if (side == Head) == add {
			recipe.Patches = []types.Patch{target}
		}
		return map[string]string{
			path.Join(owner.Path, kustFile): manifesttest.YAML(recipe),
			path.Join(dir, kustFile):        manifesttest.Resources(file),
			path.Join(dir, file):            manifesttest.Manifests(git, ks),
		}
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*comparison.prepare}
	plain := owner.ownedDocument(tb, ks)
	ks.Annotations = label
	changed := owner.ownedDocument(tb, ks)
	if !add {
		changed, plain = plain, changed
	}
	docs := []map[string]any{owner.ownedDocument(tb, git), changed}
	r.build(nil, "", &CLIProperty{Stdout: new(cliModelYAML(tb, docs))})
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: passedTests(owner.identity(), source)})
	delta := testutil.UnifiedResource(tb, owner.Path, plain, changed)
	r.invoke(r.command.diff(comparison, diffVerb), &CLIProperty{Stdout: &delta})
}

func missingCheckoutPath(dir string) string {
	first, _, _ := strings.Cut(dir, "/")
	return fmt.Sprintf(
		"kustomization path is not a directory: ./%[1]s: resolve ./%[1]s: stat %[2]s: file does not exist",
		dir,
		first,
	)
}

func (r *entryScope) registrySync(source manifest.NamedResource) *fluxopv1.FluxInstance {
	origin := ChartOrigin{Source: source, Name: r.value}
	instance := syncInstance(r.plan, source, r.command.Entry)
	instance.Spec.Distribution = fluxopv1.Distribution{Version: fluxVersion, Registry: origin.host() + "/" + r.app.Name}
	instance.Spec.Sync.Ref, instance.Spec.Sync.URL = r.value, origin.url()
	return instance
}

func (r *entryScope) aliasCheckout(tb testing.TB, source manifest.NamedResource, role uint64) {
	tb.Helper()
	const declare = 3
	kinds := [...]string{
		sourcev1.GitRepositoryKind,
		sourcev1.OCIRepositoryKind,
		sourcev1.BucketKind,
		sourcev1.OCIRepositoryKind,
	}
	source.Kind = kinds[role]
	if role == declare {
		source.Name = source.Namespace
	}
	entry := r.command.Entry
	owner := r.app
	owner.Namespace = source.Namespace
	ks := fluxKustomization(&owner, source)
	ks.Spec.SourceRef.Namespace = ""
	declaration := path.Join(entry, owner.Name+".yaml")
	file := r.value + ".yaml"
	data := manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
	before := owner.ownedDocument(tb, data)
	data.Data[providerValue] = owner.Name
	after := owner.ownedDocument(tb, data)
	var instance *fluxopv1.FluxInstance
	if role == declare {
		instance = r.registrySync(source)
	}
	r.plan.Schema.Commits = nil
	comparison := writeComparison(r.plan, Committed, entry, func(side Side) map[string]string {
		if side == Base {
			data.Data[providerValue] = r.value
		} else {
			data.Data[providerValue] = owner.Name
		}
		files := map[string]string{
			declaration:                     manifesttest.YAML(ks),
			path.Join(owner.Path, kustFile): manifesttest.Resources(file),
			path.Join(owner.Path, file):     manifesttest.YAML(data),
		}
		if instance != nil && side == Head {
			files[path.Join(entry, r.peer.Name+".yaml")] = manifesttest.YAML(instance)
		}
		return files
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*comparison.prepare}
	r.command.Target = "ks"
	r.command.Scope = cliScope{Name: owner.Name, Namespace: owner.Namespace}
	check := func() {
		r.invoke(r.command.step(testVerb, r.command.Scope), &CLIProperty{Stdout: passedTests(owner.identity())})
		r.build(nil, "", &CLIProperty{Stdout: new(cliModelYAML(tb, []map[string]any{after}))})
	}
	check()
	if instance != nil {
		r.command.Entry = "."
		check()
		r.command.Entry = entry
	}
	r.invoke(
		r.command.diff(comparison, diffVerb),
		&CLIProperty{Stdout: new(testutil.UnifiedResource(tb, owner.Path, before, after))},
	)
	if instance != nil {
		r.restoreProjection(comparison.restore)
		r.invoke(
			r.command.diff(comparisonInput{flag: baseFlag + "=@@commit:" + headCommit + "@@"}, diffVerb),
			&CLIProperty{Stdout: new(testutil.UnifiedResource(tb, owner.Path, after, before))},
		)
	}
}

func (r *entryScope) restoreProjection(restore *testfixture.Operation) {
	c := &r.plan.Schema.Case
	c.Steps = append(c.Steps, testfixture.Step{ID: baseCommit, Edit: restore})
}

func (r *entryScope) unavailableSync(source manifest.NamedResource, role uint64) {
	const direct, oneSided = 0, 2
	source.Kind, source.Name = sourcev1.OCIRepositoryKind, source.Namespace
	entry := r.command.Entry
	instance := r.registrySync(source)
	var producer *fluxopv1.ResourceSet
	var declaration runtime.Object = instance
	if role != direct {
		producer = &fluxopv1.ResourceSet{
			Name:      r.value,
			Namespace: source.Namespace,
			Spec: fluxopv1.ResourceSetSpec{
				DependsOn: []fluxopv1.Dependency{
					{
						APIVersion: apix.SchemeGroupVersion.String(),
						Kind:       manifest.KindCustomResourceDefinition,
						Name:       "fluxinstances." + fluxopv1.GroupVersion.Group,
					},
				},
				Resources: []*apix.JSON{manifesttest.JSON(instance)},
			},
		}
		declaration = producer
	}
	owners := r.allOwners
	for i := range owners {
		owners[i].Namespace = source.Namespace
	}
	target := owners[0]
	r.plan.Schema.Commits = nil
	route := writeComparison(r.plan, Committed, entry, func(side Side) map[string]string {
		if role == oneSided && side == Base {
			empty := nativeKustomization(nil)
			empty.ConfigMapGenerator = []types.ConfigMapArgs{
				{Name: r.value, LiteralSources: []string{providerValue + "=" + r.peer.Name}},
			}
			empty.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
			return map[string]string{path.Join(entry, kustFile): manifesttest.YAML(empty)}
		}
		files := map[string]string{path.Join(entry, r.value+".yaml"): manifesttest.YAML(declaration)}
		for i := range owners {
			o := &owners[i]
			ks := fluxKustomization(o, source)
			ks.Spec.SourceRef.Namespace = ""
			if side == Head && o.Name == target.Name {
				ks.Spec.Interval.Duration += time.Minute
			}
			files[path.Join(entry, o.Name+".yaml")] = manifesttest.YAML(ks)
		}
		return files
	})
	r.plan.Schema.Case.Setup = []testfixture.Operation{*route.prepare}
	list := slices.Clone(owners)
	if role == direct {
		list = append(list, Owner{Name: source.Name, Namespace: source.Namespace, Path: entry})
	}
	state := syncAvailable
	if role != direct {
		state = syncAbsent
	}
	r.invoke(r.command.step(testVerb, cliScope{}), projectionRows(source, list, producer, state))
	r.command.Target, r.command.Scope = "ks", cliScope{Name: target.Name, Namespace: target.Namespace}
	r.failedCheckout(source, &target, role)
}

func (r *entryScope) failedCheckout(source manifest.NamedResource, target *Owner, role uint64) {
	const direct, oneSided = 0, 2
	id := target.identity()
	fail := func(reason string) *CLIProperty { return &CLIProperty{Stdout: new(""), Code: 1, Stderr: reason} }
	build := missingSourceDiagnostic(source, id, false)
	delta := missingSourceDiagnostic(source, id, true)
	changed := build
	if role == direct {
		reason := missingCheckoutPath(target.Path)
		row := func(prefix string) string {
			return fmt.Sprintf("\n  ✗  %s%s  %s  %s\n", prefix, id.Kind, id.NamespacedName(), reason)
		}
		summary := "\n  ✗ 1 failed\n"
		build = row("") + summary
		file := path.Join(r.command.Entry, target.Name+".yaml")
		changed = row(
			"",
		) + fmt.Sprintf(
			"flate error: compare base ordering outputs: reconcile completed with 1 failure(s):\n  %s (%s): %s\n",
			id.String(),
			file,
			reason,
		) + summary
		suppression := fmt.Sprintf(
			"[%s] %s %s: 0 objects withheld; diff suppressed (failed on both sides: orig: %s; current: %s)",
			manifest.WarnDiffSuppressed,
			id.Kind,
			id.NamespacedName(),
			reason,
			reason,
		)
		delta = row("orig snapshot: ") + row("current snapshot: ") + warningNotice(suppression) + "\n  ✗ 2 failed\n"
	}
	if role != oneSided {
		r.build(nil, "", fail(build))
		inv := r.build(nil, "", fail(changed))
		inv.Argv = append(inv.Argv, baseFlag+"=@@commit:"+baseCommit+"@@")
	}
	for i, ref := range []string{baseCommit, headCommit} {
		if i != 0 {
			r.restoreProjection(&testfixture.Operation{Commit: baseCommit})
		}
		probes := [2]int{1, 1}
		if role == oneSided {
			probes[i] = 0
			prefix := []string{"current snapshot: ", "orig snapshot: "}[i]
			warnings := make([]string, 0, len(r.allOwners)-1)
			for j := 1; j < len(r.allOwners); j++ {
				peer := r.allOwners[j].identity()
				warnings = append(
					warnings,
					fmt.Sprintf(
						"[%s] %s%s %s: dependencies failed: %s: dependency not found\n      blocked by %[5]s",
						manifest.WarnUnrelatedFailure,
						prefix,
						peer.Kind,
						peer.NamespacedName(),
						source.String(),
					),
				)
			}
			delta = "\n" + missingInputRow(
				prefix,
				source,
				id.NamespacedName(),
			) + warningNotice(
				warnings...) + "\n  ✗ 1 failed · 1 blocked\n"
		}
		inv := r.invoke(
			r.command.diff(comparisonInput{flag: baseFlag + "=@@commit:" + ref + "@@"}, diffVerb),
			fail(delta),
		)
		inv.ProbeExits = probes
	}
}
