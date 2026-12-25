package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/kio/filters"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func selectionMissReason(kind, name string, paired bool) string {
	input := "--path"
	if paired {
		input += " or --path-orig"
	}
	return fmt.Sprintf("flate error: no %s named %q in %s\n", kind, name, input)
}

func selectionMiss(kind, name string, paired bool, warnings ...string) *CLIProperty {
	reason := selectionMissReason(kind, name, paired)
	return &CLIProperty{Code: 1, Stdout: new(""), Stderr: reason + persistenceNotice(warnings...)}
}

func failedEntry(dir, reason string) string {
	return fmt.Sprintf("  ✗  entry  path %q  %s\n", dir, reason)
}

func (r *identityRun) membershipFailure(name, entry, dir string) string {
	const pattern = "cannot establish membership for %s at --path %q in owning %s"
	return fmt.Sprintf(pattern, r.idFor(name), path.Join(repoToken, entry), testutil.KustomizationID("", dir))
}

const (
	invalidProjection = iota
	unrelatedTest
	externalTest
	invalidComponent
	recursive
)

func (r *identityRun) projectionFailure(tb testing.TB, s *identitySite, mode uint64) string {
	tb.Helper()
	wrap := func(name, cause string) string {
		detail := fmt.Sprintf("recursed accumulation of path '%s': %s", path.Join(repoToken, r.bundle, name), cause)
		return fmt.Sprintf("accumulating components: accumulateDirectory: %q", detail)
	}
	if mode == recursive {
		a, b := r.app.Name, r.peer.Name
		s.owner.Spec.TargetNamespace = ""
		s.index.Resources = s.index.Resources[:1]
		s.index.Components = []string{a}
		for _, pair := range [][2]string{{a, b}, {b, a}} {
			config := types.Kustomization{APIVersion: types.ComponentVersion, Kind: types.ComponentKind}
			config.Components = []string{path.Join("..", pair[1])}
			s.files[path.Join(r.bundle, pair[0], kustFile)] = manifesttest.YAML(config)
		}
		const cycle = "cycle detected: candidate root '%[1]s' contains visited root '%[1]s'"
		cause := fmt.Sprintf(cycle, path.Join(repoToken, r.bundle, a))
		return wrap(a, wrap(b, fmt.Sprintf("accumulating components: loader.New %q", cause)))
	}
	s.definition.Namespace = r.app.Name
	s.definition.Resources = append(s.definition.Resources, relativeTo(tb, r.app.Path, r.bundle))
	s.owner = nil
	name := r.root.Name
	cm := manifesttest.ConfigMap("", name, map[string]string{providerValue: r.value})
	s.index.Resources = []string{r.peer.Name + ".yaml", name + ".yaml"}
	s.files[path.Join(r.bundle, name+".yaml")] = manifesttest.YAML(cm)
	if mode == unrelatedTest || mode == externalTest {
		test := fluxpatch.JSON6902{Op: "test", Path: objectNamePath, Value: manifesttest.JSON(r.app.Name)}
		patch := recipePatch(manifest.KindKustomization, r.peer.Name, test)
		patch.Target.Group = r.peer.identity().Group
		r.installPatch(s, patch, mode == externalTest, false)
		return "testing value /metadata/name failed: test failed"
	}
	op := replaceOperation("/data/missing/value", r.peer.Name)
	component := mode == invalidComponent
	r.installPatch(s, recipePatch(manifest.KindConfigMap, name, op), component && r.externalPatch, component)
	const bad = "replace operation does not apply: doc is missing path: /data/missing/value: missing value"
	if component {
		return wrap(r.app.Name, bad)
	}
	return bad
}

func (r *identityRun) failedProjection(tb testing.TB, mode uint64) {
	tb.Helper()
	s := r.site()
	reason := r.projectionFailure(tb, &s, mode)
	r.publishSite(&s)
	expand := func(dir string) string {
		const pattern = "kustomize build %s: accumulating resources: accumulation err='accumulating resources from '%s': readfile %s: invalid argument': recursed accumulation of path '%s': %s"
		child := relativeTo(tb, dir, r.bundle)
		return fmt.Sprintf(pattern, dir, child, r.bundle, path.Join(repoToken, r.bundle), reason)
	}
	root := r.root.identity().NamespacedName()
	const row = "\n  ✗  %s  %s  %s\n         blocks %s\n"
	report := fmt.Sprintf(row, manifest.KindKustomization, root, expand("./"+r.root.Path), root)
	full := &CLIProperty{Code: 1, Stdout: new(""), Stderr: report + persistenceNotice() + blockedSummary}
	why := r.membershipFailure(s.name, s.entry, r.root.Path)
	named := "\n" + failedEntry(r.root.Path, why+": "+expand(r.root.Path))
	failures := 1
	if mode != recursive {
		named += failedEntry(r.app.Path, expand(r.app.Path))
		failures++
	}
	named += persistenceNotice() + fmt.Sprintf("\n  ✗ %d failed\n", failures)
	r.compareSelection(&s, manifest.KindConfigMap, full, &CLIProperty{Code: 1, Stdout: new(""), Stderr: named})
}

func (r *identityRun) emptyLookup(mode uint64) {
	const (
		removed = iota
		invalid
		malformed
	)
	dir := r.app.Path
	sibling := path.Join(dir, r.peer.Name)
	source := manifest.NamedResource{Kind: manifest.KindOCIRepository, Name: r.root.Name}
	release := testutil.HelmRelease(r.release.Name, r.app.Name, "", source)
	source.Namespace = r.app.Name
	op := replaceOperation("/metadata/missing/name", r.source.Name)
	target := recipePatch(manifest.KindHelmRelease, release.Name, op)
	if mode == removed {
		deletion := manifesttest.Document(release)
		delete(deletion, "spec")
		delete(deletion, "status")
		deletion["$patch"] = "delete"
		target.Patch = manifesttest.YAML(deletion)
	}
	name := release.Name + ".yaml"
	recipe := nativeKustomization([]string{path.Join(path.Base(r.leaf), name)})
	recipe.Patches = []types.Patch{target}
	body := manifesttest.YAML(recipe)
	reason := "kustomize build " + dir + ": replace operation does not apply: doc is missing path: /metadata/missing/name: missing value"
	count := 1
	if mode == malformed {
		body = string(manifesttest.JSON(recipe).Raw)
		body = body[:len(body)-1]
		reason = "flux kustomize generator: error converting YAML to JSON: yaml: line 1: did not find expected ',' or '}'"
		count = 0
	}
	files := map[string]string{
		path.Join(dir, kustFile):     body,
		path.Join(sibling, kustFile): manifesttest.Resources(r.root.Name + ".yaml"),
		path.Join(r.leaf, name):      manifesttest.YAML(release),
	}
	copyFiles(r.plan.Files, repository, files)
	parent := r.idFor(release.Name)
	const issue = "[%s] %s %s: not found; required by\n      %s"
	flags := fmt.Sprintf(issue, manifest.WarnUnrelatedFailure, source.Kind, source.NamespacedName(), parent)
	const rowPattern = "  ✗  %s  %s  not found\n         required by %s\n"
	miss := fmt.Sprintf(rowPattern, source.Kind, source.NamespacedName(), parent.NamespacedName())
	notice := persistenceNotice(emptyScanMessage())
	if mode == malformed {
		notice = persistenceNotice()
	}
	row := "\n" + failedEntry(dir, reason)
	full := &CLIProperty{Code: 1, Stdout: new(""), Stderr: row + miss + notice + "\n  ✗ 2 failed · 1 blocked\n"}
	narrow := &CLIProperty{Code: 1, Stdout: new(""), Stderr: row + persistenceNotice(flags) + "\n  ✗ 1 failed\n"}
	if mode == removed {
		full = &CLIProperty{Stdout: new(""), Stderr: notice}
		narrow = selectionMiss(manifest.KindHelmRelease, r.source.Name, false, flags)
	}
	s := identitySite{full: dir, entry: r.leaf, name: r.source.Name}
	narrow.Work = &PackageWork{Excluded: sibling, Builds: map[string]int{dir: count}}
	if mode == removed {
		s.warm = &PackageWork{Excluded: sibling}
	}
	r.compareSelection(&s, manifest.KindHelmRelease, full, narrow)
}

func (r *identityRun) differentTarget(tb testing.TB) {
	tb.Helper()
	files := r.packageFiles()
	for _, owner := range []*Owner{&r.app, &r.peer} {
		k := r.owner(owner)
		k.Spec.TargetNamespace = owner.Name
		if owner == &r.peer {
			r.invalidTarget(k)
		}
		files[path.Join(r.bundle, owner.Name+".yaml")] = manifesttest.YAML(k)
	}
	copyFiles(r.plan.Files, repository, files)
	r.command.Format = yamlFormat
	r.command.Scope = cliScope{Name: r.release.Name, Namespace: r.app.Name}
	success := r.rendered(tb, r.release.Name)
	for i := range 2 {
		builds := map[string]int{"./" + r.peer.Path: 0}
		if i == 0 {
			builds["./"+r.app.Path] = 1
		}
		success.Work = &PackageWork{Builds: builds}
		r.build(nil, "", success)
	}
}

func (r *identityRun) referenceSwap(s *identitySite) {
	recipe := s.definition
	recipe.Namespace = ""
	schema := r.root.Name + ".json"
	config := r.root.Name + ".yaml"
	recipe.OpenAPI = map[string]string{"path": schema}
	recipe.Configurations = []string{config}
	gvk := metav1.GroupVersionKind{
		Group:   helmv2.GroupVersion.Group,
		Version: helmv2.GroupVersion.Version,
		Kind:    manifest.KindHelmRelease,
	}
	uri := path.Join("/apis", helmv2.GroupVersion.String(), "helmreleases")
	s.files[path.Join(r.app.Path, schema)] = string(
		manifesttest.JSON(map[string]any{"swagger": "2.0", "paths": map[string]any{
			uri: map[string]any{"get": map[string]metav1.GroupVersionKind{"x-kubernetes-group-version-kind": gvk}},
		}}).Raw,
	)
	spec := types.FieldSpec{Gvk: resid.NewGvk(gvk.Group, "", gvk.Kind), Path: "metadata/name"}
	s.files[path.Join(r.app.Path, config)] = testutil.NameReferences("v1", &spec, manifest.KindConfigMap)
	inputs := recipe.Resources
	recipe.Resources = nil
	for i, name := range []string{s.name, s.sibling} {
		dir := path.Join(path.Dir(inputs[i]), r.app.Name)
		recipe.Resources = append(recipe.Resources, inputs[i], dir)
		release := r.input(r.app.Name)
		release.Name, release.Namespace = name, r.app.Name
		s.files[path.Join(r.app.Path, inputs[i])] = manifesttest.YAML(release)
		pkg := nativeKustomization([]string{config})
		key := s.name
		if i == 0 {
			key = s.sibling
			pkg.Patches = []types.Patch{
				recipePatch(manifest.KindConfigMap, key, replaceOperation(objectNamePath, s.name)),
			}
		} else {
			pkg.NamePrefix = r.app.Name + "-"
		}
		s.files[path.Join(r.app.Path, dir, config)] = manifesttest.YAML(manifesttest.ConfigMap(r.app.Name, key, nil))
		s.files[path.Join(r.app.Path, dir, kustFile)] = manifesttest.YAML(pkg)
	}
}

const (
	_ = iota
	insideFirst
	fifo
	reordered
	localOnly
	reference
	namespace
)

func (r *identityRun) orderEntries(s *identitySite, order uint64) {
	r.parentSite(s, 0)
	recipe := s.definition
	lookup := r.app.Name
	if order <= localOnly {
		recipe.Patches = []types.Patch{
			recipePatch(manifest.KindHelmRelease, s.sibling, replaceOperation(objectNamePath, lookup)),
		}
		if order != insideFirst {
			slices.Reverse(recipe.Resources)
		}
	}
	switch order {
	case fifo:
		recipe.SortOptions = &types.SortOptions{Order: types.FIFOSortOrder}
	case reordered, namespace:
		recipe.SortOptions = &types.SortOptions{Order: types.LegacySortOrder}
	case localOnly:
		marker := manifesttest.ConfigMap("", r.app.Name, nil)
		marker.Annotations = map[string]string{filters.LocalConfigAnnotation: flagTrue}
		loc := path.Join(r.peer.Name, r.app.Name+".yaml")
		s.files[path.Join(r.app.Path, loc)] = manifesttest.YAML(marker)
		recipe.Resources = slices.Insert(recipe.Resources, 0, loc)
	case reference:
		r.referenceSwap(s)
	}
}

func (r *identityRun) outside(tb testing.TB, order uint64) {
	tb.Helper()
	s := r.site()
	r.orderEntries(&s, order)
	lookup := r.app.Name
	names := []string{s.name, lookup}
	if order == reference {
		lookup = s.name
		names = []string{s.name, r.app.Name + "-" + s.name}
	}
	cmd := &r.command
	cmd.Format = yamlFormat
	if order == namespace {
		independent := r.input(r.app.Name)
		independent.Name, independent.Namespace = lookup, r.app.Name
		s.files[path.Join(s.entry, r.peer.Name+".yaml")] = manifesttest.YAML(independent)
		cmd.Target, cmd.Entry, cmd.cache = "hr", s.entry, r.peer.Name
		cmd.Scope = cliScope{Name: lookup, Namespace: r.app.Name}
		r.build(nil, "", r.rendered(tb, lookup))
		lookup = ""
		names = []string{s.name, s.sibling}
	}
	r.publishSite(&s)
	slices.Sort(names)
	docs := make([]map[string]any, len(names))
	for i, name := range names {
		release := r.input(r.app.Name)
		release.Name, release.Namespace = name, r.app.Name
		docs[i] = modeledObject(release)
	}
	full := &CLIProperty{Stdout: new(cliModelYAML(tb, docs))}
	if order == fifo {
		full.Work = &PackageWork{FIFO: r.app.Path, Builds: map[string]int{r.app.Path: 1}}
	}
	if order == reference {
		const pattern = "[%s] %s %s/%s: conflicting producers; using %[5]s\n      %[6]s, %[7]s, %[5]s"
		parent := fmt.Sprintf("entry path %q", r.app.Path)
		a, b := r.idFor(names[0]), r.idFor(names[1])
		warning := fmt.Sprintf(
			pattern,
			manifest.WarnConflictingProducers,
			manifest.KindConfigMap,
			r.app.Name,
			s.name,
			parent,
			a,
			b,
		)
		full.Stderr = persistenceNotice(warning)
	}
	s.name, s.caches = lookup, r.caches
	want := selectionMiss(manifest.KindHelmRelease, lookup, false)
	if order >= reordered {
		if lookup == "" {
			lookup = r.release.Name
		}
		why := r.membershipFailure(lookup, s.entry, r.app.Path)
		want.Stderr = "\n" + failedEntry(r.app.Path, why) + persistenceNotice() + "\n  ✗ 1 failed\n"
	}
	if order == fifo {
		want.Work = &PackageWork{FIFO: r.app.Path}
	}
	r.compareSelection(&s, manifest.KindHelmRelease, full, want)
}

func (r *identityRun) breakCandidate(root string) string {
	dir, file := r.source.Name, r.app.Name+".yaml"
	pkg := nativeKustomization([]string{file})
	pkg.Namespace = r.peer.Name
	overlay := testfixture.Overlay{Name: dir, Directory: path.Join("overlays", dir)}
	r.plan.Files[path.Join(overlay.Directory, root, dir, kustFile)] = manifesttest.YAML(pkg)
	r.plan.Schema.Overlays = append(r.plan.Schema.Overlays, overlay)
	c := &r.plan.Schema.Case
	c.Steps = append(c.Steps, overlayStep(dir, dir))
	return missingEntryResource(dir, file, true)
}

func (r *identityRun) exploreCandidate(tb testing.TB) {
	tb.Helper()
	s := r.site()
	r.parentSite(&s, 0)
	r.publishSite(&s)
	cmd := &r.command
	cmd.Entry, cmd.Format = s.entry, yamlFormat
	cmd.Scope = cliScope{Name: s.name, Namespace: r.app.Name}
	found := r.rendered(tb, s.name)
	r.build(nil, "", found)
	absent := r.app.Name
	cmd.Scope.Name, cmd.cache = absent, r.app.Name
	miss := selectionMiss(manifest.KindHelmRelease, absent, false)
	r.build(nil, "", miss)
	dir := r.source.Name
	cause := r.breakCandidate(repository)
	cmd.Scope.Name, cmd.cache = s.name, r.peer.Name
	found.Work = &PackageWork{Builds: map[string]int{dir: 1}}
	r.build(nil, "", found)
	cmd.Scope.Name, cmd.cache = absent, r.source.Name
	reason := r.membershipFailure(absent, s.entry, dir) + ": " + cause
	miss.Stderr = "\n" + failedEntry(dir, reason) + persistenceNotice() + "\n  ✗ 1 failed\n"
	r.build(nil, "", miss)
	cmd.Scope.Name, cmd.cache = "", r.value
	miss.Stderr = "\n" + failedEntry(dir, cause) + persistenceNotice() + "\n  ✗ 1 failed\n"
	r.build(nil, "", miss)
	invalid := r.input(r.app.Name)
	invalid.Spec.Chart.Spec.Chart = path.Join(path.Dir(invalid.Spec.Chart.Spec.Chart), r.app.Name)
	r.edit(path.Join(s.entry, r.app.Name+".yaml"), manifesttest.YAML(invalid))
	cmd.Scope.Name, cmd.cache = s.name, r.app.Name+r.peer.Name
	const problem = "\n  ✗  %s  %s  chart not found at %[3]s: stat %[3]s: file does not exist\n"
	target := r.idFor(s.name)
	detail := fmt.Sprintf(problem, target.Kind, target.NamespacedName(), invalid.Spec.Chart.Spec.Chart)
	miss.Stderr = detail + persistenceNotice() + "\n  ✗ 1 failed\n"
	r.build(nil, "", miss)
}

func (r *identityRun) pairedOutside() {
	s := r.site()
	r.parentSite(&s, 0)
	name := r.app.Name
	rename := func(target string) string {
		s.definition.Patches = []types.Patch{
			recipePatch(manifest.KindHelmRelease, target, replaceOperation(objectNamePath, name)),
		}
		return manifesttest.YAML(s.definition)
	}
	file := path.Join(r.app.Path, kustFile)
	s.files[path.Join(r.bundle, kustFile)] = manifesttest.YAML(s.index)
	s.files[file] = rename(s.sibling)
	before := maps.Clone(s.files)
	other := r.input(r.peer.Name)
	other.Name = s.sibling
	s.files[path.Join(r.app.Path, s.definition.Resources[1])] = manifesttest.YAML(other)
	cmd := &r.command
	cmd.Entry, cmd.Format = s.full, jsonFormat
	cmd.Scope = cliScope{Name: name, Namespace: r.app.Name}
	route := directoryComparison(r.plan, s.full, before, s.files)
	docs := func(value string) []map[string]any { return []map[string]any{r.chartResult(name, r.app.Name, value)} }
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: docs(r.app.Name), Documents: docs(r.peer.Name)})
	cmd.Entry = s.entry
	route.flag = "--path-orig=" + path.Join(baselineToken, s.entry)
	r.invoke(cmd.diff(route, "diff"), selectionMiss(manifest.KindHelmRelease, name, true))
	r.edit(file, rename(s.name))
	r.edit(path.Join(r.app.Path, s.definition.Resources[0]), manifesttest.YAML(r.input(r.value)))
	r.invoke(cmd.diff(route, jsonFormat), &CLIProperty{Before: []map[string]any{}, Documents: docs(r.value)})

	dir := r.source.Name
	cause := r.breakCandidate(baseline)
	why := r.membershipFailure(name, s.entry, dir) + ": " + cause
	reason := strings.Replace(why, repoToken, baselineToken, 1)
	miss := &CLIProperty{Code: 1, Before: []map[string]any{}, Documents: docs(r.value)}
	miss.Stderr = fmt.Sprintf(
		"\n  ✗  orig snapshot: entry  path %q  %s\n",
		dir,
		reason,
	) + persistenceNotice() + "\n  ✗ 1 failed\n"
	failure := r.invoke(cmd.diff(route, jsonFormat), miss)
	failure.ProbeExits = [2]int{1, 0}
}
