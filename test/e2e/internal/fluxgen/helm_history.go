package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateReleaseHistory compares changing an imported release's values and changing its Git chart source.
func GenerateReleaseHistory(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newReleaseRun(seed)
	if seed&1 == 0 {
		r.importedRelease()
	} else {
		r.switchChart(tb)
	}
	return r.plan, r.want
}

func (r *releaseRun) importedRelease() {
	id := r.id()
	r.plan.Schema.Case.ReuseCache = true
	r.source.Namespace = system
	r.release.Spec.Chart.Spec.SourceRef.Namespace = system
	root := Owner{Name: r.source.Name, Namespace: system, Path: r.command.Entry}
	parent := Owner{Name: r.peer.Name, Namespace: system, Path: path.Join(root.Name, r.peer.Name)}
	child := Owner{Name: id.Name, Namespace: system, Path: path.Join(id.Namespace, id.Name)}
	file := id.Name + ".yaml"
	decl := path.Join(child.Path, file)
	files := map[string]string{
		path.Join(root.Path, root.Name+".yaml"): manifesttest.Manifests(
			localGitRepository(r.source),
			fluxKustomization(&root, r.source),
		),
		path.Join(root.Path, parent.Name+".yaml"): manifesttest.YAML(fluxKustomization(&parent, r.source)),
		path.Join(parent.Path, kustFile):          manifesttest.Resources(path.Join("..", child.Name, file)),
		path.Join(root.Name, child.Name, file):    manifesttest.YAML(fluxKustomization(&child, r.source)),
		decl:                                      manifesttest.YAML(r.release),
	}
	writeChart(files, r.release.Spec.Chart.Spec.Chart, r.chart)
	original := maps.Clone(files)
	before := r.source.Name
	previous := r.release.DeepCopy()
	previous.Spec.Values = manifesttest.JSON(map[string]string{providerValue: before})
	original[decl] = manifesttest.YAML(previous)
	comparison := directoryComparison(r.plan, r.command.Entry, original, files)
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{root, parent, child, r.release}).Raw
	roster := []string{
		root.identity().NamespacedName(),
		parent.identity().NamespacedName(),
		child.identity().NamespacedName(),
	}
	slices.Sort(roster)
	var broad strings.Builder
	broad.WriteByte('\n')
	for _, name := range roster {
		fmt.Fprintf(&broad, "  ✓  %s  %s\n", root.identity().Kind, name)
	}
	fmt.Fprintf(
		&broad,
		"  ✓  %s    %s\n  ✓  %s  %s\n\n  ✓ 5 passed   <DUR>\n",
		id.Kind,
		id.NamespacedName(),
		r.source.Kind,
		r.source.NamespacedName(),
	)
	report := fmt.Sprintf("\n  ✓  %s  %s\n\n  ✓ 1 passed   <DUR>\n", id.Kind, id.NamespacedName())
	target := r.command.Target
	r.command.cache = testVerb
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report}).Cache.Reset = true
	r.command.cache, r.command.Target = repository, allTarget
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: new(broad.String())})
	r.command.Target = target
	for range 2 {
		r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report})
	}
	r.command.Scope = cliScope{Name: id.Name, Namespace: id.Namespace}
	docs := []map[string]any{configMapModel(id, r.chart.Name(), map[string]string{providerValue: r.value})}
	for _, cache := range []string{buildVerb, repository, repository} {
		r.command.cache = cache
		r.build(nil, "", &CLIProperty{Documents: docs}).Cache.Reset = cache == buildVerb
	}
	r.command.Scope = cliScope{}
	delta := fmt.Sprintf("  ± value change\n    - %s\n    + %s\n\n", before, r.value)
	local := "\ndata." + providerValue + "\n" + delta
	full := fmt.Sprintf(
		"\nspec.values.%s  (%s/%s/%s)\n%sdata.%s  (%s/%s/%s/%s)\n%s",
		providerValue,
		helmv2.GroupVersion.String(),
		id.Kind,
		id.NamespacedName(),
		delta,
		providerValue,
		corev1.SchemeGroupVersion.String(),
		manifest.KindConfigMap,
		id.Namespace,
		r.chart.Name(),
		delta,
	)
	r.command.cache = diffVerb
	r.invoke(r.command.diff(comparison, ""), &CLIProperty{Stdout: &local}).Cache.Reset = true
	r.command.cache, r.command.Target = baseline, allTarget
	r.invoke(r.command.diff(comparison, ""), &CLIProperty{Stdout: &full})
	r.command.Target = target
	for range 2 {
		r.invoke(r.command.diff(comparison, ""), &CLIProperty{Stdout: &local})
	}
}

func (r *releaseRun) switchChart(tb testing.TB) {
	tb.Helper()
	r.command.cache = ""
	id := r.id()
	owner := Owner{Name: r.peer.Name, Namespace: id.Namespace, Path: path.Join(id.Namespace, id.Name)}
	parent := fluxKustomization(&owner, r.source)
	parent.Spec.TargetNamespace = id.Namespace
	file := id.Name + ".yaml"
	files := map[string]string{
		path.Join(r.command.Entry, r.source.Name+".yaml"): manifesttest.Manifests(localGitRepository(r.source), parent),
		path.Join(owner.Path, kustFile):                   manifesttest.Resources(file),
	}
	var declaration [2]string
	var docs [2]map[string]any
	var stale *sourcev1.GitRepository
	for i, name := range []string{id.Name, r.peer.Name} {
		version := "1." + strconv.Itoa(i) + "." + strconv.FormatUint(*r.plan.Schema.Source.Seed, 10)
		remote := r.source
		remote.Name = name
		chart := ChartOrigin{Source: remote, Name: r.chart.Name(), Versions: []string{version}}
		chart.serve(tb, r.plan, id.Namespace)
		git := gitRepository(remote, chart.url(), &sourcev1.GitRepositoryRef{Tag: "v" + version})
		if i == 0 {
			stale = git
		}
		git.Spec.SparseCheckout = []string{path.Join(chartutil.ChartsDir, chart.Name)}
		files[path.Join(r.command.Entry, name+".yaml")] = manifesttest.YAML(git)
		template := &r.release.Spec.Chart.Spec
		template.SourceRef.Name, template.SourceRef.Namespace = name, ""
		r.release.Namespace = ""
		declaration[i] = manifesttest.YAML(r.release)
		docs[i] = configMapModel(id, chart.Name, map[string]string{providerValue: r.value, chartVersionKey: version})
	}
	location := path.Join(owner.Path, file)
	files[location] = declaration[0]
	copyFiles(r.plan.Files, repository, files)
	updated := maps.Clone(files)
	updated[location] = declaration[1]
	stale.Spec.Reference.Tag = "v" + r.source.Name
	updated[path.Join(r.command.Entry, stale.Name+".yaml")] = manifesttest.YAML(stale)
	s := &r.plan.Schema
	s.Source.Choices = manifesttest.JSON([]any{parent, r.release, stale}).Raw
	s.Overlays = []testfixture.Overlay{writeOverlay(r.plan.Files, headCommit, files, updated)}
	if *s.Source.Seed&2 == 0 {
		s.Case.Setup = append(s.Case.Setup, testfixture.Operation{Overlay: headCommit})
	} else {
		s.Commits = append(s.Commits, syncCommit(headCommit, baseCommit, headCommit, 1))
		s.Case.Setup = []testfixture.Operation{{Commit: headCommit}}
	}
	delta := testutil.UnifiedResource(tb, "", docs[0], docs[1])
	step := r.command.diff(baseRoute(), diffVerb)
	step.Invoke.ProbeExits = [2]int{0, 1}
	r.invoke(step, &CLIProperty{Stdout: &delta})
	r.command.Target = allTarget
	r.release.Namespace, r.release.Labels = id.Namespace, ownerLabels(owner.identity())
	stderr := fmt.Sprintf(
		"\n  ✗  %s  %s/%s  fetch revision: couldn't find remote ref: %s\n\n  ✗ 1 failed\n",
		sourcev1.GitRepositoryKind, stale.Namespace, stale.Name, plumbing.NewTagReferenceName(stale.Spec.Reference.Tag),
	)
	r.build(
		nil,
		"",
		&CLIProperty{Code: 1, Stderr: stderr, Documents: []map[string]any{modeledObject(r.release), docs[1]}},
	)
}
