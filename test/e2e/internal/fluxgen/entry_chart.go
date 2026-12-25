package fluxgen

import (
	"fmt"
	"path"
	"strconv"
	"syscall"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) projectChart(tb testing.TB, role uint64) {
	tb.Helper()
	r.command.Format = jsonFormat
	r.app.Namespace = system
	source := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.HelmRepositoryKind,
		Namespace: r.peer.Namespace,
		Name:      r.peer.Name,
	}
	if role == sharedChart || role == directChart {
		source.Namespace = system
	}
	origin := ChartOrigin{
		Source:   source,
		Name:     r.peer.Name + "-" + r.app.Name,
		Versions: []string{"1.0." + strconv.FormatUint(*r.plan.Schema.Source.Seed, 10)},
	}
	dir := path.Join(path.Dir(r.app.Path), r.value, r.peer.Name)
	origin.serveHTTP(tb, r.plan, "{{ .Release.Namespace }}")
	repo := &sourcev1.HelmRepository{
		Name:      source.Name,
		Namespace: source.Namespace,
		Spec:      sourcev1.HelmRepositorySpec{URL: origin.url(), Interval: metav1.Duration{Duration: time.Minute}},
	}
	hr := origin.release(r.peer.identity(), *r.plan.Schema.Source.Seed)
	hr.Spec.Chart.Spec.Version = origin.Versions[0]
	hr.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.value})
	if role == directChart {
		r.directChart(tb, repo, hr)
		return
	}
	if role != sharedChart {
		hr.Spec.Chart.Spec.SourceRef.Namespace = ""
	}
	file := r.peer.Name + ".yaml"
	pkg := nativeKustomization([]string{file})
	if role != explicitChart && role != TerminalChart {
		hr.Namespace = ""
	}
	if role == sharedChart {
		r.plan.Files[path.Join(repository, r.command.Entry, file)] = manifesttest.YAML(repo)
		r.plan.Files[path.Join(repository, dir, file)] = manifesttest.YAML(hr)
	} else {
		if hr.Namespace == "" {
			repo.Namespace = ""
		}
		pkg.Namespace = r.peer.Namespace
		r.plan.Files[path.Join(repository, dir, file)] = manifesttest.Manifests(hr, repo)
	}
	hr.Namespace, repo.Namespace = r.peer.Namespace, source.Namespace
	if role == FailedChartOwner {
		r.brokenOwner(tb, dir, pkg, source)
	}
	r.plan.Files[path.Join(repository, dir, kustFile)] = manifesttest.YAML(pkg)
	if role == FailedChartOwner {
		return
	}

	if role == sharedChart {
		r.sharedChart(tb, dir, &origin, hr)
		return
	}
	id := testutil.HelmReleaseID(hr.Namespace, hr.Name)
	docs := []map[string]any{modeledObject(hr), modeledObject(repo)}
	ids := []manifest.NamedResource{id, source}
	if role == standaloneChart {
		r.plan.Files[path.Join(repository, r.command.Entry, kustFile)] = manifesttest.Resources(
			relativeTo(tb, r.command.Entry, dir),
		)
	} else {
		r.includeChart(tb, &r.app, dir, "")
		docs = r.app.ownedDocuments(tb, hr, repo)
		ids = append([]manifest.NamedResource{r.app.identity()}, ids...)
	}
	output := configMapModel(
		id,
		origin.Name,
		map[string]string{providerValue: r.value, chartVersionKey: origin.Versions[0]},
	)
	if role == TerminalChart {
		r.primeChart(&origin, docs, output)
		return
	}
	get := r.command
	get.Target = "hr"
	r.invoke(get.get(), &CLIProperty{Documents: []map[string]any{origin.inventory(&r.peer)}})
	r.buildTest(append(docs, output), ids...)
}

func (r *entryScope) includeChart(tb testing.TB, owner *Owner, dir, namespace string) {
	tb.Helper()
	recipe := nativeKustomization([]string{relativeTo(tb, owner.Path, dir)})
	recipe.Namespace = namespace
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(owner.Path, kustFile): manifesttest.YAML(recipe),
		path.Join(r.command.Entry, owner.Name+".yaml"): manifesttest.YAML(
			fluxKustomization(owner, manifest.BootstrapSourceID),
		),
	})
}

func (r *entryScope) buildTest(docs []map[string]any, ids ...manifest.NamedResource) {
	r.build(nil, "", &CLIProperty{Documents: docs})
	r.invoke(r.command.step(testVerb, r.command.Scope), &CLIProperty{Stdout: passedTests(ids...)})
}

func (r *entryScope) sharedChart(tb testing.TB, dir string, origin *ChartOrigin, hr *helmv2.HelmRelease) {
	tb.Helper()
	cmd := &r.command
	namespaces := [...]string{r.peer.Namespace, r.peer.Name}
	rows := make([]map[string]any, len(namespaces))
	const parentAndChild = 2
	all := make([]map[string]any, 0, parentAndChild*len(namespaces))
	ids := make([]manifest.NamedResource, cap(all)+1)
	ids[len(ids)-1] = origin.Source
	for i, namespace := range namespaces {
		owner, child := r.app, r.peer
		owner.Name += "-" + namespace
		owner.Path = path.Join(path.Dir(owner.Path), owner.Name)
		child.Namespace = namespace
		id := testutil.HelmReleaseID(namespace, child.Name)
		r.includeChart(tb, &owner, dir, namespace)
		ids[i], ids[len(namespaces)+i] = owner.identity(), id
		rows[i] = origin.inventory(&child)
		hr.Namespace = namespace
		output := configMapModel(
			id,
			origin.Name,
			map[string]string{providerValue: r.value, chartVersionKey: origin.Versions[0]},
		)
		docs := []map[string]any{owner.ownedDocument(tb, hr), output}
		all = append(all, docs...)
		cmd.Scope = cliScope{Namespace: namespace}
		cmd.Target = allTarget
		r.buildTest(docs, id)
		cmd.Target = "hr"
		r.buildTest(docs[1:], id)
		cmd.Scope.Name = child.Name
		r.buildTest(docs[1:], id)
	}
	cmd.Scope = cliScope{}
	r.invoke(cmd.get(), &CLIProperty{Documents: rows})
	cmd.Target = allTarget
	r.buildTest(all, ids...)
	cmd.Scope.Namespace = r.value
	for _, cmd.Target = range []string{allTarget, "hr"} {
		r.buildTest(nil)
	}
}

func (r *entryScope) primeChart(origin *ChartOrigin, docs []map[string]any, output map[string]any) {
	r.build(nil, "", &CLIProperty{Documents: append(docs, output)})
	const exhausted = 12
	failure := &testfixture.CacheFailure{
		Cache:      r.command.cache,
		Repository: origin.url(),
		Chart:      origin.Name,
		Version:    origin.Versions[0],
		Attempts:   exhausted,
	}
	r.plan.Schema.Overlays = []testfixture.Overlay{
		{Name: r.value, Operations: []testfixture.Operation{{CacheFailure: failure}}},
	}
	c := &r.plan.Schema.Case
	c.Steps = append(c.Steps, overlayStep(r.value, r.value))
	reason := syscall.ECONNRESET.Error()
	id := origin.Source.NamespacedName()
	issue := fmt.Sprintf("\n  ✗  %s  %s  %s\n         blocks %s\n", manifest.KindHelmRelease, id, reason, id)
	r.build(nil, "", &CLIProperty{Code: 1, Documents: docs, Stderr: issue + persistenceNotice() + blockedSummary})
	report := fmt.Sprintf(
		"\n  ✓  %s   %s\n  ✓  %s  %s\n  ⊘  %s     %s  blocked by %s: %s\n\n  ✗ 2 passed · 1 blocked   <DUR>\n",
		manifest.KindKustomization,
		r.app.identity().NamespacedName(),
		origin.Source.Kind,
		id,
		manifest.KindHelmRelease,
		id,
		id,
		reason,
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &report})
}

func (r *entryScope) brokenOwner(tb testing.TB, dir string, pkg *types.Kustomization, source manifest.NamedResource) {
	tb.Helper()
	r.includeChart(tb, &r.app, dir, "")
	patch := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: r.value})
	pkg.Patches = []types.Patch{{Patch: manifesttest.YAML(patch)}}
	id := resid.NewResId(resid.NewGvk("", "v1", manifest.KindConfigMap), patch.Name).String()
	why := fmt.Sprintf(
		"no resource matches strategic merge patch %[1]q: no matches for Id %[1]s; failed to find unique target for patch %[1]s",
		id,
	)
	reason := fmt.Sprintf(
		"kustomize build ./%s: accumulating resources: accumulation err='accumulating resources from '%s': readfile %s: invalid argument': recursed accumulation of path '%s': %s",
		r.app.Path,
		relativeTo(tb, r.app.Path, dir),
		dir,
		path.Join(repoToken, dir),
		why,
	)
	id = r.app.identity().NamespacedName()
	report := fmt.Sprintf(
		"\n  ✗  %s   %s  %s\n  ⊘  %s  %s  blocked by %s\n\n  ✗ 0 passed · 1 failed · 1 blocked   <DUR>\n",
		manifest.KindKustomization,
		id,
		reason,
		source.Kind,
		source.NamespacedName(),
		id,
	)
	r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Code: 1, Stdout: &report})
	r.command.Target = "hr"
	issue := fmt.Sprintf("\n  ✗  %s  %s  %s\n", manifest.KindKustomization, id, reason)
	r.invoke(r.command.get(), &CLIProperty{Code: 1, Stderr: issue + persistenceNotice() + "\n  ✗ 1 failed\n"})
}

func (r *entryScope) directChart(tb testing.TB, repo *sourcev1.HelmRepository, hr *helmv2.HelmRelease) {
	tb.Helper()
	peer := hr.DeepCopy()
	peer.Name = r.app.Name
	var docs [2]map[string]any
	for i, release := range [...]*helmv2.HelmRelease{hr, peer} {
		release.Spec.TargetNamespace = release.Name
		chart := release.Spec.Chart.Spec
		cm := manifesttest.ConfigMap(
			release.Name,
			chart.Chart,
			map[string]string{providerValue: r.value, chartVersionKey: chart.Version},
		)
		cm.Labels = ownerLabels(testutil.HelmReleaseID(release.Namespace, release.Name))
		docs[i] = modeledObject(cm)
	}
	r.plan.Files[path.Join(repository, r.command.Entry, hr.Name+".yaml")] = manifesttest.Manifests(repo, hr, peer)
	if peer.Name < hr.Name {
		docs[0], docs[1] = docs[1], docs[0]
	}
	r.command.Format = yamlFormat
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: new(cliModelYAML(tb, docs[:]))})
}

func (r *entryScope) selfChart(tb testing.TB) {
	tb.Helper()
	r.command.Format = yamlFormat
	r.app.Namespace = system
	source := manifest.BootstrapSourceID
	chart := valueChart(r.peer.Name, system, "1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10), false)
	hr := testutil.HelmRelease(r.app.Name, system, path.Join(chartutil.ChartsDir, chart.Name()), source)
	values := manifesttest.ConfigMap(
		system,
		r.value,
		map[string]string{chartutil.ValuesfileName: manifesttest.YAML(map[string]string{providerValue: r.value})},
	)
	hr.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: values.Name}}
	hrFile := hr.Name + ".yaml"
	chart.Templates = append(
		chart.Templates,
		&common.File{Name: path.Join(chartutil.TemplatesDir, hrFile), Data: []byte(manifesttest.YAML(hr))},
	)
	git := manifesttest.GitRepository(system, system, r.plan.Schema.Repositories[0].Remotes[0].URL)
	owner := fluxKustomization(&r.app, source)
	files := map[string]string{
		path.Join(r.command.Entry, hrFile):         manifesttest.Manifests(git, owner),
		path.Join(r.app.Path, kustFile):            manifesttest.Resources(hrFile, values.Name+".yaml"),
		path.Join(r.app.Path, hrFile):              manifesttest.YAML(hr),
		path.Join(r.app.Path, values.Name+".yaml"): manifesttest.YAML(values),
	}
	writeChart(files, hr.Spec.Chart.Spec.Chart, chart)
	copyFiles(r.plan.Files, repository, files)
	output := configMapModel(
		testutil.HelmReleaseID(hr.Namespace, hr.Name),
		chart.Name(),
		map[string]string{providerValue: r.value},
	)
	docs := []map[string]any{r.app.ownedDocument(tb, values), output}
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: new(cliModelYAML(tb, docs))})
}
