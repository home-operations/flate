package fluxgen

import (
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSourceBindings crosses explicit checkout grants with late sync declarations and local OCI paths.
func GenerateSourceBindings(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const explicit, inferred, mirror, local, layouts = 1, 2, 3, 4, 5
	role := seed % layouts
	if role == explicit || role == inferred {
		r := newEntryScope(seed, role)
		r.syncFromOwners(seed, role == explicit)
		return r.plan, r.want
	}
	r := newSourceRun(seed, sourcev1.OCIRepositoryKind)
	r.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	r.plan.Schema.Case = syncCase()
	r.command.Format, r.command.cache = yamlFormat, r.value
	switch role {
	case mirror:
		r.mirroredCheckout(tb)
	case local:
		r.localArtifact()
	default:
		r.localGrant(tb)
	}
	return r.plan, r.want
}

func (r *sourceRun) localGrant(tb testing.TB) {
	tb.Helper()
	r.remote.Name = r.app.Name
	origin := ChartOrigin{Source: r.remote, Name: r.value, Versions: []string{r.app.Name}}
	source := origin.ociRepository()
	// A missing repository makes accidental remote access fail before any transport.
	source.Spec.URL = strings.TrimSuffix(source.Spec.URL, "/"+origin.Name)
	owner := fluxKustomization(&r.peer, r.remote)
	owner.Spec.SourceRef.Namespace = ""
	payload := manifesttest.ConfigMap("", r.value, map[string]string{providerValue: r.source.Name})
	dir := path.Join(r.app.Path, r.peer.Path)
	file := r.value + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(r.command.Entry, file): manifesttest.Manifests(owner, source),
		path.Join(dir, kustFile):         manifesttest.Resources(file),
		path.Join(dir, file):             manifesttest.YAML(payload),
	})
	fail := func(reason string) *CLIProperty {
		return &CLIProperty{Code: 1, Stdout: new(""), Stderr: "flate error: " + reason + "\n" + persistenceNotice()}
	}
	r.build(
		nil,
		"",
		&CLIProperty{
			Code:   1,
			Stdout: new(""),
			Stderr: r.blockedSource("", "oras: invalid reference: missing registry or repository"),
		},
	)
	const grantSlots = 4
	grant := make([]string, 0, grantSlots)
	grant = append(grant, "--source-root", r.remote.Name+"="+r.app.Path)
	apply := func(inv *testfixture.Invocation) { inv.Argv = append(inv.Argv, grant...) }
	rendered := new(cliModelYAML(tb, r.peer.ownedDocuments(tb, payload)))
	apply(r.build(nil, "", &CLIProperty{Stdout: rendered}))
	grant = append(grant, "--source-root", r.value+"="+r.app.Path)
	unknown := fail(fmt.Sprintf("source root selector %q did not match a source", r.value))
	unknown.Stdout = rendered
	apply(r.build(nil, "", unknown))
	r.command.Target = ""
	unknown.Stdout = passedTests(r.peer.identity(), r.remote)
	apply(r.invoke(r.command.step(testVerb, cliScope{}), unknown))
	r.command.Target = allTarget
	grant = []string{"--source-root", r.remote.Name + "=" + r.value}
	apply(
		r.build(
			nil,
			"",
			fail(
				fmt.Sprintf(
					"%s: local source path %q: open source directory: stat %s: file does not exist",
					r.remote,
					r.value,
					r.value,
				),
			),
		),
	)
}

func (r *entryScope) syncFromOwners(seed uint64, explicit bool) {
	source := repositorySource(seed)
	r.command.cache, r.command.Target, r.command.root = "", "", "."
	r.plan.Schema.Case.Directory = repoToken
	instance := syncInstance(r.plan, source, r.command.Entry)
	instance.Spec.Distribution.Version = fluxVersion
	instance.Spec.Distribution.Registry = r.value + ".invalid/" + source.Name
	alias := manifest.BootstrapSourceID
	repo := localGitRepository(alias)
	repo.Spec.URL = instance.Spec.Sync.URL
	repo.Spec.Reference = nil
	release := syncInstaller(r.plan, alias, instance, r.allOwners[len(r.allOwners)-1].Name)
	release.Namespace = source.Namespace
	files := map[string]string{}
	owners := r.allOwners[:len(r.allOwners)-1]
	ids := make([]manifest.NamedResource, 0, len(r.allOwners))
	declarations := make([]runtime.Object, len(owners))
	for i := range owners {
		o := &owners[i]
		o.Namespace = source.Namespace
		ids = append(ids, o.identity())
		ks := fluxKustomization(o, source)
		ks.Spec.SourceRef.Namespace = ""
		if i != 0 {
			ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: owners[i-1].Name}}
		}
		declarations[i] = ks
		var input runtime.Object
		installer := len(owners) - 1
		switch i {
		case installer:
			input = release
		case installer - 1:
			input = repo
		default:
			input = manifesttest.ConfigMap(source.Namespace, o.Name, map[string]string{providerValue: r.value})
		}
		files[path.Join(o.Path, o.Name+".yaml")] = manifesttest.YAML(input)
	}
	files[path.Join(r.command.Entry, r.value+".yaml")] = manifesttest.Manifests(declarations...)
	copyFiles(r.plan.Files, repository, files)
	id := manifest.NamedResource{
		Group:     helmv2.GroupVersion.Group,
		Kind:      helmv2.HelmReleaseKind,
		Name:      release.Name,
		Namespace: release.Namespace,
	}
	check := func(expected []manifest.NamedResource, warning string) {
		stdout := passedTests(append(expected, id, source)...)
		inv := r.invoke(r.command.step(testVerb, cliScope{}), &CLIProperty{Stdout: stdout, Stderr: warning})
		if explicit {
			inv.Argv = append(inv.Argv, "--source-root", source.NamespacedName()+"=.")
		}
	}
	sync := Owner{Namespace: source.Namespace, Name: source.Name}
	check(append(slices.Clone(ids), sync.identity()), "")
	instance.Spec.Sync = nil
	r.edit(
		path.Join(release.Spec.Chart.Spec.Chart, chartutil.TemplatesDir, release.Name+".yaml"),
		manifesttest.YAML(instance),
	)
	check(
		ids,
		warningNotice(
			fmt.Sprintf(
				"[%s] %s %s: values not used by the chart\n      instance",
				manifest.WarnStaleValues,
				id.Kind,
				id.NamespacedName(),
			),
		),
	)
}

func (r *sourceRun) localArtifact() {
	r.plan.Schema.Case.ReuseCache = true
	dir := r.app.Name
	artifact := artifactSource(&r.peer)
	generator := artifactGenerator(artifact, r.source, dir+"/")
	generator.Name = r.value
	r.app.Path = path.Join(dir, dir)
	ks := fluxKustomization(&r.app, artifact)
	ks.Spec.SourceRef.Namespace = ""
	input := localGitRepository(r.source)
	file := r.value + ".yaml"
	workload := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.source.Name})
	target := path.Join(dir, file)
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(r.command.Entry, kustFile): manifesttest.Resources(file),
		path.Join(r.command.Entry, file):     manifesttest.Manifests(input, generator, ks),
		path.Join(dir, kustFile):             manifesttest.Resources(file), target: manifesttest.YAML(workload),
	})
	comparison := comparisonInput{flag: baseFlag + "=HEAD"}
	r.invoke(
		r.command.diff(comparison, ""),
		&CLIProperty{Stdout: new(""), Stderr: persistenceNotice(unchangedWarnings()...)},
	)
	workload.Data[providerValue] = r.value
	r.edit(target, manifesttest.YAML(workload))
	identity := strings.Join(
		[]string{corev1.SchemeGroupVersion.String(), manifest.KindConfigMap, workload.Namespace, workload.Name},
		"/",
	)
	delta := "\n" + syncChange("data."+providerValue, identity, r.source.Name, r.value)
	r.invoke(r.command.diff(comparison, ""), &CLIProperty{Stdout: &delta})
}

func (r *sourceRun) mirroredCheckout(tb testing.TB) {
	tb.Helper()
	r.command.root, r.command.cache = ".", ""
	r.plan.Schema.Case.Directory = repoToken
	r.plan.Schema.Repositories[0].Remotes[0].URL = gitURL(r.remote, "https")
	r.command.Entry = path.Join(r.value, r.command.Entry)
	r.app.Path = path.Join(r.value, r.app.Path)
	r.peer.Path = ""
	parent := Owner{Name: r.source.Name, Namespace: r.source.Namespace, Path: r.command.Entry}
	owner := fluxKustomization(&parent, r.source)
	source := localGitRepository(r.source)
	source.Spec.Ignore = new("/*\n!/" + r.value + "\n")
	origin := ChartOrigin{Source: r.remote, Name: r.source.Name, Versions: []string{r.app.Name}}
	oci := origin.ociRepository()
	r.publishSource(tb, &origin, http.StatusOK)
	input := manifesttest.ConfigMap(r.app.Namespace, r.app.Name, map[string]string{providerValue: r.source.Name})
	file, remote := r.source.Name+".yaml", r.peer.Name+".yaml"
	dir := path.Join(r.command.Entry, r.peer.Name)
	gitFile := path.Join(dir, file)
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(r.command.Entry, r.app.Name+".yaml"): manifesttest.YAML(fluxKustomization(&r.app, r.source)),
		path.Join(dir, kustFile):                       manifesttest.Resources(file, remote),
		gitFile:                                        manifesttest.Manifests(source, owner),
		path.Join(dir, remote): manifesttest.Manifests(
			oci,
			fluxKustomization(&r.peer, r.remote),
		),
		path.Join(r.app.Path, file): manifesttest.YAML(input),
	})
	old := parent.ownedDocument(tb, source)
	source.Spec.Interval.Duration += time.Minute
	r.edit(gitFile, manifesttest.Manifests(source, owner))
	next := parent.ownedDocument(tb, source)
	payload := manifesttest.ConfigMap(r.peer.Namespace, r.peer.Name, map[string]string{providerValue: r.value})
	docs := []map[string]any{r.app.ownedDocument(tb, input), r.peer.ownedDocument(tb, payload)}
	if r.peer.Name < r.app.Name {
		slices.Reverse(docs)
	}
	r.build(nil, manifest.KindConfigMap, &CLIProperty{Stdout: new(cliModelYAML(tb, docs))})
	report := diffReport{
		Changes: []diff.Change{
			{
				Parent:     diff.Parent{NamedResource: parent.identity(), Path: parent.Path},
				APIVersion: sourcev1.GroupVersion.String(),
				Kind:       r.source.Kind,
				Name:       r.source.Name,
				Namespace:  r.source.Namespace,
				Status:     statusChanged,
				Old:        manifesttest.JSON(old).Raw,
				New:        manifesttest.JSON(next).Raw,
			},
		},
		Suppressed: []diff.Suppression{},
	}
	r.invoke(
		r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, jsonFormat),
		&CLIProperty{Stdout: jsonOutput(tb, report)},
	)
	r.configureRegistry()
}
