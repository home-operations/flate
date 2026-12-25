package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strconv"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6/plumbing"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) literalEntry(tb testing.TB) {
	tb.Helper()
	cmd, app := &r.command, &r.app
	source := repositorySource(*r.plan.Schema.Source.Seed)
	cmd.Target, cmd.Format, cmd.cache = "ks", yamlFormat, ""
	app.Namespace = corev1.NamespaceDefault
	cmd.Scope = cliScope{Name: app.Name, Namespace: app.Namespace}
	dir := path.Join(app.Namespace, app.Name)
	decl, origin := path.Join(dir, r.value+".yaml"), path.Join(source.Namespace, source.Name+".yaml")
	app.Path = path.Join(cmd.Entry, dir, app.Name)
	config := manifesttest.ConfigMap(app.Namespace, app.Name, map[string]string{providerValue: r.value})
	git := localGitRepository(source)
	git.Spec.Reference = nil
	file := r.value + ".yaml"
	copyFiles(r.plan.Files, repository, map[string]string{
		path.Join(cmd.Entry, kustFile): manifesttest.Resources(origin, decl),
		path.Join(cmd.Entry, origin):   manifesttest.YAML(git),
		path.Join(cmd.Entry, decl):     manifesttest.YAML(fluxKustomization(app, source)),
		path.Join(app.Path, kustFile):  manifesttest.Resources(file),
		path.Join(app.Path, file):      manifesttest.YAML(config),
	})
	expected := new(documentStream(tb, app.ownedDocuments(tb, config)))
	for _, withCache := range []bool{false, true} {
		if withCache {
			cmd.cache = app.Name
		}
		step := cmd.build()
		for i, arg := range step.Invoke.Argv {
			switch arg {
			case "--namespace":
				step.Invoke.Argv[i] = "-n"
			case pathFlag:
				step.Invoke.Argv[i] = "-p"
			case "--output":
				step.Invoke.Argv[i] = "-o"
			}
		}
		const flagPair = 2
		pos := slices.Index(step.Invoke.Argv, cacheDirFlag)
		step.Invoke.Argv = slices.Delete(step.Invoke.Argv, pos, pos+flagPair)
		if withCache {
			step.Invoke.Argv = append(step.Invoke.Argv, cacheDirFlag+"="+cacheToken)
		}
		r.invoke(step, &CLIProperty{Stdout: expected})
		if withCache {
			bad := cmd.build()
			bad.Invoke.Argv = append(slices.Clone(step.Invoke.Argv), "--log-level="+r.value)
			reason := fmt.Sprintf(
				"flate error: invalid --log-level %q: must be one of debug, info, warn, error\n",
				r.value,
			)
			r.invoke(bad, &CLIProperty{Code: 1, Stdout: new(""), Stderr: reason})
		}
	}
}

func (r *entryScope) unrelatedRevision() {
	source := manifest.BootstrapSourceID
	chart := manifestChart(
		r.peer.Name,
		"1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10),
		fluxKustomization(&r.app, source),
	)
	release := testutil.HelmRelease(r.peer.Name, r.app.Namespace, path.Join(chartutil.ChartsDir, chart.Name()), source)
	file := r.peer.Name + ".yaml"
	note := path.Join(r.value, r.value+".txt")
	files := map[string]string{
		path.Join(r.command.Entry, file): manifesttest.YAML(release),
		path.Join(r.app.Path, kustFile):  manifesttest.Resources(file),
		path.Join(r.app.Path, file):      manifesttest.YAML(manifesttest.ConfigMap(r.app.Namespace, r.value, nil)),
		note:                             r.app.Name,
	}
	writeChart(files, release.Spec.Chart.Spec.Chart, chart)
	copyFiles(r.plan.Files, repository, files)
	r.edit(note, r.peer.Name)
	route := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
	for _, cache := range []string{r.app.Name, r.peer.Name} {
		step := r.command.diff(route, diffVerb)
		step.Invoke.Cache.Name, step.Invoke.Cache.Reset = cache, true
		step.Invoke.Argv[slices.Index(step.Invoke.Argv, pathFlag)] = "-p"
		r.invoke(step, &CLIProperty{Stdout: new("")})
	}
}

func (r *entryScope) workingRevision(tb testing.TB) {
	tb.Helper()
	source := manifest.BootstrapSourceID
	cmd, app, root := &r.command, &r.app, &r.peer
	cmd.root, cmd.Entry, cmd.Format = ".", path.Join(r.value, cmd.Entry), yamlFormat
	app.Namespace, app.Path = system, path.Join(r.value, app.Path)
	root.Namespace, root.Path = system, cmd.Entry
	file := app.Name + ".yaml"
	change := path.Join(app.Path, file)
	config := manifesttest.ConfigMap(r.value, app.Name, map[string]string{providerValue: root.Name})
	warnings := r.checkoutOwners(source, path.Join(repository, cmd.Entry, file))
	files := map[string]string{
		path.Join(cmd.Entry, kustFile): manifesttest.Resources(file),
		path.Join(app.Path, kustFile):  manifesttest.Resources(file),
		change:                         manifesttest.YAML(config),
		path.Join(root.Name, file):     manifesttest.YAML(manifesttest.ConfigMap(root.Namespace, r.value, nil)),
	}
	copyFiles(r.plan.Files, repository, files)
	before := app.ownedDocument(tb, config)
	config.Data[providerValue] = app.Name
	after := app.ownedDocument(tb, config)
	schema := &r.plan.Schema
	fork := source
	fork.Name = app.Name
	schema.Repositories[0] = fixtureRepository(fork)
	remote := plumbing.NewRemoteReferenceName(remoteName, plumbing.Main.Short())
	schema.Commits[0].Refs = append(schema.Commits[0].Refs, remote.String())
	schema.Overlays = []testfixture.Overlay{
		writeOverlay(r.plan.Files, r.value, nil, map[string]string{change: manifesttest.YAML(config)}),
	}
	schema.Commits = append(schema.Commits, syncCommit(headCommit, baseCommit, r.value, 1))
	c := &schema.Case
	c.Directory = repoToken
	c.Setup = []testfixture.Operation{{Commit: headCommit}}
	r.build(app, manifest.KindConfigMap, &CLIProperty{Stdout: new(documentStream(tb, []map[string]any{after}))})
	named := *cmd
	named.Target = "ks"
	r.invoke(named.step(testVerb, cliScope{Name: app.Name}), &CLIProperty{Stdout: passedTests(app.identity())})
	cmd.Target = ""
	expected := &CLIProperty{
		Stdout: new(testutil.UnifiedResource(tb, app.Path, before, after)),
		Stderr: persistenceNotice(warnings...),
	}
	r.invoke(cmd.diff(baseRoute(), diffVerb), expected).ProbeExits = [2]int{1, 1}
	c.Steps = append(
		c.Steps,
		testfixture.Step{ID: baseCommit, Edit: &testfixture.Operation{Commit: baseCommit}},
		overlayStep(r.value, r.value),
	)
	r.invoke(cmd.diff(comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}, diffVerb), expected).ProbeExits = [2]int{
		1,
		1,
	}
	r.invoke(cmd.diff(comparisonInput{implicitBase: baseCommit}, diffVerb), expected).ProbeExits = [2]int{1, 1}
}

func (r *entryScope) checkoutOwners(source manifest.NamedResource, entryFile string) []string {
	git := localGitRepository(source)
	git.Spec.Ignore = new("/*\n!/" + r.value + "\n")
	external, oci := source, source
	external.Name = r.peer.Name
	oci.Name, oci.Kind = r.value, sourcev1.OCIRepositoryKind
	peer := localGitRepository(external)
	peer.Spec.Ignore = git.Spec.Ignore
	chart := ChartOrigin{Source: oci, Name: r.app.Name, Versions: []string{r.value}}
	remote := Owner{Name: r.app.Name + "-" + external.Name, Namespace: system, Path: r.command.Entry}
	bundle := Owner{Name: r.app.Name + "-" + oci.Name, Namespace: system, Path: r.value}
	r.plan.Files[entryFile] = manifesttest.Manifests(
		git,
		fluxKustomization(&r.peer, source),
		fluxKustomization(&r.app, source),
		peer,
		fluxKustomization(&remote, external),
		chart.ociRepository(),
		fluxKustomization(&bundle, oci),
	)
	a, b := externalSnapshotWarnings(remote.identity(), external), externalSnapshotWarnings(bundle.identity(), oci)
	return []string{a[0], b[0], a[1], b[1]}
}
