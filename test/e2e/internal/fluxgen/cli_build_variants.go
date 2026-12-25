package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"helm.sh/helm/v4/pkg/chart/common"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	helmrelease "helm.sh/helm/v4/pkg/release/v1"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	capabilityAPI  = "api"
	capabilityKube = "kube"
)

type chartCapabilities struct{ api, kube, version string }

func (c chartCapabilities) apply(inv *testfixture.Invocation, binding optionBinding) {
	binding.set(inv, "--kube-version", c.kube)
	binding.set(inv, "--api-versions", c.api)
}

func cliCapabilities(tb testing.TB, id manifest.NamedResource) chartCapabilities {
	tb.Helper()
	kube := fmt.Sprintf("1.%s.%d", common.DefaultCapabilities.KubeVersion.Minor, len(id.Namespace))
	parsed, err := common.ParseKubeVersion(kube)
	assert.NoError(tb, err)
	return chartCapabilities{api: id.Name + ".example/v1", kube: kube, version: parsed.Version}
}

func (c *cliChoice) buildVariant(
	tb testing.TB, plan *testfixture.Generated, apps []Owner,
	source manifest.NamedResource,
) (testfixture.Step, CLIProperty) {
	tb.Helper()
	seed := *plan.Schema.Source.Seed
	chart := apps[seed%uint64(len(apps))]
	value := "value-" + strconv.FormatUint(seed, 36)
	caps := cliCapabilities(tb, chart.identity())
	registryCredentials(tb, plan, chart.Name+".invalid")

	entry := path.Join("variants", chart.Name)
	chartName := chart.Name + "-chart"
	release := chartName + ".yaml"
	location := path.Join(chartutil.ChartsDir, chartName)
	helm := testutil.HelmRelease(chart.Name, chart.Namespace, location, source)
	helm.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	writeChart(
		plan.Files,
		path.Join(repository, location),
		configMapChart(chartName, chart.Namespace, "1.0."+strconv.FormatUint(seed, 10), map[string]string{
			providerValue: valueExpression + " {{ .Capabilities.KubeVersion.Version }} {{ .Capabilities.APIVersions.Has " + strconv.Quote(
				caps.api,
			) + " }}",
		}),
	)
	plan.Files[path.Join(repository, entry, release)] = manifesttest.Manifests(helm)
	members := []string{source.Name + ".yaml", release}
	members = slices.Grow(members, len(apps))
	plan.Files[path.Join(repository, entry, members[0])] = manifesttest.YAML(localGitRepository(source))
	for _, app := range apps {
		file := app.Name + ".yaml"
		members = append(members, file)
		plan.Files[path.Join(repository, entry, file)] = manifesttest.Manifests(app.declaration(source))
	}
	plan.Files[path.Join(repository, entry, kustFile)] = kustResources(members)

	targets := [...]string{"", allTarget, "hr", "helmrelease", "helmreleases"}
	choice := *c
	choice.Entry = entry
	choice.Target = targets[seed%uint64(len(targets))]
	choice.Scope = cliScope{}
	includeKS := choice.Target == "" || choice.Target == allTarget
	if !includeKS && seed/uint64(len(targets))&1 != 0 {
		choice.Scope = cliScope{Name: chart.Name, Namespace: chart.Namespace}
	}
	step := choice.renderOptions(seed, caps)
	model := CLIProperty{Step: step.ID, Format: choice.Format}
	if includeKS {
		for _, app := range apps {
			filename := path.Join(repository, app.Path, strings.ToLower(manifest.KindConfigMap)+".yaml")
			model.Documents = append(model.Documents, app.ownedDocument(tb, foldedConfigMap(tb, plan.Files[filename])))
		}
	}
	producer := manifest.NamedResource{Group: helmv2.GroupVersion.Group, Name: chart.Name, Namespace: chart.Namespace}
	model.Documents = append(
		model.Documents,
		configMapModel(
			producer,
			chartName,
			map[string]string{providerValue: value + " " + caps.version + " " + flagTrue},
		),
	)
	if !includeKS {
		if choice.Format == jsonFormat {
			model.Stdout = jsonOutput(tb, model.Documents)
		} else {
			model.Stdout = new(cliModelYAML(tb, model.Documents))
		}
	}
	return step, model
}

func (c *cliChoice) renderOptions(seed uint64, caps chartCapabilities) testfixture.Step {
	step := c.invocation(buildVerb, c.Scope)
	step.ID = "build-variant"
	bind := c.Sweep.Binding.set
	inv := step.Invoke
	if c.Scope.Namespace != "" {
		bind(inv, "--namespace", c.Scope.Namespace)
	}
	bind(inv, pathFlag, path.Join(repoToken, c.Entry))
	bind(inv, cacheDirFlag, "")
	bind(inv, "--registry-config", syncRegistryConfig)
	bind(inv, "--git-depth", "0")
	bind(inv, "--allow-missing-kinds", manifest.KindSecret+","+manifest.KindConfigMap)
	caps.apply(inv, c.Sweep.Binding)
	bind(inv, "--output", c.Format)
	for _, flag := range []string{noProgressFlag, "--restrict-egress", "--strict-substitutions", "--enable-dns", "--disable-chart-digest-tracking"} {
		bind(inv, flag, flagTrue)
	}
	levels := [...]string{"info", "warn", "error"}
	counts := [...]string{"2", "0", "-1"}
	choice := seed / uint64(optionBindings)
	bind(inv, "--log-level", levels[choice%uint64(len(levels))])
	bind(inv, concurrencyFlag, counts[choice%uint64(len(counts))])
	inv.Argv = append(inv.Argv, "--only-kinds", manifest.KindConfigMap)
	inv.Env["FLATE_HELP"], inv.Env["FLATE_VERSION"] = flagTrue, flagTrue
	return step
}

func (r *releaseRun) installWorkloads(tag string, annotations map[string]string) []*appsv1.Deployment {
	id := r.id()
	workload := func(name string) Workload {
		return Workload{Name: name, Image: "example.test/" + name + ":" + tag}
	}
	main := deployment(workload(id.Name), id.Namespace, id.Name)
	main.Annotations = annotations
	peer := deployment(workload(r.peer.Name), id.Namespace, id.Name)
	documents := []*appsv1.Deployment{main, peer}
	if r.release.Spec.Install == nil || !r.release.Spec.Install.DisableHooks {
		hook := deployment(workload(r.value), id.Namespace, id.Name)
		hook.Annotations = map[string]string{helmrelease.HookAnnotation: helmrelease.HookPreInstall.String()}
		documents = append(documents, hook)
	}
	return documents
}

func (r *releaseRun) installState(value, version string) *presentation {
	id := r.id()
	r.release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: value})
	m := &presentation{files: r.files()}
	objects := r.installWorkloads(
		value,
		map[string]string{capabilityKube: version, capabilityAPI: flagTrue, "upgrade": "false", "install": flagTrue},
	)
	for _, deploy := range objects {
		if deploy.Annotations[helmrelease.HookAnnotation] == "" {
			deploy.Labels = ownerLabels(id)
		}
		m.images = append(m.images, deploy.Spec.Template.Spec.Containers[0].Image)
		m.documents = append(m.documents, modeledObject(deploy))
	}
	slices.SortFunc(
		m.documents,
		func(a, b map[string]any) int { return manifest.DocIdentity(a).Compare(manifest.DocIdentity(b)) },
	)
	return m
}

func (r *releaseRun) installation(tb testing.TB) {
	tb.Helper()
	id := r.id()
	caps := cliCapabilities(tb, id)
	workloads := r.installWorkloads(valueExpression, map[string]string{
		capabilityKube: "{{ .Capabilities.KubeVersion.Version }}",
		capabilityAPI:  fmt.Sprintf("{{ .Capabilities.APIVersions.Has %q }}", caps.api),
		"upgrade":      "{{ .Release.IsUpgrade }}",
		"install":      "{{ .Release.IsInstall }}",
	})
	templates := make([]runtime.Object, len(workloads))
	for i, deploy := range workloads {
		templates[i] = deploy
	}
	r.chart = manifestChart(r.chart.Name(), r.chart.Metadata.Version, templates...)
	invariant := fmt.Sprintf(
		"{{ if or (ne .Capabilities.KubeVersion.Version %q) (not (.Capabilities.APIVersions.Has %q)) .Release.IsUpgrade (not .Release.IsInstall) }}{{ fail %q }}{{ end }}",
		caps.version,
		caps.api,
		id.Name,
	)
	file := r.chart.Templates[0]
	file.Data = append([]byte(invariant), file.Data...)
	before, after := r.installState(r.peer.Name, caps.version), r.installState(r.value, caps.version)
	cmd := r.command
	route := directoryComparison(r.plan, cmd.Entry, before.files, after.files)
	invoke := func(step testfixture.Step, want *CLIProperty) {
		caps.apply(step.Invoke, fromArgument)
		r.invoke(step, want)
	}
	cmd.Format = yamlFormat
	invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, after.documents))})
	invoke(cmd.step(testVerb, cmd.Scope), &CLIProperty{Stdout: passedTests(id)})
	report := diffReport{Suppressed: []diff.Suppression{}}
	for i, doc := range before.documents {
		report.Changes = append(
			report.Changes,
			documentChange(&diff.Parent{NamedResource: id}, doc, after.documents[i]),
		)
	}
	step := cmd.diff(route, jsonFormat)
	step.Invoke.ProbeUnlabelled = []manifest.NamedResource{
		{Group: appsv1.SchemeGroupVersion.Group, Kind: deploymentKind, Namespace: id.Namespace, Name: r.value},
	}
	invoke(step, &CLIProperty{Stdout: jsonOutput(tb, report)})
	row := chartInventory(id, r.source, r.release.Spec.Chart.Spec.Chart, "*")
	cmd.Format = tableFormat
	for _, target := range []string{"hr", allTarget} {
		cmd.Target = target
		invoke(
			cmd.get(),
			&CLIProperty{
				Stdout: inventoryOutput(
					tb,
					tableFormat,
					target == allTarget,
					output.DocumentGroup{Documents: []map[string]any{row}},
				),
			},
		)
	}
	cmd.Target = imagesTarget
	invoke(cmd.get(), &CLIProperty{Stdout: listedImages(tb, tableFormat, after.images)})
	invoke(cmd.diff(route, ""), &CLIProperty{Stdout: listedImages(tb, "", after.images)})

	r.release.Spec.Install = &helmv2.Install{DisableHooks: true}
	disabled := r.installState(r.value, caps.version)
	r.editFiles(after.files, disabled.files)
	cmd.Target, cmd.Format = "hr", yamlFormat
	invoke(cmd.build(), &CLIProperty{Stdout: new(documentStream(tb, disabled.documents))})
}
