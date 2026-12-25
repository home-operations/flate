package testutil

import (
	"encoding/base64"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	git "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	fixtureSystem      = "flux-system"
	greetingKey        = "greeting"
	sharedValue        = "shared"
	valuesFilename     = "values.yaml"
	fixtureAppName     = "app"
	dependencyInterval = 10 * time.Minute
)

// ValuesReferences configures Kustomize to rewrite a release's generated data references.
func ValuesReferences(kinds ...string) string {
	return NameReferences(corev1.SchemeGroupVersion.Version, &types.FieldSpec{
		Kind: helmv2.HelmReleaseKind, Group: helmv2.GroupVersion.Group, Path: "spec/valuesFrom/name",
	}, kinds...)
}

// NameReferences uses the public field types because Kustomize keeps NameBackReferences internal.
func NameReferences(version string, field *types.FieldSpec, kinds ...string) string {
	type reference struct {
		resid.Gvk

		Referrers types.FsSlice `json:"fieldSpecs"`
	}
	refs := make([]reference, len(kinds))
	for i, kind := range kinds {
		refs[i] = reference{
			Gvk:       resid.NewGvk("", version, kind),
			Referrers: types.FsSlice{*field},
		}
	}
	return manifesttest.YAML(map[string][]reference{"nameReference": refs})
}

// WriteGeneratedValuesCluster creates two ordered releases using a generated values ConfigMap.
func WriteGeneratedValuesCluster(tb testing.TB, root string) {
	tb.Helper()
	WriteFile(tb, root, "kustomization.yaml", manifesttest.Resources("flux", "standalone"))
	WriteFile(tb, root, "flux/kustomization.yaml", manifesttest.Resources("apps.yaml"))
	WriteFile(tb, root, "standalone/kustomization.yaml", manifesttest.Resources("b.yaml"))
	owner := manifesttest.KustomizationFrom(
		fixtureSystem,
		"apps",
		"./apps",
		manifesttest.GitSource(fixtureSystem, sharedValue),
	)
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "bootstrap-values"}},
	}
	WriteFile(tb, root, "flux/apps.yaml", manifesttest.YAML(owner))
	WriteFile(
		tb,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:      fixtureSystem,
				Resources:      []string{"a.yaml"},
				Configurations: []string{"references.yaml"},
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "generated-values", FileSources: []string{valuesFilename}},
				},
			},
		),
	)
	WriteFile(tb, root, "apps/references.yaml", ValuesReferences(manifest.KindConfigMap))
	const replicas = 2
	values := map[string]any{greetingKey: "hello", "replicas": replicas}
	WriteFile(tb, root, "apps/values.yaml", manifesttest.YAML(values))
	first := &helmv2.HelmRelease{Name: "a", Namespace: fixtureSystem, Spec: helmv2.HelmReleaseSpec{
		Interval: metav1.Duration{Duration: dependencyInterval},
		Chart: &helmv2.HelmChartTemplate{
			Spec: helmv2.HelmChartTemplateSpec{
				Chart: "charts/app",
				SourceRef: &helmv2.CrossNamespaceObjectReference{
					Kind:      sourcev1.GitRepositoryKind,
					Name:      sharedValue,
					Namespace: fixtureSystem,
				},
			},
		},
		ValuesFrom: []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "generated-values"}},
	}}
	// The parent's substituteFrom must promote the data before the generated nameReference rewrite.
	WriteFile(
		tb,
		root,
		"apps/a.yaml",
		manifesttest.Manifests(
			first,
			manifesttest.ConfigMap(fixtureSystem, "bootstrap-values", map[string]string{"BOOTSTRAP": "ready"}),
		),
	)
	second := first.DeepCopy()
	second.Name = "b"
	second.Spec.DependsOn = []helmv2.DependencyReference{{Name: first.Name}}
	second.Spec.ValuesFrom = nil
	second.Spec.Values = manifesttest.JSON(values)
	WriteFile(tb, root, "standalone/b.yaml", manifesttest.YAML(second))
	writeDependencyChart(tb, root)
}

// WriteFilteredOrderingCluster applies required sources beside excluded controllers and sources.
func WriteFilteredOrderingCluster(tb testing.TB, root, greeting string, brokenSource bool) {
	tb.Helper()
	WriteFile(tb, root, "kustomization.yaml", manifesttest.Resources("flux"))
	WriteFile(
		tb,
		root,
		"flux/kustomization.yaml",
		manifesttest.Resources("selected.yaml", "monitor-a.yaml", "monitor-b.yaml", "source.yaml"),
	)
	source := manifesttest.GitSource(fixtureSystem, sharedValue)
	selected := manifesttest.KustomizationFrom(fixtureSystem, "selected", "./apps/selected", source)
	selected.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"GREETING": greeting}}
	WriteFile(tb, root, "flux/selected.yaml", manifesttest.YAML(selected))
	chart := &sourcev1.HelmChart{Name: "shared-chart", Namespace: fixtureSystem, Spec: sourcev1.HelmChartSpec{
		Chart: "charts/app", SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: source.Kind, Name: source.Name},
	}}
	remote := &sourcev1.OCIRepository{
		Name:      "selected-source",
		Namespace: fixtureSystem,
		Spec: sourcev1.OCIRepositorySpec{
			URL:       "oci://example.invalid/app",
			Reference: &sourcev1.OCIRepositoryRef{Tag: "0.1.0"},
			SecretRef: &fluxmeta.LocalObjectReference{Name: "absent"},
		},
	}
	WriteFile(tb, root, "flux/source.yaml", manifesttest.Manifests(chart, remote))
	release := &helmv2.HelmRelease{Namespace: fixtureSystem, Spec: helmv2.HelmReleaseSpec{
		Interval: metav1.Duration{Duration: dependencyInterval},
		ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: sourcev1.HelmChartKind, Name: chart.Name},
	}}
	for _, name := range []string{"monitor-a", "monitor-b"} {
		owner := manifesttest.KustomizationFrom(fixtureSystem, name, "./apps/"+name, source)
		release.Name = name
		file := "hr.yaml"
		docs := manifesttest.YAML(release)
		if name == "monitor-a" {
			owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "monitor-b"}}
			file = "bundle.yaml"
			docs = manifesttest.Manifests(
				manifesttest.ConfigMap(
					fixtureSystem,
					"excluded-values",
					map[string]string{valuesFilename: manifesttest.YAML(map[string]string{sharedValue: "excluded"})},
				),
				&sourcev1.GitRepository{
					Name:      "excluded-source",
					Namespace: fixtureSystem,
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example.invalid/excluded.git",
						SecretRef: remote.Spec.SecretRef,
					},
				},
				release,
			)
		}
		WriteFile(tb, root, "flux/"+name+".yaml", manifesttest.YAML(owner))
		WriteFile(tb, root, "apps/"+name+"/kustomization.yaml", manifesttest.Resources("missing.yaml", file))
		WriteFile(tb, root, "apps/"+name+"/"+file, docs)
	}
	release.Name = selected.Name
	if brokenSource {
		release.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
			Kind: sourcev1.OCIRepositoryKind,
			Name: remote.Name,
		}
	}
	release.Spec.ValuesFrom = []helmv2.ValuesReference{{Kind: manifest.KindConfigMap, Name: "selected-values"}}
	release.Spec.Values = manifesttest.JSON(map[string]string{greetingKey: greeting})
	WriteFile(tb, root, "apps/selected/kustomization.yaml", manifesttest.Resources("hr.yaml", valuesFilename))
	WriteFile(tb, root, "apps/selected/hr.yaml", manifesttest.YAML(release))
	WriteFile(
		tb,
		root,
		"apps/selected/values.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				fixtureSystem,
				"selected-values",
				map[string]string{valuesFilename: manifesttest.YAML(map[string]string{sharedValue: "selected"})},
			),
		),
	)
	writeDependencyChart(tb, root)
}

func writeDependencyChart(tb testing.TB, root string) {
	tb.Helper()
	WriteFile(tb, root, "charts/app/Chart.yaml", manifesttest.ChartMetadata(fixtureAppName, "0.1.0"))
	WriteFile(
		tb,
		root,
		"charts/app/templates/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap(fixtureSystem, "{{ .Release.Name }}-rendered", map[string]string{
			greetingKey: "{{ .Values.greeting }}",
			"replicas":  "{{ .Values.replicas | default 1 }}",
			sharedValue: `{{ .Values.shared | default "" }}`,
		})),
	)
}

// WriteSubstitutionProducerCluster creates a generator whose rendered data differs from discovery.
func WriteSubstitutionProducerCluster(tb testing.TB, root, kind string, resources ...string) {
	tb.Helper()
	WriteFile(tb, root, "kustomization.yaml", manifesttest.Resources("flux"))
	WriteFile(tb, root, "flux/kustomization.yaml", manifesttest.Resources("producer.yaml", "consumer.yaml"))
	generator := types.GeneratorArgs{Name: "settings", EnvSources: []string{"version.env"}}
	packageSpec := types.Kustomization{
		Namespace:        fixtureSystem,
		Resources:        resources,
		GeneratorOptions: &types.GeneratorOptions{DisableNameSuffixHash: true},
	}
	version := "4.6.2"
	if kind == manifest.KindSecret {
		version = base64.StdEncoding.EncodeToString([]byte(version))
		packageSpec.SecretGenerator = []types.SecretArgs{{GeneratorArgs: generator}}
	} else {
		packageSpec.ConfigMapGenerator = []types.ConfigMapArgs{{GeneratorArgs: generator}}
	}
	source := manifesttest.GitSource(fixtureSystem, fixtureSystem)
	producer := manifesttest.KustomizationFrom(fixtureSystem, "producer", "./data", source)
	producer.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kind, Name: generator.Name},
			Patch: manifesttest.YAML(
				[]fluxpatch.JSON6902{{Op: "replace", Path: "/data/VERSION", Value: manifesttest.JSON(version)}},
			),
		},
	}
	consumer := manifesttest.KustomizationFrom(fixtureSystem, "consumer", "./app", source)
	consumer.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: kind, Name: generator.Name}},
	}
	WriteFile(tb, root, "flux/producer.yaml", manifesttest.YAML(producer))
	WriteFile(tb, root, "flux/consumer.yaml", manifesttest.YAML(consumer))
	WriteFile(tb, root, "data/kustomization.yaml", manifesttest.YAML(packageSpec))
	WriteFile(tb, root, "data/version.env", "VERSION=discovered\n")
	WriteFile(
		tb,
		root,
		"app/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: fixtureSystem, Resources: []string{"cm.yaml"}}),
	)
	WriteFile(
		tb,
		root,
		"app/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "output", map[string]string{"version": "${VERSION:=empty}"})),
	)
}

// ReleaseOrderingFiles gives two producers a dependency introduced by a native HelmRelease patch.
func ReleaseOrderingFiles(namespace, origin string) map[string]string {
	source := manifesttest.GitRepository(fixtureSystem, "cluster", origin)
	source.Spec.Interval.Duration = time.Minute
	source.Spec.Reference = &sourcev1.GitRepositoryRef{Branch: "main"}
	id := manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: source.Name, Namespace: source.Namespace}
	db := HelmRelease("db", "web", "./chart", id)
	reader := HelmRelease("web", "web", "./chart", id)
	patch := types.Patch{
		Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: reader.Name},
		Patch:  manifesttest.JSONPatch("add", "/spec/dependsOn", []helmv2.DependencyReference{{Name: db.Name}}),
	}
	files := map[string]string{
		"flux/source.yaml":            manifesttest.YAML(source),
		"database/release.yaml":       manifesttest.YAML(db),
		"database/kustomization.yaml": manifesttest.Resources("release.yaml"),
		"web/release.yaml":            manifesttest.YAML(reader),
		"web/kustomization.yaml": manifesttest.YAML(
			types.Kustomization{Resources: []string{"release.yaml"}, Patches: []types.Patch{patch}},
		),
		"chart/Chart.yaml":        manifesttest.ChartMetadata("readiness", "1.0.0"),
		"chart/templates/cm.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}", nil)),
	}
	for _, name := range []string{"web", "database"} {
		owner := manifesttest.KustomizationFrom(
			namespace,
			name,
			"./"+name,
			manifesttest.GitSource(id.Namespace, id.Name),
		)
		owner.Spec.Interval.Duration = time.Minute
		owner.Spec.Prune = true
		files["flux/"+name+".yaml"] = manifesttest.YAML(owner)
	}
	return files
}

// ReleaseOrderingHistory keeps the same reader across a dependency rename or a repaired base patch.
func ReleaseOrderingHistory(tb testing.TB, brokenBase bool) string {
	tb.Helper()
	const url = "https://example.test/readiness.git"
	files := ReleaseOrderingFiles(fixtureSystem, url)
	const builder = "database/kustomization.yaml"
	patch := types.Patch{Target: &types.Selector{Kind: helmv2.HelmReleaseKind, Name: "db"}}
	if brokenBase {
		patch.Patch = manifesttest.JSONPatch("remove", "/metadata/noSuchParent/name", nil)
	} else {
		patch.Patch = manifesttest.JSONPatch("replace", "/metadata/name", "database")
	}
	patched := manifesttest.YAML(
		types.Kustomization{Resources: []string{"release.yaml"}, Patches: []types.Patch{patch}},
	)
	if brokenBase {
		patched, files[builder] = files[builder], patched
	}
	root, repo := TaggedTree(tb, url, "base", files)
	WriteFile(tb, root, builder, patched)
	GitCommitAll(
		tb,
		repo,
		"change target",
		&git.CommitOptions{Author: &object.Signature{Name: gitAuthor, Email: "test@example.invalid"}},
	)
	return root
}

// DuplicateKustomizationKeys injects keys that typed unmarshalling would collapse.
func DuplicateKustomizationKeys(tb testing.TB) string {
	tb.Helper()
	first := types.Kustomization{Namespace: "one"}
	render := func(k types.Kustomization) *kyaml.RNode { return kyaml.MustParse(manifesttest.YAML(k)) }
	entry := render(types.Kustomization{Namespace: first.Namespace, Resources: []string{"../shared"}})
	entry.YNode().Content = append(
		entry.YNode().Content,
		render(types.Kustomization{Namespace: "two"}).YNode().Content...)
	shared := render(
		types.Kustomization{Resources: []string{"cm.yaml"}, Patches: []types.Patch{{Path: "../inputs/patch"}}},
	)
	patch := shared.Field("patches").Value.YNode().Content[0]
	patch.Content = append(
		[]*kyaml.Node{kyaml.NewScalarRNode("path").YNode(), kyaml.NewScalarRNode("../inputs/ignored").YNode()},
		patch.Content...)

	alias := render(first)
	key := kyaml.NewScalarRNode("y").YNode()
	key.Anchor = "namespace"
	alias.YNode().Content = append(
		alias.YNode().Content,
		kyaml.NewScalarRNode("x").YNode(),
		key,
		&kyaml.Node{Kind: kyaml.AliasNode, Alias: key, Value: key.Anchor},
		kyaml.NewScalarRNode("z").YNode(),
	)

	merge := kyaml.MustParse(
		manifesttest.MergeDefaults(nil, first, types.Kustomization{NamePrefix: "pre-"}),
	)
	items := merge.YNode().Content
	key, aliases := items[len(items)-2], items[len(items)-1].Content
	items[len(items)-1] = aliases[0]
	merge.YNode().Content = append(merge.YNode().Content, key, aliases[1])
	return WriteTree(tb, map[string]string{
		"entry/kustomization.yaml":  entry.MustString(),
		"shared/kustomization.yaml": shared.MustString(),
		"shared/cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("", "cm", nil)),
		"inputs/ignored":            manifesttest.YAML([]fluxpatch.JSON6902{}),
		"inputs/patch":              manifesttest.JSONPatch("add", "/data", map[string]string{"key": "changed"}),
		"alias/kustomization.yaml":  alias.MustString(),
		"merge/kustomization.yaml":  merge.MustString(),
	})
}
