package cli

import (
	"fmt"
	"strings"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	benchNamespace     = "apps"
	benchChart         = "demo"
	benchVersion       = "1.0.0"
	benchReleaseFile   = "flux/release.yaml"
	benchTemplateFile  = "charts/demo/templates/cm.yaml"
	benchAppPackage    = "app/kustomization.yaml"
	benchOwnerFile     = "flux/owner.yaml"
	benchSetFile       = "flux/set.yaml"
	benchComponentFile = "shared/kustomization.yaml"
	benchVarsFile      = "flux/vars.yaml"
	benchInitial       = "old"
	benchChanged       = "new"
)

// The benchmark measures parsing manifests without controller status or implicit defaults.
func benchManifest(object runtime.Object) *kyaml.RNode {
	var node kyaml.RNode
	if err := node.UnmarshalJSON(manifesttest.JSON(object).Raw); err != nil {
		panic(err)
	}
	if err := node.PipeE(kyaml.Clear("status")); err != nil {
		panic(err)
	}
	node.Field("metadata").Value.YNode().Style = kyaml.FlowStyle
	if node.Field("spec") == nil {
		if data := node.Field("data"); data != nil {
			data.Value.YNode().Style = kyaml.FlowStyle
		}
		return &node
	}
	spec := node.Field("spec").Value
	benchFlowStyle(spec)
	if field := spec.Field("prune"); field != nil && field.Value.YNode().Value == "false" {
		if err := spec.PipeE(kyaml.Clear("prune")); err != nil {
			panic(err)
		}
	}
	if interval := spec.Field("interval"); interval != nil {
		value := interval.Value.YNode()
		if value.Value == "0s" {
			if err := spec.PipeE(kyaml.Clear("interval")); err != nil {
				panic(err)
			}
		} else {
			value.Value = strings.TrimSuffix(value.Value, "0m0s")
		}
	}
	return &node
}

func benchFlowStyle(spec *kyaml.RNode) {
	if chart := spec.Field("chart"); chart != nil {
		ref := chart.Value.Field("spec").Value
		ref.YNode().Style = kyaml.FlowStyle
		if revision := ref.Field("ref"); revision != nil {
			revision.Value.Field("tag").Value.YNode().Style = kyaml.SingleQuotedStyle
		}
		if version := ref.Field("version"); version != nil {
			version.Value.YNode().Style = kyaml.SingleQuotedStyle
		}
	}
	for _, key := range []string{"values", "sourceRef"} {
		if field := spec.Field(key); field != nil {
			field.Value.YNode().Style = kyaml.FlowStyle
		}
	}
	if spec.Field("url") != nil {
		spec.YNode().Style = kyaml.FlowStyle
	}
}

func benchOwner(name, dir string) *kustomizev1.Kustomization {
	return &kustomizev1.Kustomization{
		Name: name, Namespace: benchNamespace,
		Spec: kustomizev1.KustomizationSpec{
			Interval: metav1.Duration{Duration: time.Hour}, Path: dir,
			SourceRef: kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.GitRepositoryKind, Name: "cluster"},
		},
	}
}

func benchAppOwner() *kustomizev1.Kustomization {
	owner := benchOwner("app", "./app")
	owner.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "vars"}},
	}
	return owner
}

func benchRelease(name string) *helmv2.HelmRelease {
	return &helmv2.HelmRelease{
		Name: name, Namespace: benchNamespace,
		Spec: helmv2.HelmReleaseSpec{
			Interval: metav1.Duration{Duration: time.Hour},
			Chart:    &helmv2.HelmChartTemplate{},
		},
	}
}

func benchLocalRelease(value string) string {
	hr := benchRelease("release")
	hr.Spec.Chart.Spec = helmv2.HelmChartTemplateSpec{
		Chart:     "charts/" + benchChart,
		SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: "cluster"},
	}
	hr.Spec.Values = manifesttest.JSON(map[string]string{"value": value})
	return benchManifest(hr).MustString()
}

func benchSet(value string) string {
	set := fluxopv1.ResourceSet{
		Name: "set", Namespace: benchNamespace,
		Spec: fluxopv1.ResourceSetSpec{
			Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("one"), "value": manifesttest.JSON(value)}},
			Resources: []*apix.JSON{
				manifesttest.JSON(
					manifesttest.ConfigMap(
						benchNamespace,
						"set-<< inputs.name >>",
						map[string]string{"value": "<< inputs.value >>"},
					),
				),
			},
		},
	}
	return benchManifest(&set).MustString()
}

func benchComponent(value string) string {
	return manifesttest.YAML(&types.Kustomization{
		APIVersion: types.ComponentVersion, Kind: types.ComponentKind,
		CommonAnnotations: map[string]string{"shared": value},
	})
}

func benchPayload(i, tag int) string {
	return benchManifest(manifesttest.ConfigMap(benchNamespace, fmt.Sprintf("output-%04d", i), map[string]string{
		"value": "${VALUE}", "image": fmt.Sprintf("busybox:%d", tag),
	})).MustString()
}

func benchApp(count int) *types.Kustomization {
	app := &types.Kustomization{Components: []string{"../shared"}}
	for i := range count {
		app.Resources = append(app.Resources, fmt.Sprintf("cm-%04d.yaml", i))
	}
	return app
}

func workBenchFiles(count int) map[string]string {
	app := benchApp(count)
	template := manifesttest.ConfigMap(benchNamespace, "release-output", map[string]string{"value": "HELM_VALUE"})
	files := map[string]string{
		"flux/kustomization.yaml": manifesttest.YAML(
			&types.Kustomization{Resources: []string{"owner.yaml", "release.yaml", "set.yaml", "vars.yaml"}},
		),
		benchOwnerFile: benchManifest(benchAppOwner()).MustString(),
		benchSetFile:   benchSet(benchInitial),
		benchVarsFile: manifesttest.YAML(
			manifesttest.ConfigMap(benchNamespace, "vars", map[string]string{"VALUE": benchInitial}),
		),
		benchComponentFile: benchComponent(benchInitial),
		benchReleaseFile:   benchLocalRelease(benchInitial),
		"charts/demo/Chart.yaml": manifesttest.YAML(
			&chartv2.Metadata{APIVersion: chartv2.APIVersionV2, Name: benchChart, Version: benchVersion},
		),
		benchTemplateFile: strings.Replace(manifesttest.YAML(template), "HELM_VALUE", "{{ .Values.value | quote }}", 1),
		benchAppPackage:   manifesttest.YAML(app),
	}
	for i, name := range app.Resources {
		files["app/"+name] = benchPayload(i, 1)
	}
	return files
}

func workBenchEdits(count int) []struct {
	name             string
	prepare, changes map[string]string
	owners           int
} {
	const first = "app/cm-0000.yaml"
	const patch = "patches/nested/patch.yaml"
	action := []kustomize.JSON6902{{Op: "add", Path: "/data/patched", Value: manifesttest.JSON(benchChanged)}}
	patched := benchAppOwner()
	patched.Spec.Patches = []kustomize.Patch{
		{
			Target: &kustomize.Selector{
				Kind: manifest.KindConfigMap,
				Name: "output-0000",
			},
			Patch: string(manifesttest.JSON(action).Raw),
		},
	}
	interval := benchAppOwner()
	interval.Spec.Interval.Duration *= 2
	annotated, moved := benchApp(count), benchApp(count)
	annotated.CommonAnnotations = map[string]string{"edited": "yes"}
	moved.Namespace = "moved"
	nested := func(value string) string {
		return manifesttest.YAML(
			manifesttest.ConfigMap(benchNamespace, "output-0000", map[string]string{"patched": value}),
		)
	}
	release := benchLocalRelease(benchChanged)
	image := benchPayload(0, 2)
	return []struct {
		name             string
		prepare, changes map[string]string
		owners           int
	}{
		{"release-values", nil, map[string]string{benchReleaseFile: release}, 1},
		{"image", nil, map[string]string{first: image}, 1},
		{"kustomization-patch", nil, map[string]string{benchOwnerFile: benchManifest(patched).MustString()}, 1},
		{"annotation", nil, map[string]string{benchAppPackage: manifesttest.YAML(annotated)}, 1},
		{"namespace", nil, map[string]string{benchAppPackage: manifesttest.YAML(moved)}, 1},
		{"component", nil, map[string]string{benchComponentFile: benchComponent(benchChanged)}, 1},
		{
			"substitution",
			nil,
			map[string]string{
				benchVarsFile: manifesttest.YAML(
					manifesttest.ConfigMap(benchNamespace, "vars", map[string]string{"VALUE": benchChanged}),
				),
			},
			1,
		},
		{"interval", nil, map[string]string{benchOwnerFile: benchManifest(interval).MustString()}, 0},
		{
			"nested-patch",
			map[string]string{
				benchAppPackage: manifesttest.YAML(
					&types.Kustomization{Resources: []string{"../base"}, Components: []string{"../shared"}},
				),
				"base/kustomization.yaml": manifesttest.YAML(
					&types.Kustomization{
						Resources: []string{"../" + first},
						Patches:   []types.Patch{{Path: "../" + patch}},
					},
				),
				patch: nested(benchInitial),
			},
			map[string]string{patch: nested(benchChanged)},
			1,
		},
		{"resourceset-input", nil, map[string]string{benchSetFile: benchSet(benchChanged)}, 1},
		{"multi-file", nil, map[string]string{first: image, benchReleaseFile: release}, 2},
	}
}

func TestBenchmarkWorkCLI_RepositorySource(t *testing.T) {
	t.Parallel()
	var release helmv2.HelmRelease
	assert.NoError(t, yaml.Unmarshal([]byte(workBenchFiles(1)[benchReleaseFile]), &release))
	assert.Diff(
		t,
		release.Spec.Chart.Spec.SourceRef,
		&helmv2.CrossNamespaceObjectReference{Kind: sourcev1.GitRepositoryKind, Name: "cluster"},
	)
}

func TestBenchmarkWorkCLI_ImageEdit(t *testing.T) {
	t.Parallel()
	files := workBenchFiles(2)
	var edited string
	for _, edit := range workBenchEdits(2) {
		if edit.name == "image" {
			edited = edit.changes["app/cm-0000.yaml"]
		}
	}
	for _, tc := range []struct{ name, body, image string }{
		{"first", files["app/cm-0000.yaml"], "busybox:1"},
		{"second", files["app/cm-0001.yaml"], "busybox:1"},
		{"edited", edited, "busybox:2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cm corev1.ConfigMap
			assert.NoError(t, yaml.Unmarshal([]byte(tc.body), &cm))
			assert.Diff(t, cm.Data, map[string]string{"image": tc.image, "value": "${VALUE}"})
		})
	}
}
