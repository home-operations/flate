package orchestrator

import (
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type editWitnessCase struct {
	name, file, next string
	prepare          map[string]string
	second           string
	owners           []manifest.NamedResource
	postRender       bool
	children         [2]string
}

func witnessChartDependencies(alias string, enabled bool) map[string]string {
	release := witnessRelease()
	release.Spec.Values = manifesttest.JSON(common.Values{"value": "old", "child": map[string]bool{"enabled": enabled}})
	return map[string]string{
		"charts/demo/Chart.yaml": manifesttest.YAML(
			chartv2.Metadata{
				APIVersion: chartv2.APIVersionV2,
				Name:       "demo",
				Version:    "1.0.0",
				Dependencies: []*chartv2.Dependency{
					{Name: "child", Version: "1.0.0", Alias: alias, Condition: "child.enabled"},
				},
			},
		),
		"charts/demo/charts/child/Chart.yaml": manifesttest.ChartMetadata("child", "1.0.0"),
		"charts/demo/charts/child/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap("apps", "{{ .Chart.Name }}-output", nil),
		),
		"flux/release.yaml": manifesttest.YAML(release),
	}
}

func editWitnessCases() []editWitnessCase {
	patched := witnessApp()
	patched.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap, Name: "a-output"},
			Patch: manifesttest.YAML(
				[]fluxpatch.JSON6902{{Op: "add", Path: "/data/patched", Value: manifesttest.JSON("new")}},
			),
		},
	}
	postRender := func(value string) string {
		release := witnessRelease()
		release.Spec.PostRenderers = []helmv2.PostRenderer{{Kustomize: &helmv2.Kustomize{Patches: []fluxpatch.Patch{{
			Target: &fluxpatch.Selector{Kind: manifest.KindConfigMap, Name: "release-output"},
			Patch:  manifesttest.YAML(manifesttest.ConfigMap("", "release-output", map[string]string{"post": value})),
		}}}}}
		return manifesttest.YAML(release)
	}
	updatedImage := manifesttest.YAML(manifesttest.ConfigMap("apps", "a-output", map[string]string{
		"value": "${VALUE}", "image": "busybox:2",
	}))
	longer := witnessApp()
	longer.Spec.Interval.Duration = 2 * time.Hour
	lock := chartv2.Lock{
		Generated: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Digest:    "sha256:fixture", Dependencies: []*chartv2.Dependency{},
	}
	refreshed := lock
	refreshed.Generated = lock.Generated.AddDate(0, 0, 1)

	return []editWitnessCase{
		{
			name:   "release-values",
			file:   "flux/release.yaml",
			next:   editedWitnessRelease(),
			owners: []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
		},

		{
			name:   "image",
			file:   "apps/a/cm.yaml",
			next:   updatedImage,
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name:   "kustomization-patch",
			file:   "flux/a.yaml",
			next:   manifesttest.YAML(patched),
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "annotation",
			file: "apps/a/kustomization.yaml",
			next: manifesttest.YAML(
				types.Kustomization{
					Resources:         []string{"cm.yaml"},
					Components:        []string{"../../shared"},
					CommonAnnotations: map[string]string{"edited": "yes"},
				},
			),
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "namespace",
			file: "apps/a/kustomization.yaml",
			next: manifesttest.YAML(
				types.Kustomization{
					Resources:  []string{"cm.yaml"},
					Components: []string{"../../shared"},
					Namespace:  "moved",
				},
			),
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "component",
			file: "shared/kustomization.yaml",
			next: witnessComponent("new"),
			owners: []manifest.NamedResource{
				testutil.KustomizationID("apps", "a"),
				testutil.KustomizationID("apps", "b"),
			},
		},

		{
			name:   "substitution",
			file:   "flux/vars.yaml",
			next:   manifesttest.YAML(manifesttest.ConfigMap("apps", "vars", map[string]string{"VALUE": "new"})),
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{name: "interval", file: "flux/a.yaml", next: manifesttest.YAML(longer)},

		{
			name: "nested-patch",
			file: "patches/nested/patch.yaml",
			next: manifesttest.YAML(manifesttest.ConfigMap("apps", "a-output", map[string]string{"patched": "new"})),
			prepare: map[string]string{
				"apps/a/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{Resources: []string{"../../bases/a"}, Components: []string{"../../shared"}},
				),

				"bases/a/kustomization.yaml": manifesttest.YAML(
					types.Kustomization{
						Resources: []string{"../../apps/a/cm.yaml"},
						Patches:   []types.Patch{{Path: "../../patches/nested/patch.yaml"}},
					},
				),

				"patches/nested/patch.yaml": manifesttest.YAML(
					manifesttest.ConfigMap("apps", "a-output", map[string]string{"patched": "old"}),
				),
			},
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "resourceset-input",
			file: "flux/set.yaml",
			next: manifesttest.YAML(witnessResourceSet("new")),
			owners: []manifest.NamedResource{
				{
					Group:     manifest.FluxOperatorDomain,
					Kind:      manifest.KindResourceSet,
					Namespace: "apps",
					Name:      "set",
				},
			},
		},

		{
			name:   "multi-file",
			file:   "apps/a/cm.yaml",
			next:   updatedImage,
			second: "flux/release.yaml",
			owners: []manifest.NamedResource{
				testutil.KustomizationID("apps", "a"),
				testutil.HelmReleaseID("apps", "release"),
			},
		},

		{name: "readme", file: "README.md", next: "unconsumed\n"},

		{
			name: "unused",
			file: "apps/a/unused.yaml",
			next: manifesttest.YAML(manifesttest.ConfigMap("", "unused", nil)),
		},

		{
			name:     "dependency-alias",
			file:     "charts/demo/Chart.yaml",
			next:     witnessChartDependencies("mirror", true)["charts/demo/Chart.yaml"],
			prepare:  witnessChartDependencies("copy", true),
			owners:   []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
			children: [2]string{"copy-output", "mirror-output"},
		},

		{
			name:     "dependency-condition",
			file:     "flux/release.yaml",
			next:     witnessChartDependencies("copy", false)["flux/release.yaml"],
			prepare:  witnessChartDependencies("copy", true),
			owners:   []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
			children: [2]string{"copy-output", ""},
		},

		{
			name:   "comment",
			file:   "apps/a/cm.yaml",
			next:   "# byte-sensitive input\n" + workWitnessFiles()["apps/a/cm.yaml"],
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "scalar-whitespace",
			file: "apps/a/cm.yaml",
			next: manifesttest.YAML(
				manifesttest.ConfigMap(
					"apps",
					"a-output",
					map[string]string{"value": "${VALUE} ", "image": "busybox:1"},
				),
			),
			owners: []manifest.NamedResource{testutil.KustomizationID("apps", "a")},
		},

		{
			name: "template-whitespace",
			file: "charts/demo/templates/cm.yaml",
			next: manifesttest.YAML(manifesttest.ConfigMap("apps", "release-output", map[string]string{
				"value": `{{ printf "%s " .Values.value }}`,
			})),
			owners: []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
		},

		{
			name:   "chart-version",
			file:   "charts/demo/Chart.yaml",
			next:   manifesttest.ChartMetadata("demo", "1.0.1"),
			owners: []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
		},

		{
			name: "chart-lock",
			file: "charts/demo/Chart.lock",
			next: manifesttest.YAML(refreshed),
			prepare: map[string]string{
				"charts/demo/Chart.lock": manifesttest.YAML(lock),
			},
			owners: []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
		},

		{
			name: "post-render",
			file: "flux/release.yaml",
			next: postRender("new"),
			prepare: map[string]string{
				"flux/release.yaml": postRender("old"),
			},
			owners:     []manifest.NamedResource{testutil.HelmReleaseID("apps", "release")},
			postRender: true,
		},
	}
}
