package orchestrator

import (
	"context"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_ScanAndPathWarnings(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		sameRoot bool
		category string
	}{
		{name: "empty scan", category: "EmptyScan"},
		{name: "same root", sameRoot: true, category: "PathConfig"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testRenderScanAndPathWarningsCase(t, &tt)
		},
		)
	}
}

// TestRender_StaleValuesWarning is the konflate-facing contract: a HelmRelease
// pinning a value no chart template references surfaces as a structured
// Result.Warnings entry (Category WarnStaleValues, attributed to the HR, Detail
// = the unused keys) — not just a log line. A sibling HR on a chart that
// consumes .Values wholesale (toYaml) produces no warning.
func TestRender_StaleValuesWarning(t *testing.T) {
	t.Parallel()

	dir := testutil.TempDir(t)
	testutil.WriteFile(t, dir, "kustomization.yaml", manifesttest.Resources("hr.yaml"))
	release := testutil.HelmRelease("app", "apps", "charts/app", manifest.BootstrapSourceID)
	release.Spec.Interval.Duration = 10 * time.Minute
	release.Spec.Values = manifesttest.JSON(map[string]any{"greeting": "hi", "oldUnusedKey": true})
	opaqueRelease := testutil.HelmRelease("opaque", "apps", "charts/opaque", manifest.BootstrapSourceID)
	opaqueRelease.Spec.Interval.Duration = 10 * time.Minute
	opaqueRelease.Spec.Values = manifesttest.JSON(map[string]any{"greeting": "hi", "oldUnusedKey": true})
	testutil.WriteFile(
		t,
		dir,
		"hr.yaml",
		manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
			release,
			opaqueRelease,
		),
	)
	// appchart names .Values.greeting → flate flags the unreferenced oldUnusedKey.
	testutil.WriteFile(t, dir, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
	testutil.WriteFile(t, dir, "charts/app/values.yaml", manifesttest.YAML(map[string]string{"greeting": "hi"}))
	testutil.WriteFile(
		t,
		dir,
		"charts/app/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap("", "{{ .Release.Name }}-cm", map[string]string{"g": "{{ .Values.greeting }}"}),
		),
	)
	// opaquechart dumps .Values wholesale → detection must stay silent.
	testutil.WriteFile(t, dir, "charts/opaque/Chart.yaml", manifesttest.ChartMetadata("opaque", "0.1.0"))
	testutil.WriteFile(t, dir, "charts/opaque/values.yaml", manifesttest.YAML(map[string]string{"greeting": "hi"}))
	testutil.WriteFile(
		t,
		dir,
		"charts/opaque/templates/cm.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"{{ .Release.Name }}-cm",
				map[string]string{"v": "{{- toYaml .Values | nindent 4 }}\n"},
			),
		),
	)

	renderedSingleton1, err := renderTreesForTest(
		context.Background(),
		t,
		[]Tree{
			{
				Path:     dir,
				SelfURLs: []string{"https://example.test/cluster.git"},
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{},
	)

	assert.FatalIf(t, len(renderedSingleton1) != 1, "missing render: %v", err)

	res := renderedSingleton1[0].Result

	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(res.Failed) != 0,
		"advisory must not fail the render; Failed=%v", res.Failed)

	app := testutil.HelmReleaseID("apps", "app")
	opaque := testutil.HelmReleaseID("apps", "opaque")

	var got *manifest.Warning
	for i := range res.Warnings {
		w := res.Warnings[i]

		assert.ErrorIf(t, w.Resource == opaque, "a chart consuming .Values wholesale must not warn; got %+v", w)

		if w.Resource == app && w.Category == manifest.WarnStaleValues {
			got = &res.Warnings[i]
		}
	}
	assert.FatalIf(t, got == nil,
		"missing StaleValues warning for %s; Warnings=%+v", app, res.Warnings)
	assert.ErrorIf(t, !slices.Equal(got.Detail, []string{"oldUnusedKey"}),
		"warning Detail = %v, want [oldUnusedKey]", got.Detail)
}

func TestRender_UnresolvedSubstitutionWarning(t *testing.T) {
	t.Parallel()
	dir := testutil.TempDir(t)
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "cluster-secrets")
	testutil.WriteManifests(t, dir, "kubernetes/flux/cluster-apps.yaml", owner)
	ownerOwner := manifesttest.KustomizationFrom(
		"flux-system",
		"other-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	ownerOwner.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "cluster-secrets")
	testutil.WriteManifests(t, dir, "kubernetes/flux/other-apps.yaml", ownerOwner)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "flux-system",
				Resources:  []string{"./cm.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/cm.yaml",
		manifesttest.ConfigMap("", "app", map[string]string{"k": "v"}),
	)

	renderedSingleton2, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2},
	)

	assert.FatalIf(t, len(renderedSingleton2) != 1, "missing render: %v", err)

	res := renderedSingleton2[0].Result
	assert.FatalIf(t, err == nil || len(res.Failed) != 2,
		"required absent Secrets were admitted: error=%v failures=%v", err, res.Failed)

	for _, warning := range res.Warnings {
		assert.FatalIf(
			t,
			warning.Category == manifest.WarnUnresolvedSubstitution,
			"failed reference reported success warning: %+v",
			warning,
		)
	}
	permitted, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2, AllowMissingKinds: []string{manifest.KindSecret}},
	)
	assert.FatalIf(t, err != nil || len(permitted) != 1, "permitted absent-input render: %v", err)
	assert.Equal(t, len(permitted[0].Result.Failed), 0)
	var warnings []manifest.Warning
	for _, warning := range permitted[0].Result.Warnings {
		if warning.Category == manifest.WarnUnresolvedSubstitution {
			warnings = append(warnings, warning)
		}
	}
	want := manifest.Warning{
		Category: manifest.WarnUnresolvedSubstitution,
		Message: `substituteFrom Secret "cluster-secrets" could not be read offline; ` +
			"its variables are unavailable, so their ${VAR} references may remain unsubstituted " +
			"or resolve to defaults or empty values",
		Count: 2,
	}
	assert.Diff(t, warnings, []manifest.Warning{want})
	testutil.WriteManifests(
		t,
		dir,
		"kubernetes/apps/external-secret.yaml",
		manifesttest.ExternalSecret("flux-system", "cluster-secrets", "cluster-secrets"),
	)
	testutil.WriteFile(
		t,
		dir,
		"kubernetes/apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "flux-system",
				Resources:  []string{"./cm.yaml", "./external-secret.yaml"},
			},
		),
	)
	renderedSingleton2, err = renderTreesForTest(t.Context(), t,
		[]Tree{{Path: dir, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2},
	)

	assert.FatalIf(t, err != nil || len(renderedSingleton2) != 1, "producer-declared render: %v", err)

	res = renderedSingleton2[0].Result
	assert.Equal(t, len(res.Failed), 0)
	warnings = nil
	for _, warning := range res.Warnings {
		if warning.Category == manifest.WarnUnresolvedSubstitution {
			warnings = append(warnings, warning)
		}
	}
	assert.Diff(t, warnings, []manifest.Warning{want})
}

func testRenderScanAndPathWarningsCase(t *testing.T, testCaseInput *struct {
	name string

	sameRoot bool
	category string
},
) {
	t.Helper()

	root := testutil.TempDir(t)
	cfg := treeConfig{CacheDir: t.TempDir(), Concurrency: 2, Path: root}
	if testCaseInput.sameRoot {
		cfg.Input = testDirectoryInput(t, root)
		cfg.BaseInput = cfg.Input
	}
	cfg.ID = manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}
	runs, err := renderTreesForTest(t.Context(), t, []Tree{cfg.Tree}, cfg.Config)

	assert.FatalIf(t, len(runs) != 1, "missing run: %v", err)

	res := runs[0].Result

	assert.FatalIf(t, err != nil, "%v", err)

	var warnings []manifest.Warning
	{
		wValues := res.Warnings
		for wIndex := range wValues {
			w := wValues[wIndex]

			if w.Category == testCaseInput.category {
				warnings = append(warnings, w)
			}
		}
	}
	assert.FatalIf(t, len(warnings) != 1,
		"warnings = %+v, want one %s", res.Warnings, testCaseInput.category)

	assert.Equal(t, warnings[0].Count, 1)
	if testCaseInput.sameRoot {
		assert.Diff(t, warnings[0].Detail, []string{root})
	}
}
