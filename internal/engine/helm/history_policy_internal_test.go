package helm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	helmregistry "helm.sh/helm/v4/pkg/registry"

	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_HistoryPolicyProjection(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	chartDir := t.TempDir()
	testutil.WriteFile(t, chartDir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(t, chartDir, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "original", nil))
	directory := t.TempDir()
	renderer := NewClient(cachetest.New(t, directory, cache.New), nil)
	hr := newHR()
	assert.NoError(
		t,
		json.Unmarshal(
			[]byte(
				`{"chart":{"spec":{"chart":"mychart","sourceRef":{"kind":"GitRepository","name":"chart-repo","namespace":"flux-system"}}}}`,
			),
			&hr.HelmReleaseSpec,
		),
	)
	input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", chartDir)}
	_, receipt, err := testutil.RenderMaps(renderer.Template(t.Context(), hr, nil, input))
	assert.NoError(t, err)
	child := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "child",
	}
	records := map[manifest.NamedResource]manifest.DiscoveryRecord{
		child: {
			Refs:         []manifest.NamedResource{manifest.BootstrapSourceID},
			ContentRoots: map[manifest.NamedResource][]string{manifest.BootstrapSourceID: {"apps/blue"}},
		},
	}
	assert.NoError(
		t,
		renderer.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt,
				Sources: []manifest.SourceEvidence{},
				Records: maps.All(records),
			},
		),
	)
	initial, found := renderer.PreviousRender(t.Context(), hr, nil, input)
	assert.Equal(t, found, persistent)
	assert.Equal(t, initial != nil, persistent)
	if persistent {
		assert.Diff(t, maps.Collect(initial), records)
	}
	frame := receipt.Value().(renderFrame)
	assert.NoError(t, renderer.cache.Close())
	renderer = NewClient(cachetest.New(t, directory, cache.New), nil)
	indexPath := filepath.Join(directory, "oci", "index.json")
	index, err := os.ReadFile(indexPath)
	assert.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, renderer.cache.Close())
		after, readErr := os.ReadFile(indexPath)
		assert.NoError(t, readErr)
		assert.Equal(t, bytes.Equal(index, after), true)
	})
	input.Admit = func(RenderAdmission) (bool, error) { t.Fatal("history called Admit"); return false, nil }
	for _, tc := range []struct {
		name, patch string
		complete    bool
	}{
		{"common labels", `{"commonMetadata":{"labels":{"rev":"changed"}}}`, true},
		{"common empty", `{"commonMetadata":{}}`, true},
		{"interval", `{"interval":"5m"}`, true},
		{"kube config", `{"kubeConfig":{"secretRef":{"name":"cluster"}}}`, true},
		{"storage namespace", `{"storageNamespace":"storage"}`, true},
		{"timeout", `{"timeout":"5m"}`, true},
		{"max history", `{"maxHistory":7}`, true},
		{"service account", `{"serviceAccountName":"controller"}`, true},
		{"persistent client", `{"persistentClient":false}`, true},
		{"drift detection", `{"driftDetection":{"mode":"enabled"}}`, true},
		{"rollback", `{"rollback":{"timeout":"5m"}}`, true},
		{"uninstall", `{"uninstall":{"timeout":"5m"}}`, true},
		{"wait strategy", `{"waitStrategy":{"name":"poller"}}`, true},
		{"chart labels", `{"chart":{"metadata":{"labels":{"team":"changed"}}}}`, false},
		{"chart annotations", `{"chart":{"metadata":{"annotations":{"note":"changed"}}}}`, false},
		{"chart interval", `{"chart":{"spec":{"interval":"5m"}}}`, false},
		{"chart reconcile strategy", `{"chart":{"spec":{"reconcileStrategy":"Revision"}}}`, false},
		{"chart verification", `{"chart":{"spec":{"verify":{"provider":"cosign"}}}}`, false},
		{"template chart name", `{"chart":{"spec":{"chart":"already-resolved"}}}`, false},
		{"template chart version", `{"chart":{"spec":{"version":"2.0.0"}}}`, false},
		{"template values files", `{"chart":{"spec":{"valuesFiles":["already-resolved.yaml"]}}}`, false},
		{"template missing values", `{"chart":{"spec":{"ignoreMissingValuesFiles":true}}}`, false},
		{"prepared inline values", `{"values":{"already":"resolved"}}`, true},
		{"install wait", `{"install":{"disableWait":true}}`, true},
		{"install wait jobs", `{"install":{"disableWaitForJobs":true}}`, true},
		{"install timeout", `{"install":{"timeout":"5m"}}`, true},
		{"install remediation", `{"install":{"remediation":{"retries":2}}}`, true},
		{"install strategy", `{"install":{"strategy":{"name":"RetryOnFailure","retryInterval":"2m"}}}`, true},
		{"install ownership", `{"install":{"disableTakeOwnership":true}}`, true},
		{"install namespace", `{"install":{"createNamespace":true}}`, true},
		{"install apply", `{"install":{"serverSideApply":true}}`, true},
		{"prepared install skip crds", `{"install":{"skipCRDs":true}}`, true},
		{"active install crds", `{"install":{"crds":"Skip"}}`, false},
		{"prepared install schema", `{"install":{"disableSchemaValidation":true}}`, true},
		{"active install openapi", `{"install":{"disableOpenAPIValidation":true}}`, false},
		{"upgrade wait", `{"upgrade":{"disableWait":true}}`, true},
		{"upgrade wait jobs", `{"upgrade":{"disableWaitForJobs":true}}`, true},
		{"upgrade timeout", `{"upgrade":{"timeout":"5m"}}`, true},
		{"upgrade remediation", `{"upgrade":{"remediation":{"retries":2}}}`, true},
		{"upgrade strategy", `{"upgrade":{"strategy":{"name":"RetryOnFailure","retryInterval":"2m"}}}`, true},
		{"upgrade ownership", `{"upgrade":{"disableTakeOwnership":true}}`, true},
		{"upgrade cleanup", `{"upgrade":{"cleanupOnFail":true}}`, true},
		{"upgrade force", `{"upgrade":{"force":true}}`, true},
		{"upgrade preserve values", `{"upgrade":{"preserveValues":true}}`, true},
		{"upgrade chart lifecycle", `{"upgrade":{"chartNameChangeStrategy":"InPlaceUpdate"}}`, true},
		{"upgrade apply", `{"upgrade":{"serverSideApply":"enabled"}}`, true},
		{"prepared upgrade crds", `{"upgrade":{"crds":"Skip"}}`, true},
		{"prepared upgrade schema", `{"upgrade":{"disableSchemaValidation":true}}`, true},
		{"prepared upgrade openapi", `{"upgrade":{"disableOpenAPIValidation":true}}`, true},
		{"test failure", `{"test":{"ignoreFailures":true}}`, true},
		{"test timeout", `{"test":{"timeout":"5m"}}`, true},
		{"test filters", `{"test":{"filters":[{"name":"ignored","exclude":true}]}}`, true},
		{"suspend", `{"suspend":true}`, false},
		{"declared chart kind", `{"chart":{"spec":{"sourceRef":{"kind":"Bucket"}}}}`, false},
		{"declared chart name", `{"chart":{"spec":{"sourceRef":{"name":"other"}}}}`, false},
		{"declared chart namespace", `{"chart":{"spec":{"sourceRef":{"namespace":"other"}}}}`, false},
		{"chart ref", `{"chartRef":{"kind":"HelmChart","name":"other","namespace":"flux-system"}}`, false},
		{"depends on", `{"dependsOn":[{"name":"dependency","readyExpr":"true"}]}`, false},
		{"values from", `{"valuesFrom":[{"kind":"ConfigMap","name":"values","valuesKey":"key","targetPath":"root","optional":true}]}`, false},
		{"health expressions", manifesttest.MergePatch(&helmv2.HelmReleaseSpec{HealthCheckExprs: []fluxpatch.CustomHealthCheck{{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Pod", Current: "true"}}}), false},
		{"post render strategy", `{"postRenderStrategy":"separate"}`, false},
		{"common annotations", `{"commonMetadata":{"annotations":{"policy":"changed"}}}`, false},
		{"release name", `{"releaseName":"different"}`, false},
		{"target namespace", `{"targetNamespace":"different"}`, false},
		{"post renderers", `{"postRenderers":[{"kustomize":{"images":[{"name":"image","newTag":"different"}]}}]}`, false},
		{"install hooks", `{"install":{"disableHooks":true}}`, false},
		{"install replace", `{"install":{"replace":true}}`, false},
		{"upgrade hooks", `{"upgrade":{"disableHooks":true}}`, true},
		{"test enable", `{"test":{"enable":true}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateHistoryPolicyProjectionCase(
				t,
				&testTemplateHistoryPolicyProjectionCaseInputs{
					renderer: &renderer,
					frame:    &frame,
					hr:       &hr,
					input:    &input,
					tc:       &tc,
				},
			)
		},
		)
	}
	for _, tc := range []struct {
		name   string
		change func(*manifest.HelmRelease, *RenderOptions)
	}{
		{"effective chart", func(h *manifest.HelmRelease, _ *RenderOptions) { h.Chart.Name = "different" }},
		{"effective version", func(h *manifest.HelmRelease, _ *RenderOptions) { h.Chart.Version = "different" }},
		{"effective values files", func(h *manifest.HelmRelease, _ *RenderOptions) { h.ChartValuesFiles = []string{"different.yaml"} }},
		{"effective missing values", func(h *manifest.HelmRelease, _ *RenderOptions) { h.IgnoreMissingValuesFiles = true }},
		{"effective crds", func(h *manifest.HelmRelease, _ *RenderOptions) { h.Install = &helmv2.Install{CRDs: helmv2.Skip} }},
		{"effective schema", func(h *manifest.HelmRelease, _ *RenderOptions) { h.DisableSchemaValidation = true }},
		{"effective openapi", func(h *manifest.HelmRelease, _ *RenderOptions) {
			h.Install = &helmv2.Install{DisableOpenAPIValidation: true}
		}},
		{"effective values", func(h *manifest.HelmRelease, _ *RenderOptions) { h.Values = map[string]any{"different": true} }},
		{"skip kinds", func(_ *manifest.HelmRelease, o *RenderOptions) { o.SkipKinds = []string{"ConfigMap"} }},
		{"skip crds", func(_ *manifest.HelmRelease, o *RenderOptions) { o.SkipCRDs = true }},
		{"skip tests", func(_ *manifest.HelmRelease, o *RenderOptions) { o.SkipTests = true }},
		{"kube version", func(_ *manifest.HelmRelease, o *RenderOptions) { o.KubeVersion = "1.31.0" }},
		{"api versions", func(_ *manifest.HelmRelease, o *RenderOptions) { o.APIVersions = "custom.io/v1" }},
		{"dns", func(_ *manifest.HelmRelease, o *RenderOptions) { o.EnableDNS = true }},
		{"digest policy", func(_ *manifest.HelmRelease, o *RenderOptions) { o.DisableChartDigestTracking = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateHistoryPolicyProjectionCase2(
				t,
				&testTemplateHistoryPolicyProjectionCase2Inputs{renderer: &renderer, hr: &hr, input: &input, tc: &tc},
			)
		},
		)
	}
	t.Run("metadata acceptance writes nothing", func(t *testing.T) {
		t.Parallel()
		testTemplateHistoryPolicyProjectionMetadataAcceptanceWritesNothing(
			t,
			&testTemplateHistoryPolicyProjectionMetadataAcceptanceWritesNothingInputs{
				hr:      &hr,
				input:   &input,
				records: &records,
			},
		)
	},
	)
}

func TestTemplate_SelectedActionHistory(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	chartDir := t.TempDir()
	testutil.WriteFile(t, chartDir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(
		t,
		chartDir,
		"mychart/templates/cm.yaml",
		manifesttest.ConfigMap("", "{{ .Release.Name }}", nil),
	)

	t.Run("install", func(t *testing.T) {
		t.Parallel()
		renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
		hr := newHR()
		input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", chartDir)}
		_, receipt, err := testutil.RenderMaps(renderer.Template(t.Context(), hr, nil, input))
		assert.NoError(t, err)
		child := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "default", Name: "demo"}
		records := map[manifest.NamedResource]manifest.DiscoveryRecord{child: {}}
		assert.NoError(
			t,
			renderer.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt,
					Sources: []manifest.SourceEvidence{},
					Records: maps.All(records),
				},
			),
		)
		initial, found := renderer.PreviousRender(t.Context(), hr, nil, input)
		assert.Equal(t, found, persistent)
		assert.Equal(t, initial != nil, persistent)
		if persistent {
			assert.Diff(t, maps.Collect(initial), records)
		}
		frame := receipt.Value().(renderFrame)
		for _, tc := range []struct {
			name                      string
			policy                    helmv2.CRDsPolicy
			openAPI, active, complete bool
			target, release           string
		}{
			{name: "empty", active: true, complete: true},
			{name: "default", policy: helmv2.Create, active: true, complete: true},
			{name: "replace", policy: helmv2.CreateReplace, active: true, complete: true},
			{name: "skip", policy: helmv2.Skip, active: true},
			{name: "openapi", openAPI: true, active: true},
			{name: "inactive", policy: helmv2.Skip, openAPI: true, complete: true},
			{name: "target namespace", target: "apps"},
			{name: "release name", release: "chosen"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				changed := hr.Clone()
				if !tc.active {
					changed.Upgrade = &helmv2.Upgrade{CRDs: tc.policy, DisableOpenAPIValidation: tc.openAPI}
				} else {
					changed.Install = &helmv2.Install{CRDs: tc.policy, DisableOpenAPIValidation: tc.openAPI}
				}
				changed.TargetNamespace, changed.HelmReleaseSpec.ReleaseName = tc.target, tc.release
				prepared, prepareErr := renderer.prepareTemplate(t.Context(), changed, nil, &input)
				assert.NoError(t, prepareErr)
				assert.Equal(
					t,
					prepared.key == frame.Key && frame.Inputs.Equal(&prepared.binding, equalTemplatePolicy),
					tc.complete,
				)
				previous, complete := renderer.PreviousRender(t.Context(), changed, nil, input)
				assert.Equal(t, complete, false)
				assert.Equal(t, previous == nil, true)
				warm, _, err := testutil.RenderMaps(renderer.Template(t.Context(), changed, nil, input))
				assert.NoError(t, err)
				fresh := NewClient(cachetest.New(t, "", cache.New), nil)
				cold, _, err := testutil.RenderMaps(fresh.Template(t.Context(), changed, nil, input))
				assert.NoError(t, err)
				assert.Diff(t, warm, cold)
			})
		}
	})
}

func TestPreviousRender_InlineOCITemplatePolicy(t *testing.T) {
	t.Parallel()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	st, hr, dir := ociRenderFixture(t)
	hr.ChartRef = nil
	hr.HelmReleaseSpec.Chart = &helmv2.HelmChartTemplate{
		Kind:       manifest.KindOCIRepository,
		ObjectMeta: &helmv2.HelmChartTemplateObjectMeta{Labels: map[string]string{"label": "one"}},
		Spec: helmv2.HelmChartTemplateSpec{OCIRepositorySpec: sourcev1.OCIRepositorySpec{
			URL:       "oci://example.test/podinfo",
			Reference: &sourcev1.OCIRepositoryRef{Tag: "6.15.0"},
			Interval:  &metav1.Duration{Duration: time.Minute},
		}},
	}
	assert.NoError(t, hr.ResolveChartSource(nil))
	generated, err := manifest.GeneratedObjects(hr)
	assert.NoError(t, err)
	st.AddObject(generated.Objects[0])
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	st.SetArtifact(
		hr.ChartSource(),
		&store.SourceArtifact{
			Kind:      manifest.KindOCIRepository,
			FS:        chartFixtureFS(hr, os.DirFS(dir)),
			LocalPath: dir,
			Digest:    digest,
			Revision:  "6.15.0@" + digest,
		},
	)
	renderer := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
	input := RenderOptions{Sources: NewSources(st, nil)}
	_, receipt, err := renderer.Template(t.Context(), hr, nil, input)
	assert.NoError(t, err)
	assert.NoError(
		t,
		renderer.cache.RecordRender(
			t.Context(),
			cache.RenderAcceptance{
				Owner:   hr.Named(),
				Receipt: receipt,
				Sources: []manifest.SourceEvidence{},
				Records: emptyRenderInventory,
			},
		),
	)
	{
		_, complete := renderer.PreviousRender(t.Context(), hr.Clone(), nil, input)
		assert.Equal(t, complete, persistent)
	}
	for _, tc := range []struct {
		name   string
		change func(*manifest.HelmRelease)
	}{
		{"url", func(h *manifest.HelmRelease) { h.HelmReleaseSpec.Chart.Spec.URL += "/other" }},
		{"ref", func(h *manifest.HelmRelease) { h.HelmReleaseSpec.Chart.Spec.Reference.Tag = "next" }},
		{"selector", func(h *manifest.HelmRelease) {
			h.HelmReleaseSpec.Chart.Spec.LayerSelector = &sourcev1.OCILayerSelector{MediaType: helmregistry.ChartLayerMediaType, Operation: sourcev1.OCILayerExtract}
		}},
		{"metadata", func(h *manifest.HelmRelease) { h.HelmReleaseSpec.Chart.ObjectMeta.Labels["label"] = "two" }},
		{"interval", func(h *manifest.HelmRelease) { h.HelmReleaseSpec.Chart.Spec.Interval.Duration *= 2 }},
		{"namespace", func(h *manifest.HelmRelease) { h.Namespace = "other" }},
		{"kind", func(h *manifest.HelmRelease) {
			h.HelmReleaseSpec.Chart = &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{Chart: "podinfo", SourceRef: &helmv2.CrossNamespaceObjectReference{Kind: manifest.KindHelmRepository, Name: "repository"}}}
		}},
		{"chart_ref", func(h *manifest.HelmRelease) {
			h.HelmReleaseSpec.Chart = nil
			h.ChartRef = &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: hr.ChartSource().Name}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testPreviousRenderInlineOCITemplatePolicyCase(
				t,
				&testPreviousRenderInlineOCITemplatePolicyCaseInputs{
					hr:       &hr,
					renderer: &renderer,
					input:    &input,
					tc:       &tc,
				},
			)
		},
		)
	}
	for _, skipped := range []bool{false, true} {
		t.Run(fmt.Sprintf("unavailable_source_skipped=%t", skipped), func(t *testing.T) {
			t.Parallel()
			testPreviousRenderInlineOCITemplatePolicyCase2(
				t,
				&testPreviousRenderInlineOCITemplatePolicyCase2Inputs{
					hr:        &hr,
					generated: &generated.Objects,
					renderer:  &renderer,
					skipped:   &skipped,
				},
			)
		},
		)
	}
}

type testTemplateHistoryPolicyProjectionCaseInputs struct {
	renderer **Client
	frame    *renderFrame
	hr       **manifest.HelmRelease
	input    *RenderOptions
	tc       *struct {
		name     string
		patch    string
		complete bool
	}
}

func testTemplateHistoryPolicyProjectionCase(
	t *testing.T,
	testCaseInput *testTemplateHistoryPolicyProjectionCaseInputs,
) {
	t.Helper()

	changed := (*testCaseInput.hr).Clone()
	assert.NoError(t, json.Unmarshal([]byte(testCaseInput.tc.patch), &changed.HelmReleaseSpec))
	assert.FatalIf(
		t,
		manifest.Fingerprint((*testCaseInput.hr).HelmReleaseSpec) == manifest.Fingerprint(changed.HelmReleaseSpec),
		"%s",
		"fixture did not change a decoded declaration input",
	)
	prepared, err := (*testCaseInput.renderer).prepareTemplate(t.Context(), changed, nil, testCaseInput.input)
	assert.NoError(t, err)
	frame := testCaseInput.frame
	assert.Equal(
		t,
		prepared.key == frame.Key && frame.Inputs.Equal(&prepared.binding, equalTemplatePolicy),
		testCaseInput.tc.complete,
	)
	previous, complete := (*testCaseInput.renderer).PreviousRender(t.Context(), changed, nil, (*testCaseInput.input))
	assert.Equal(t, complete, false)
	assert.Equal(t, previous == nil, true)
}

type testTemplateHistoryPolicyProjectionCase2Inputs struct {
	renderer **Client
	hr       **manifest.HelmRelease
	input    *RenderOptions
	tc       *struct {
		name   string
		change func(*manifest.HelmRelease,
			*RenderOptions)
	}
}

func testTemplateHistoryPolicyProjectionCase2(
	t *testing.T,
	testCaseInput *testTemplateHistoryPolicyProjectionCase2Inputs,
) {
	t.Helper()

	changed, options := (*testCaseInput.hr).Clone(), (*testCaseInput.input)
	testCaseInput.tc.change(changed, &options)
	{
		_, complete := (*testCaseInput.renderer).PreviousRender(
			t.Context(),
			changed,
			changed.Values,
			options,
		)
		assert.FatalIf(t, complete, "%s", "changed prepared input borrowed accepted history")
	}
}

type testTemplateHistoryPolicyProjectionMetadataAcceptanceWritesNothingInputs struct {
	hr      **manifest.HelmRelease
	input   *RenderOptions
	records *map[manifest.NamedResource]manifest.DiscoveryRecord
}

func testTemplateHistoryPolicyProjectionMetadataAcceptanceWritesNothing(
	t *testing.T,
	testCaseInput *testTemplateHistoryPolicyProjectionMetadataAcceptanceWritesNothingInputs,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	directory := t.TempDir()
	renderer := NewClient(cachetest.New(t, directory, cache.New), nil)
	hr := *testCaseInput.hr
	input := RenderOptions{Sources: testCaseInput.input.Sources}
	_, first, err := renderer.Template(t.Context(), hr, nil, input)
	assert.NoError(t, err)
	acceptance := cache.RenderAcceptance{
		Owner:   hr.Named(),
		Receipt: first,
		Sources: []manifest.SourceEvidence{},
		Records: maps.All(*testCaseInput.records),
	}
	assert.NoError(t, renderer.cache.RecordRender(t.Context(), acceptance))
	changed := hr.Clone()
	assert.NoError(
		t,
		json.Unmarshal([]byte(`{"commonMetadata":{"labels":{"rev":"changed"}}}`), &changed.HelmReleaseSpec),
	)
	_, next, err := renderer.Template(t.Context(), changed, nil, input)
	assert.NoError(t, err)
	before, current := first.Value().(renderFrame), next.Value().(renderFrame)
	assert.Equal(t, current.Key, before.Key)
	assert.Diff(t, current.Output, before.Output)
	assert.Equal(t, next.Equal(first), false)
	_, complete := renderer.PreviousRender(t.Context(), changed, nil, input)
	assert.Equal(t, complete, false)
	acceptance.Receipt = next
	assert.NoError(t, renderer.cache.RecordRender(t.Context(), acceptance))
	_, complete = renderer.PreviousRender(t.Context(), changed, nil, input)
	assert.Equal(t, complete, persistent)
	assert.NoError(t, renderer.cache.Close())
	renderer = NewClient(cachetest.New(t, directory, cache.New), nil)
	indexPath := filepath.Join(directory, "oci", "index.json")
	index, err := os.ReadFile(indexPath)
	assert.NoError(t, err)
	assert.NoError(t, renderer.cache.RecordRender(t.Context(), acceptance))
	assert.NoError(t, renderer.cache.Close())
	after, err := os.ReadFile(indexPath)
	assert.NoError(t, err)
	assert.Equal(t, bytes.Equal(index, after), true)
}

type testPreviousRenderInlineOCITemplatePolicyCaseInputs struct {
	hr       **manifest.HelmRelease
	renderer **Client
	input    *RenderOptions
	tc       *struct {
		name   string
		change func(*manifest.HelmRelease)
	}
}

func testPreviousRenderInlineOCITemplatePolicyCase(
	t *testing.T,
	testCaseInput *testPreviousRenderInlineOCITemplatePolicyCaseInputs,
) {
	t.Helper()

	changed := (*testCaseInput.hr).Clone()
	testCaseInput.tc.change(changed)
	{
		_, complete := (*testCaseInput.renderer).PreviousRender(
			t.Context(),
			changed,
			nil,
			(*testCaseInput.input),
		)
		assert.FatalIf(t, complete, "%s", "changed inline declaration borrowed accepted history")
	}
}

type testPreviousRenderInlineOCITemplatePolicyCase2Inputs struct {
	hr        **manifest.HelmRelease
	generated *[]manifest.BaseManifest
	renderer  **Client
	skipped   *bool
}

func testPreviousRenderInlineOCITemplatePolicyCase2(
	t *testing.T,
	testCaseInput *testPreviousRenderInlineOCITemplatePolicyCase2Inputs,
) {
	t.Helper()

	unavailable := store.New()
	unavailable.AddObject((*testCaseInput.generated)[0])
	info := store.StatusInfo{Status: store.StatusFailed, Message: "acquisition failed"}
	if *testCaseInput.skipped {
		info = store.StatusInfo{
			Status:  store.StatusReady,
			Reason:  store.ReasonSkipped,
			Message: "source unavailable",
		}
	}
	unavailable.UpdateStatus((*testCaseInput.hr).ChartSource(), info)
	unavailable.SetArtifact(
		(*testCaseInput.hr).ChartSource(),
		&store.SourceArtifact{Kind: manifest.KindOCIRepository, Key: "unavailable"},
	)
	{
		_, complete := (*testCaseInput.renderer).PreviousRender(
			t.Context(), (*testCaseInput.hr), nil,
			RenderOptions{Sources: NewSources(unavailable, nil)},
		)
		assert.FatalIf(t, complete, "%s", "unavailable acquisition supplied accepted history")
	}
}
