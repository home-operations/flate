package helmrelease

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/home-operations/flate/internal/engine/schedule"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestController_ProducerBackedValuesFrom(t *testing.T) {
	t.Parallel()
	for _, allowed := range []bool{false, true} {
		t.Run(fmt.Sprintf("allowed=%t", allowed), func(t *testing.T) {
			t.Parallel()
			testControllerProducerBackedValuesFrom(t, allowed)
		})
	}
}

func testControllerProducerBackedValuesFrom(t *testing.T, allowed bool) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/values.yaml", manifesttest.YAML(map[string]string{"required": "valid"}))
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/configmap.yaml",
		manifesttest.YAML(
			manifesttest.ConfigMap(
				"",
				"{{ .Release.Name }}-cm",
				map[string]string{
					"required": "{{ required \"missing required value\" .Values.required }}",
					"kept":     "{{ .Values.kept }}",
					"fallback": "{{ .Values.missing | default \"fallback\" }}",
				},
			),
		),
	)

	var kinds []string
	if allowed {
		kinds = []string{manifest.KindSecret}
	}
	c, st := newTestControllerWithOptions(t, &base.Options{Missing: depwait.NewMissingPolicy(kinds)})
	src := &manifest.GitRepository{Name: "charts", Namespace: "flux-system"}
	st.AddObject(src)
	st.SetArtifact(src.Named(), &store.SourceArtifact{
		Kind: manifest.KindGitRepository, URL: "file://" + dir, FS: os.DirFS(dir), LocalPath: dir,
	})
	st.UpdateStatus(src.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	st.AddObject(&manifest.ConfigMap{
		Name: "present-values", Namespace: "default",
		Data: map[string]any{"values.yaml": manifesttest.YAML(map[string]string{"kept": "kept-value"})},
	})
	publishRawFixture(t, c, &manifest.RawObject{
		Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1",
		Name: "app-creds", Namespace: "default",
		Spec: map[string]any{
			"target":   map[string]any{"name": "app-values"},
			"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "input"}}},
		},
	})
	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "charts",
			},
		},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "mychart",
					Version: "",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       manifest.KindGitRepository,
						Name:       "charts",
						Namespace:  "flux-system",
						APIVersion: manifest.SourceDomain + "/v1",
					},
				},
			},
			Interval: metav1Duration(time.Hour),
			ValuesFrom: []manifest.ValuesReference{
				{Kind: manifest.KindConfigMap, Name: "present-values"},
				{Kind: manifest.KindSecret, Name: "app-values"},
			},
		},
	}
	st.AddObject(hr)

	st.UpdateStatus(testutil.KustomizationID("default", "producer-root"), store.StatusInfo{Status: store.StatusReady})
	info := reconcileFixture(t, c, hr.Named())
	assert.FatalIf(
		t,
		info.Status != store.StatusReady || info.Outcome() == store.OutcomeSkipped,
		"status = %+v, want StatusReady (producer-backed ref omitted, not skipped/failed)",
		info,
	)
	const warning = `valuesFrom Secret/default/app-values omitted from offline render: cannot read key "values.yaml" offline because the input is produced in the cluster with unknown data; supply a readable document`
	assert.Diff(t, st.Warnings(), []manifest.Warning{{
		Resource: hr.Named(),
		Subject:  manifest.DiagnosticFor(hr.Named(), hr),
		Category: manifest.WarnOmittedValues,
		Message:  warning,
		Count:    1,
	}})
	art, ok := st.GetArtifact(hr.Named(), store.ArtifactContent).(*store.Emission)
	assert.FatalIf(t, !ok, "%v", "HelmRelease artifact was not written")
	{
		got := renderedConfigMapValue(testutil.DocumentMaps(art.Manifests), "kept")
		assert.FatalIf(t, got != "kept-value", "rendered kept = %q, want kept-value", got)
	}
	{
		got := renderedConfigMapValue(testutil.DocumentMaps(art.Manifests), "fallback")
		assert.FatalIf(t, got != "fallback", "rendered fallback = %q, want fallback", got)
	}
	invalid := hr.Clone()
	invalid.Name = "invalid"
	invalid.Values = map[string]any{"required": ""}
	st.AddObject(invalid)
	info = reconcileFixture(t, c, invalid.Named())
	assert.FatalIf(
		t,
		info.Outcome() != store.OutcomeSkipped || !strings.HasPrefix(info.Message, "cannot render offline") ||
			!strings.Contains(info.Message, "missing required value"),
		"unreadable reference did not skip the failed render: %+v",
		info,
	)
	assert.Diff(t, st.Warnings(), []manifest.Warning{
		{
			Resource: hr.Named(), Subject: manifest.DiagnosticFor(hr.Named(), hr),
			Category: manifest.WarnOmittedValues, Message: warning, Count: 1,
		},
		{
			Resource: invalid.Named(), Subject: manifest.DiagnosticFor(invalid.Named(), invalid),
			Category: manifest.WarnOmittedValues, Message: warning, Count: 1,
		},
	})
}

func TestController_MissingValuesFromNoProducerFailsWithoutFlag(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}-cm", nil)))

	c, st := newTestControllerWithOptions(t, &base.Options{})
	src := &manifest.GitRepository{Name: "charts", Namespace: "flux-system"}
	st.AddObject(src)
	st.SetArtifact(src.Named(), &store.SourceArtifact{
		Kind: manifest.KindGitRepository, URL: "file://" + dir, FS: os.DirFS(dir), LocalPath: dir,
	})
	st.UpdateStatus(src.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})
	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "charts",
			},
		},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "mychart",
					Version: "",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       manifest.KindGitRepository,
						Name:       "charts",
						Namespace:  "flux-system",
						APIVersion: manifest.SourceDomain + "/v1",
					},
				},
			},
			Interval:   metav1Duration(time.Hour),
			ValuesFrom: []manifest.ValuesReference{{Kind: manifest.KindSecret, Name: "no-producer"}},
		},
	}
	st.AddObject(hr)

	info := reconcileFixture(t, c, hr.Named())
	assert.FatalIf(
		t,
		info.Status == store.StatusReady,
		"status = %+v, want failure (missing no-producer Secret must not be silently omitted)",
		info,
	)
}

// TestController_HelmChartSourceResolvedViaResolver locks the iter-16
// contract: the HR controller no longer maintains a chartSources
// push-registry; HelmChartSource lookups go through
// helm.Client.Resolver().HelmChart against the canonical Store. After
// AddObject lands a HelmChartSource the resolver MUST surface it
// immediately — that's what helm.Prepare relies on at reconcile time.
func TestController_HelmChartSourceResolvedViaResolver(t *testing.T) {
	t.Parallel()
	c, st := newTestController(t, nil)
	src := &manifest.HelmChartSource{
		Name: "podinfo", Namespace: "flux-system",
		Chart:     "podinfo",
		Version:   "6.3.2",
		SourceRef: sourcev1.LocalHelmChartSourceReference{Name: "podinfo", Kind: manifest.KindHelmRepository},
	}
	st.AddObject(src)

	resolver := helm.NewSources(c.Store, nil)
	got := resolver.Declaration(src.Named()).(*manifest.HelmChartSource)
	if got == nil {
		t.Fatalf("resolver.HelmChart(%q, %q) returned nil; expected the just-added source", src.Namespace, src.Name)
	}
	assert.ErrorIf(t, got.Chart != "podinfo", "resolver returned wrong source: %+v", got)
}

// TestHelmReleaseFingerprint_StableAcrossLabelStamping locks the
// dedup contract: an HR re-AddObject'd with kustomize ownership
// labels (the typical pattern when the parent KS emits a
// re-stamped copy) must produce the same fingerprint as the file-
// loaded original — otherwise the dedup short-circuit can't fire
// and helm.Template runs twice for one logical release.
func TestHelmReleaseFingerprint_StableAcrossLabelStamping(t *testing.T) {
	t.Parallel()
	baseRef := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "podinfo",
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindHelmRepository,
				Namespace: "flux-system",
				Name:      "podinfo",
			},
		},
		Values: map[string]any{"replicas": 2},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "podinfo",
					Version: "",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       manifest.KindHelmRepository,
						Name:       "podinfo",
						Namespace:  "flux-system",
						APIVersion: manifest.SourceDomain + "/v1",
					},
				},
			},
			Interval: metav1Duration(time.Hour),
		},
	}
	stamped := baseRef.Clone()
	stamped.Labels = map[string]string{
		"kustomize.toolkit.fluxcd.io/name":      "parent-ks",
		"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
	}
	stamped.Annotations = map[string]string{"reconcile.fluxcd.io/requestedAt": "now"}

	{
		got, want := replayKey(stamped.Content(nil, nil)), replayKey(baseRef.Content(nil, nil))
		assert.ErrorIf(
			t,
			got != want,
			"fingerprint changed under label/annotation stamping; got %q want %q",
			got,
			want,
		)
	}
}

// TestHelmReleaseFingerprint_DifferentOnSpecChange flips the
// invariant: if patches mutate spec (tholinka's cluster KS pattern
// — driftDetection, install.crds, upgrade.* injected via
// kustomize), the fingerprint MUST differ so the controller
// renders the canonical post-patch values.
func TestHelmReleaseFingerprint_DifferentOnSpecChange(t *testing.T) {
	t.Parallel()
	baseRef := &manifest.HelmRelease{
		Name: "demo", Namespace: "default",
		Interval: metav1Duration(time.Hour),
		Chart:    manifest.HelmChart{Name: "podinfo"},
	}
	for _, tc := range []struct {
		name   string
		change func(*manifest.HelmRelease)
	}{
		{"drift detection", func(h *manifest.HelmRelease) {
			h.DriftDetection = &helmv2.DriftDetection{Mode: helmv2.DriftDetectionEnabled}
		}},
		{"install crds", func(h *manifest.HelmRelease) { h.Install = &helmv2.Install{CRDs: helmv2.Skip} }},
		{"upgrade crds", func(h *manifest.HelmRelease) { h.Upgrade = &helmv2.Upgrade{CRDs: helmv2.Skip} }},
		{"install openapi", func(h *manifest.HelmRelease) { h.Install = &helmv2.Install{DisableOpenAPIValidation: true} }},
		{"upgrade openapi", func(h *manifest.HelmRelease) { h.Upgrade = &helmv2.Upgrade{DisableOpenAPIValidation: true} }},
		{"target namespace", func(h *manifest.HelmRelease) { h.TargetNamespace = "apps" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			patched := baseRef.Clone()
			tc.change(patched)
			{
				got := replayKey(baseRef.Content(nil, nil))
				assert.ErrorIf(
					t,
					got == replayKey(patched.Content(nil, nil)),
					"fingerprint should differ when spec mutates; both = %q",
					got,
				)
			}
		})
	}
}

func TestHelmReleaseFingerprint_SourceIdentity(t *testing.T) {
	t.Parallel()
	hr := &manifest.HelmRelease{Name: "demo", Namespace: "apps"}
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	art := &store.SourceArtifact{Digest: digest, Revision: "6.15.0@" + digest, LocalPath: "/chart"}
	fp := replayKey(hr.Content(struct{ Digest, Revision string }{art.Digest, art.Revision}, nil))
	for _, tc := range []struct {
		name     string
		edit     func(*store.SourceArtifact)
		wantSame bool
	}{
		{"digest", func(a *store.SourceArtifact) { a.Digest = digest[:len(digest)-1] + "9" }, false},
		{"revision", func(a *store.SourceArtifact) { a.Revision = "invalid" }, false},
		{"local path", func(a *store.SourceArtifact) { a.LocalPath = "/other" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			changed := *art
			tc.edit(&changed)
			{
				same := replayKey(
					hr.Content(struct{ Digest, Revision string }{changed.Digest, changed.Revision}, nil),
				) == fp
				assert.FatalIf(t, same != tc.wantSame, "fingerprint unchanged = %v, want %v", same, tc.wantSame)
			}
		})
	}
}

func metav1Duration(d time.Duration) metav1.Duration { return metav1.Duration{Duration: d} }

func renderedConfigMapValue(docs []map[string]any, key string) string {
	for _, doc := range docs {
		if manifest.DocKind(doc) != manifest.KindConfigMap {
			continue
		}
		data, _ := doc["data"].(map[string]any)
		value, _ := data[key].(string)
		if value != "" {
			return value
		}
	}
	return ""
}

func TestController_AlreadyReady_NoTransientPending(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/templates/configmap.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", "{{ .Release.Name }}-cm", map[string]string{"k": "v"})))

	c, st := newTestController(t, nil)
	src := &manifest.GitRepository{Name: "charts", Namespace: "flux-system"}
	st.AddObject(src)
	st.SetArtifact(src.Named(), &store.SourceArtifact{
		Kind: manifest.KindGitRepository, URL: "file://" + dir, FS: os.DirFS(dir), LocalPath: dir,
	})
	st.UpdateStatus(src.Named(), store.StatusInfo{Status: store.StatusReady, Reason: "", Message: ""})

	hr := &manifest.HelmRelease{
		Name:      "demo",
		Namespace: "default",
		Chart: manifest.HelmChart{
			Name: "mychart",
			Source: manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindGitRepository,
				Namespace: "flux-system",
				Name:      "charts",
			},
		},
		HelmReleaseSpec: helmv2.HelmReleaseSpec{
			Chart: &helmv2.HelmChartTemplate{
				Spec: helmv2.HelmChartTemplateSpec{
					Chart:   "mychart",
					Version: "",
					SourceRef: &helmv2.CrossNamespaceObjectReference{
						Kind:       manifest.KindGitRepository,
						Name:       "charts",
						Namespace:  "flux-system",
						APIVersion: manifest.SourceDomain + "/v1",
					},
				},
			},
			Interval: metav1Duration(time.Hour),
		},
	}
	st.AddObject(hr)
	{
		info := reconcileFixture(t, c, hr.Named())
		assert.FatalIf(t, info.Status != store.StatusReady, "status = %+v, want StatusReady", info)
	}

	var mu sync.Mutex
	var sawPending bool
	st.AddListener(store.EventStatusUpdated, func(id manifest.NamedResource, payload any) {
		if id != hr.Named() {
			return
		}
		if info, ok := payload.(store.StatusInfo); ok && info.Status == store.StatusPending {
			mu.Lock()
			sawPending = true
			mu.Unlock()
		}
	}, false)

	// Re-emit with stamped ownership labels: HR retains labels so the re-read
	// body re-runs, but the label-insensitive fingerprint matches → dedup-skip
	// no-op. The second ReconcileNode drives that no-op re-run synchronously.
	stamped := hr.Clone()
	stamped.Labels = map[string]string{
		"kustomize.toolkit.fluxcd.io/name":      "parent",
		"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
	}
	st.AddObject(stamped)
	c.ReconcileNode(context.Background(), hr.Named(), 0, schedule.Result{})

	mu.Lock()
	pending := sawPending
	mu.Unlock()
	assert.ErrorIf(
		t,
		pending,
		"%v",
		"no-op re-reconcile of an already-Ready HelmRelease transiently downgraded it to Pending (the quiescence-race window)",
	)
	{
		info, _ := st.GetStatus(hr.Named())
		assert.ErrorIf(t, info.Status != store.StatusReady, "HR not Ready after no-op re-run: %+v", info)
	}
}

func TestController_ChartAndValuesPrerequisites(t *testing.T) {
	t.Parallel()
	t.Run("source identity", func(t *testing.T) {
		t.Parallel()
		c, st := newTestController(t, nil)
		chart := &manifest.HelmChartSource{
			Name:      "chart",
			Namespace: "apps",
			SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: manifest.KindHelmRepository, Name: "repository"},
		}
		st.AddObject(chart)
		st.SetArtifact(chart.Named(), &store.SourceArtifact{FS: fstest.MapFS{}})
		st.UpdateStatus(chart.Named(), store.StatusInfo{Status: store.StatusReady})
		for _, apiVersion := range []string{manifest.SourceDomain + "/v1", "v1", "example.test/v1"} {
			release := &manifest.HelmRelease{
				Name:      "release",
				Namespace: "apps",
				ChartRef: &helmv2.CrossNamespaceSourceReference{
					Kind:       manifest.KindHelmChart,
					Name:       chart.Name,
					APIVersion: apiVersion,
				},
			}
			err := c.newExecution(release.Named()).requireChartForTest(t.Context(), release, manifest.DrainForce)
			if apiVersion == manifest.SourceDomain+"/v1" {
				assert.NoError(t, err)
			} else {
				assert.FatalIf(t, err == nil, "%v", "foreign source borrowed acquisition")
			}
		}
	})

	c, st := newTestController(t, nil)
	hr := &manifest.HelmRelease{
		Name:      "app",
		Namespace: "apps",
		ChartRef:  &helmv2.CrossNamespaceSourceReference{Kind: manifest.KindOCIRepository, Name: "chart"},
	}
	st.AddObject(&manifest.OCIRepository{Name: "chart", Namespace: "apps"})
	id := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindOCIRepository,
		Name:      "chart",
		Namespace: "apps",
	}
	st.UpdateStatus(id, store.StatusInfo{Status: store.StatusReady, Reason: "", Message: "released"})
	st.SetArtifact(id, &store.SourceArtifact{Key: "pin"})
	{
		blocked, ok := errors.AsType[*depwait.BlockedError](
			c.newExecution(hr.Named()).requireChartForTest(t.Context(), hr, manifest.DrainNone),
		)
		assert.FatalIf(t, !ok || len(blocked.Deps) != 1 ||
			blocked.Deps[0] != id, "released source did not block on acquisition: %v", blocked)
	}
	{
		err := c.newExecution(hr.Named()).
			requireChartForTest(t.Context(), hr, manifest.DrainForce)
		assert.FatalIf(t, !errors.Is(
			err,
			manifest.ErrObjectNotFound,
		), "released source at fixpoint: %v", err)
	}
	st.UpdateStatus(
		id,
		store.StatusInfo{Status: store.StatusReady, Reason: store.ReasonSkipped, Message: "missing credentials"},
	)
	assert.Equal(
		t,
		errors.Is(
			c.newExecution(hr.Named()).requireChartForTest(t.Context(), hr, manifest.DrainNone),
			manifest.ErrSourceSkipped,
		),
		true,
	)
	st.SetArtifact(id, &store.SourceArtifact{Key: "pin", FS: fstest.MapFS{}})
	st.UpdateStatus(id, store.StatusInfo{Status: store.StatusReady, Reason: "", Message: "reacquired"})
	assert.Equal(t, c.newExecution(hr.Named()).requireChartForTest(t.Context(), hr, manifest.DrainNone), nil)
	st.UpdateStatus(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Name:      "chart",
			Namespace: "apps",
		},
		store.StatusInfo{Status: store.StatusPending, Reason: "", Message: "fetching"},
	)
	_, blocked := errors.AsType[*depwait.BlockedError](
		c.newExecution(hr.Named()).requireChartForTest(t.Context(), hr, manifest.DrainNone),
	)
	assert.Equal(t, blocked, true)
	hr.ChartRef.Kind = manifest.KindHelmChart
	hr.ValuesFrom = []manifest.ValuesReference{
		{Kind: manifest.KindConfigMap, Name: "optional", Optional: true},
		{Kind: manifest.KindSecret, Name: "required"},
	}
	st.AddObject(hr.Clone())
	err := c.newExecution(hr.Named()).reconcile(t.Context(), hr, manifest.DrainNone)
	blockedChart, ok := errors.AsType[*depwait.BlockedError](err)
	assert.FatalIf(t, !ok, "pre-render gate=%v", err)
	assert.Diff(
		t,
		blockedChart.Deps,
		[]manifest.NamedResource{
			{Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "chart"},
		},
	)
	st.AddObject(
		&manifest.HelmChartSource{
			Name:      "chart",
			Namespace: "apps",
			SourceRef: sourcev1.LocalHelmChartSourceReference{Kind: manifest.KindHelmRepository, Name: "repository"},
		},
	)
	st.UpdateStatus(
		manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindHelmChart,
			Name:      "chart",
			Namespace: "apps",
		},
		store.StatusInfo{Status: store.StatusReady},
	)
	err = c.newExecution(hr.Named()).reconcile(t.Context(), hr, manifest.DrainNone)
	blockedValues, ok := errors.AsType[*depwait.BlockedError](err)
	assert.FatalIf(t, !ok, "values gate=%v", err)
	assert.Diff(
		t,
		blockedValues.Deps,
		[]manifest.NamedResource{{Kind: manifest.KindSecret, Namespace: "apps", Name: "required"}},
	)
}

func replayKey(content any) string {
	c := base.New(store.New(), nil)
	fingerprintDedupResult1, fingerprintDedupResult1Err := controllertest.NewExecution(c, manifest.NamedResource{}).
		FingerprintDedup(context.TODO(), manifest.NamedResource{}, content, &store.Emission{})
	fp, _, _ := fingerprintDedupResult1.Fingerprint, fingerprintDedupResult1.Reused, fingerprintDedupResult1Err
	return fp
}

func TestRawProducerIndex_StoreListener(t *testing.T) {
	t.Parallel()

	c, st := newTestControllerWithOptions(t, &base.Options{})
	target := manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "default", Name: "app-values"}
	{
		got := st.Productions(target, nil)
		assert.FatalIf(t, len(got) != 0, "empty store reported productions: %v", got)
	}
	producer := &manifest.RawObject{
		Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1",
		Name: "app-creds", Namespace: "default",
		Spec: map[string]any{"target": map[string]any{"name": target.Name}},
	}
	publishRawFixture(t, c, producer)
	if got := st.Productions(target, nil); len(got) != 1 || got[0].Declaration != producer.Named() {
		t.Fatalf("productions = %v, want declaration %v", got, producer.Named())
	}
}

func (c *execution) requireChartForTest(
	ctx context.Context,
	hr *manifest.HelmRelease,
	level manifest.DrainLevel,
) error {
	c.Store.AddObject(hr)
	_, err := c.run.RequireRefresh(ctx, hr, manifest.GateArtifacts, level)
	return err
}

func TestGeneratedObjects_RequiresCapturedInput(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"replacement", "absent", "suspended"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			c, st := newTestController(t, nil)
			input := &manifest.HelmRelease{
				Name:      "input",
				Namespace: "apps",
				Chart: manifest.HelmChart{
					Name: "chart",
					Source: manifest.NamedResource{
						Group: manifest.SourceDomain,
						Kind:  manifest.KindHelmRepository,
						Name:  "absent",
					},
				},
				HelmReleaseSpec: helmv2.HelmReleaseSpec{
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart:   "chart",
							Version: "",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind:       manifest.KindHelmRepository,
								Name:       "absent",
								Namespace:  "",
								APIVersion: manifest.SourceDomain + "/v1",
							},
						},
					},
				},
			}
			st.AddObject(input)
			run := c.newExecution(input.Named())
			run.run.Reads.GetDeclaration(input.Named())
			attempt := captureEmission(st, input.Named(), &store.Emission{})
			defer attempt.Finish()
			replacement := input.Clone()
			replacement.Chart.Name, replacement.Suspend = "replacement", state == "suspended"
			if state == "absent" {
				st.DeleteObject(input.Named())
			} else {
				st.AddObject(replacement)
			}
			var entered bool
			run.run.Dispatch(
				t.Context(),
				manifest.DrainNone,
				struct{}{},
				func(_ struct{}, _ context.Context, _ *manifest.HelmRelease, _ manifest.DrainLevel) error {
					entered = true
					return nil
				},
			)
			if entered || run.run.Valid() || st.GetArtifact(input.Named(), store.ArtifactContent) != nil {
				t.Fatalf("stale synthesis reached body: entered=%t valid=%t", entered, run.run.Valid())
			}
		})
	}
}
