package render_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/pkg/manifest"
	"github.com/home-operations/flate/pkg/orchestrator"
)

const clusterURL = "https://fixture.invalid/sdk"

//nolint:paralleltest // RenderTrees sets the process-wide egress policy.
func TestRun_SelectOwnedSides(t *testing.T) {
	before, after := checkout(t, "base"), checkout(t, "head")
	supplied, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&corev1.ConfigMap{
		APIVersion: corev1.SchemeGroupVersion.String(),
		Kind:       manifest.KindConfigMap,
		Name:       "unused",
		Namespace:  "apps",
		Data:       map[string]string{"key": "value"},
	})
	if err != nil {
		t.Fatal(err)
	}
	trees := []orchestrator.Tree{
		{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeBase},
			RepoRoot: before,
			Path:     before,
			SelfURLs: []string{clusterURL},
		},
		{
			ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			RepoRoot: after,
			Path:     after,
			SelfURLs: []string{clusterURL},
		},
	}
	roots := []manifest.NamedResource{
		{
			Group:     manifest.FluxKustomizeDomain,
			Kind:      manifest.KindKustomization,
			Namespace: "flux-system",
			Name:      "cluster-apps",
		},
	}
	for _, headOnly := range []bool{false, true} {
		//nolint:paralleltest // RenderTrees sets the process-wide egress policy.
		t.Run(fmt.Sprintf("head_only=%t", headOnly), func(t *testing.T) {
			var callbacks atomic.Int32
			cfg := orchestrator.Config{
				RecordWork: true,
				Selection: orchestrator.SelectionRequest{
					Roots:   roots,
					Changed: false,
					Labels:  map[string]string{"fixture": "selected"},
				},
				HelmOptions: orchestrator.HelmOptions{
					DisableChartDigestTracking: true,
					SkipCRDs:                   false,
					SkipTests:                  true,
					SkipKinds:                  []string{},
					KubeVersion:                "1.32.0",
					APIVersions:                "v1",
					EnableDNS:                  false,
				},
				AllowMissingKinds: []string{"CustomResourceDefinition"},
				Supply: []orchestrator.SuppliedDocument{
					{Doc: supplied, InputPath: "supplied.yaml", Ordinal: 0},
				},
				StrictSubstitutions: true,
				RestrictEgress:      false,
				RegistryConfig:      "",
				CacheDir:            t.TempDir(),
				StatusListener: func(_ manifest.TreeID, _ manifest.DiagnosticIdentity, info orchestrator.StatusInfo) {
					if info.Status == orchestrator.StatusReady && info.Outcome == orchestrator.OutcomePassed {
						callbacks.Add(1)
					}
				},
				Concurrency: 2,
				HeadOnly:    headOnly,
				SourceRetry: orchestrator.RetryConfig{
					Attempts: 1,
					MinWait:  time.Millisecond,
					MaxWait:  time.Second,
					Jitter:   0,
				},
				GitDepth: 1,
			}
			run, err := orchestrator.RenderTrees(t.Context(), trees, cfg)
			if run == nil || err == nil {
				t.Fatalf("expected partial run: %v", err)
			}
			t.Cleanup(func() {
				if err := run.Close(); err != nil {
					t.Error(err)
				}
			})
			inspectOwnedResults(t, run, &cfg, callbacks.Load())
		})
	}
}

func inspectOwnedResults(t *testing.T, run *orchestrator.Run, cfg *orchestrator.Config, callbacks int32) {
	t.Helper()
	if len(run.Results) != 6 {
		t.Fatalf("results = %d", len(run.Results))
	}
	if callbacks == 0 {
		t.Fatal("missing status callbacks")
	}
	if !slices.IsSortedFunc(run.Results, func(a, b orchestrator.Rendered) int { return a.ID.Compare(b.ID) }) {
		t.Fatal("unordered results")
	}
	for _, cluster := range []string{"main", "test", "utility"} {
		inspectCluster(t, run, cfg, cluster)
	}
	original := run.Results[1].ID
	run.Results = []orchestrator.Rendered{{ID: manifest.TreeID{Cluster: "fake", Side: manifest.TreeHead}}}
	if _, projection := run.Select([]manifest.TreeID{original}, cfg.Selection.Roots, nil); projection.Selected != nil {
		t.Fatal(projection.Selected)
	}
	run.Results = nil
	if err := run.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run.Close(); err != nil {
		t.Fatal(err)
	}
}

func inspectCluster(t *testing.T, run *orchestrator.Run, cfg *orchestrator.Config, cluster string) {
	t.Helper()
	ids := []manifest.TreeID{
		{Cluster: manifest.ClusterID("kubernetes/clusters/" + cluster), Side: manifest.TreeBase},
		{Cluster: manifest.ClusterID("kubernetes/clusters/" + cluster), Side: manifest.TreeHead},
	}
	selected, projection := run.Select(ids, cfg.Selection.Roots, cfg.Selection.Labels)
	if len(selected) != 2 {
		t.Fatalf("%s: %v", cluster, projection)
	}
	if cluster == "test" {
		if projection.Selected == nil {
			t.Fatal("selected neighbor failure lost")
		}
	} else if !cfg.HeadOnly && projection.Selected != nil {
		t.Fatalf("neighbor failure leaked into %s: %v", cluster, projection.Selected)
	}
	for side, id := range ids {
		inspectSide(t, run, id, cfg.HeadOnly && side == 0)
		inspectSelection(t, selected[side])
	}
	if !cfg.HeadOnly && cluster != "test" {
		if value(t, selected[1].Manifests) != cluster+"-head" {
			t.Fatal("head output order lost")
		}
		if cluster == "main" && value(t, selected[0].Manifests) != cluster+"-base" {
			t.Fatal("base output order lost")
		}
	}
	head, projection := run.Select(ids[1:], cfg.Selection.Roots, nil)
	if len(head) != 1 {
		t.Fatal("head-only projection lost")
	}
	if cluster != "test" && projection.Selected != nil {
		t.Fatalf("head-only neighbor failure: %v", projection.Selected)
	}
}

func inspectSide(t *testing.T, run *orchestrator.Run, id manifest.TreeID, skipped bool) {
	t.Helper()
	index := slices.IndexFunc(run.Results, func(r orchestrator.Rendered) bool { return r.ID == id })
	if index < 0 {
		t.Fatalf("missing owned side: %v", id)
	}
	rendered := run.Results[index]
	absent := id.Cluster == "kubernetes/clusters/utility" && id.Side == manifest.TreeBase
	if rendered.Absent != absent || rendered.Complete == (absent || skipped) {
		t.Fatalf("wrong completeness: %+v", rendered)
	}
	if absent && (len(rendered.Result.Manifests) != 0 || rendered.Err != nil) {
		t.Fatal("absent side has output")
	}
	inspectResult(t, rendered.Result)
}

//nolint:paralleltest,tparallel // RenderTrees sets the process-wide egress policy before independent selectors run.
func TestRun_SelectInvalidIdentities(t *testing.T) {
	root := checkout(t, "healthy")
	run, err := orchestrator.RenderTrees(
		t.Context(),
		[]orchestrator.Tree{
			{
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				RepoRoot: root,
				SelfURLs: []string{clusterURL},
			},
		},
		orchestrator.Config{Concurrency: 2},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := run.Close(); err != nil {
			t.Error(err)
		}
	})
	base, head := run.Results[0].ID, run.Results[0].ID
	base.Side = manifest.TreeBase
	other := run.Results[1].ID
	for _, tc := range []struct {
		name string
		ids  []manifest.TreeID
	}{
		{"empty", nil},
		{"duplicate", []manifest.TreeID{head, head}},
		{"unknown", []manifest.TreeID{{Cluster: "missing", Side: manifest.TreeHead}}},
		{"cross_cluster", []manifest.TreeID{base, other}},
		{"reversed", []manifest.TreeID{head, base}},
		{"base_only", []manifest.TreeID{base}},
		{"oversized", []manifest.TreeID{base, head, other}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			selected, projection := run.Select(
				tc.ids,
				[]manifest.NamedResource{{Kind: manifest.KindKustomization}},
				nil,
			)
			if selected != nil || !errors.Is(projection.Selected, manifest.ErrInput) {
				t.Fatalf("identity validation: %v", projection)
			}
		})
	}
}

//nolint:paralleltest // RenderTrees sets the process-wide egress policy.
func TestRun_ValidationAndSharedError(t *testing.T) {
	bad := orchestrator.Tree{ID: manifest.TreeID{Cluster: "a", Side: manifest.TreeHead}}
	if run, err := orchestrator.RenderTrees(
		t.Context(),
		[]orchestrator.Tree{bad, bad},
		orchestrator.Config{Concurrency: 2},
	); run != nil ||
		!errors.Is(err, manifest.ErrInput) {
		t.Fatalf("validation returned %v, %v", run, err)
	}
	root := checkout(t, "healthy")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run, err := orchestrator.RenderTrees(
		ctx,
		[]orchestrator.Tree{
			{
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
				RepoRoot: root,
				SelfURLs: []string{clusterURL},
			},
		},
		orchestrator.Config{
			Concurrency:    2,
			StatusListener: func(_ manifest.TreeID, _ manifest.DiagnosticIdentity, _ orchestrator.StatusInfo) { cancel() },
		},
	)
	if run == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled partial run: %v", err)
	}
	t.Cleanup(func() {
		if err := run.Close(); err != nil {
			t.Error(err)
		}
	})
	if len(run.Results) != 3 {
		t.Fatalf("cancellation lost owned identities: %v", run.Results)
	}
	for _, result := range run.Results {
		_, projection := run.Select(
			[]manifest.TreeID{result.ID},
			[]manifest.NamedResource{{Group: manifest.FluxKustomizeDomain, Kind: manifest.KindKustomization}},
			nil,
		)
		if !errors.Is(projection.Selected, context.Canceled) || !errors.Is(projection.Remaining, context.Canceled) {
			t.Fatalf("shared cancellation lost: %v", projection)
		}
	}
}

func inspectResult(t *testing.T, r *orchestrator.Result) {
	t.Helper()
	if r == nil {
		t.Fatal("missing result")
	}
	for i := range r.Work {
		_ = r.Work[i].Key.Tree
	}
	for _, info := range r.Failed {
		if info.Status != orchestrator.StatusFailed ||
			info.Outcome != orchestrator.OutcomeFailed && info.Outcome != orchestrator.OutcomeBlocked ||
			info.Message == "" {
			t.Fatalf("failure conversion: %+v", info)
		}
	}
	_ = len(r.Orphans) + len(r.Blocked) + len(r.Warnings) + len(r.ClusterWarnings) + len(r.Manifests)
}

func inspectSelection(t *testing.T, s *orchestrator.Selection) {
	t.Helper()
	if s == nil {
		t.Fatal("missing selection")
	}
	for _, info := range s.Statuses {
		if info.Status == "" || info.Outcome == "" {
			t.Fatalf("missing status: %+v", info)
		}
	}
	if s.BlockedCount > len(s.Blocked) {
		t.Fatal("invalid blocked count")
	}
	_ = len(
		s.Subjects,
	) + len(
		s.Manifests,
	) + len(
		s.Failed,
	) + len(
		s.Warnings,
	) + len(
		s.ClusterWarnings,
	) + len(
		s.Objects,
	) + len(
		s.Counts,
	) + len(
		s.ChartVersions,
	) + len(
		s.Causes,
	) + len(
		s.Unavailable,
	) + len(
		s.Unrelated,
	) + len(
		s.External,
	)
}

func checkout(t *testing.T, name string) string {
	t.Helper()
	path, err := filepath.Abs(name)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func value(t *testing.T, batches []manifest.DocumentBatch) string {
	t.Helper()
	for _, batch := range batches {
		for _, doc := range batch.Documents {
			if data, ok := doc["data"].(map[string]any); ok {
				if value, ok := data["value"].(string); ok {
					return value
				}
			}
		}
	}
	t.Fatal("missing output value")
	return ""
}
