package depwait

import (
	"errors"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPrediction_DetachedReadiness(t *testing.T) {
	t.Parallel()
	t.Run("checkpoints", testPredictionCheckpointPrecedence)
	for _, tc := range []struct {
		name              string
		blocked, required bool
	}{
		{name: "failed parent"},
		{name: "blocked parent", blocked: true},
		{name: "required blocked parent", blocked: true, required: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			parent := &manifest.Kustomization{Name: "parent", Namespace: "apps"}
			child := &manifest.ResourceSet{Name: "child", Namespace: "apps"}
			missing := manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "missing"}
			st.AddObject(parent)
			failure := errors.New("parent failed")
			if tc.blocked {
				failure = &manifest.DependencyFailedError{
					Parent: parent.Named(),
					Failed: []manifest.NamedResource{missing},
				}
			}
			st.UpdateFailure(parent.Named(), failure)
			st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				child.Named(): {Productions: []manifest.Production{{Owner: parent.Named()}}},
			}})
			before := st.FailedResources()
			var reads store.ReadSet
			reads.Init(st, child.Named(), nil)
			defer reads.Retire()
			waiter := Waiter{Store: &reads, Parent: child.Named(), Missing: NewMissingPolicy(nil)}
			references := []manifest.Reference{
				{NamedResource: missing, Gate: manifest.GateInputs, Use: "dependsOn"},
			}
			err := waiter.Prediction(t.Context(), &reads, &selection.Prediction{
				References: slices.Values(references), Parent: parent.Named(), ParentOptional: !tc.required,
			}, nil)
			assert.Equal(t, err != nil, true)
			status := store.FailureStatus(err)
			assert.Equal(t, status.Outcome(), store.OutcomeBlocked)
			if tc.required {
				var live store.ReadSet
				live.Init(st, child.Named(), nil)
				defer live.Retire()
				waiter.Store = &live
				liveErr := waiter.Assess(t.Context(), &live, manifest.DrainForce, AssessDeclaration)
				assert.FatalIf(t, liveErr == nil, "the live declaration must keep the failed parent")
				assert.Equal(t, err.Error(), liveErr.Error())
				assert.Diff(t, status.BlockedBy(), []manifest.NamedResource{parent.Named()})
				assert.Diff(t, status.DependencyReason(manifest.DiagnosticFor(child.Named(), nil)).Causes,
					store.FailureStatus(liveErr).DependencyReason(manifest.DiagnosticFor(child.Named(), nil)).Causes)
			} else {
				assert.Diff(t, status.BlockedBy(), []manifest.NamedResource{missing})
			}
			assert.Equal(t, len(st.FailedResources()), len(before))
			_, exists := st.GetStatus(child.Named())
			assert.Equal(t, exists, false)
			assert.Equal(t, st.GetDeclaration(child.Named()) == nil, true)
			assert.Equal(t, st.HasInventory(child.Named()), false)
			assert.Equal(t, len(st.Warnings()), 0)
		})
	}
}

func testPredictionCheckpointPrecedence(t *testing.T) {
	t.Parallel()
	child := testutil.HelmReleaseID("apps", "child")
	known := testutil.HelmReleaseID("apps", "indexed-only")
	unknown := testutil.HelmReleaseID("apps", "unknown")
	chart := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindHelmChart, Namespace: "apps", Name: "chart",
	}
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		known: {File: "indexed.yaml", Path: "/source/indexed.yaml"},
	}}
	cases := []struct {
		name string

		optional  bool
		ordering  manifest.NamedResource
		chartGate manifest.GateStage
		blocked   manifest.NamedResource
	}{
		{name: "indexed target", ordering: known, blocked: known},
		{name: "unknown target", ordering: unknown, blocked: unknown},
		{
			name:      "chart declaration precedes data",
			chartGate: manifest.GateInputs | manifest.GateArtifacts,
			blocked:   chart,
		},
		{name: "data precedes late chart content", chartGate: manifest.GateArtifacts},
		{
			name:      "optional key permits late chart check",
			chartGate: manifest.GateArtifacts,
			optional:  true,
			blocked:   chart,
		},
	}
	for i := range cases {
		tc := &cases[i]
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			input := &manifest.ConfigMap{
				Name:      "values",
				Namespace: "apps",
				Data:      map[string]any{"other": manifesttest.YAML(map[string]string{"key": "value"})},
			}
			st.AddObject(input)
			var reads store.ReadSet
			reads.Init(st, child, nil)
			defer reads.Retire()
			waiter := Waiter{
				Store: &reads, Parent: child, Missing: NewMissingPolicy(nil),
				Existence: errorPromotion{},
			}
			references := []manifest.Reference{{
				NamedResource: input.Named(), Use: "valuesFrom", Key: "values.yaml", Optional: tc.optional,
			}}
			if tc.ordering != (manifest.NamedResource{}) {
				references = append(references, manifest.Reference{
					NamedResource: tc.ordering, Use: "dependsOn", Ordering: true, Gate: manifest.GateInputs,
				})
			}
			if tc.chartGate != 0 {
				references = append(references, manifest.Reference{
					NamedResource: chart, Use: "chart", Artifact: true, ChartSource: true,
					Gate: tc.chartGate, ArtifactStages: manifest.GateArtifacts,
				})
			}
			err := waiter.Prediction(
				t.Context(),
				&reads,
				&selection.Prediction{References: slices.Values(references)},
				index,
			)
			assert.FatalIf(t, err == nil, "expected a detached assessment failure")
			status := store.FailureStatus(err)
			if tc.blocked == (manifest.NamedResource{}) {
				assert.Equal(t, status.Outcome(), store.OutcomeFailed)
				assert.Equal(t, status.Message, `valuesFrom ConfigMap apps/values key "values.yaml" not found`)
			} else {
				assert.Equal(t, status.Outcome(), store.OutcomeBlocked)
				assert.Diff(t, status.BlockedBy(), []manifest.NamedResource{tc.blocked})
			}
			assert.Equal(t, len(st.FailedResources()), 0)
			assert.Equal(t, len(st.Warnings()), 0)
		})
	}
}
