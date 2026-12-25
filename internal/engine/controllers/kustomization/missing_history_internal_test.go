package kustomization

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/home-operations/flate/internal/engine/values"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/selection"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type historyInputPromotion struct {
	store    *store.Store
	input    *manifest.ConfigMap
	indexed  []manifest.NamedResource
	promoted []manifest.NamedResource
}

func (p *historyInputPromotion) IsFileIndexed(id manifest.NamedResource) bool {
	p.indexed = append(p.indexed, id)
	return id == p.input.Named()
}

//nolint:gocritic // The admission contract requires a request value.
func (p *historyInputPromotion) Promote(
	_ context.Context,
	_ selection.PrepareRequest,
	id manifest.NamedResource,
) (bool, error) {
	p.promoted = append(p.promoted, id)
	if id != p.input.Named() {
		return false, nil
	}
	p.store.AddObject(p.input)
	return true, nil
}

func TestPreviousRender_IndexedInputRequiresNormalRender(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	for _, tc := range []struct {
		name     string
		optional bool
		allowed  []string
	}{
		{name: "optional", optional: true},
		{name: "required_permitted", allowed: []string{manifest.KindConfigMap}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture, st, root := newControllerWithFixture(t)
			document := manifesttest.YAML(
				manifesttest.ConfigMap("apps", "output", map[string]string{"value": "${VALUE:=fallback}"}),
			)
			testutil.WriteFile(t, root, "apps/cm.yaml", document)
			input := &manifest.ConfigMap{
				Name:      "input",
				Namespace: "flux-system",
				Data:      map[string]any{"VALUE": "promoted"},
			}
			promotion := &historyInputPromotion{store: st, input: input}
			cacheOwner := cachetest.New(t, t.TempDir(), sourcecache.New)
			trees := kustomize.NewTreeCache(cacheOwner, nil, fixture.Tasks)
			c := New(st, fixture.Tasks, trees)
			c.Configure(
				Options{Cache: cacheOwner, Existence: promotion, Missing: depwait.NewMissingPolicy(tc.allowed)},
				sourcecache.RetryConfig{},
			)
			c.StartLifecycle()
			owner := &manifest.Kustomization{
				Name: "apps", Namespace: "flux-system", Path: "./apps",
				PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: manifest.KindConfigMap, Name: input.Name, Optional: tc.optional},
				}},
			}
			freezeSourceForTest(t, st)
			warmFixture, warmStore, _ := newControllerWithFixture(t)
			warm := New(warmStore, warmFixture.Tasks, c.Trees)
			warm.Configure(
				Options{Cache: c.Cache, Missing: depwait.NewMissingPolicy(tc.allowed)},
				sourcecache.RetryConfig{},
			)
			warm.StartLifecycle()
			warmStore.SetArtifact(
				manifest.BootstrapSourceID,
				st.GetArtifact(manifest.BootstrapSourceID, store.ArtifactContent).(*store.SourceArtifact),
			)
			warmStore.AddObject(owner)
			warmInfo := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
				Tasks: warm.Tasks, Store: warmStore, ID: owner.Named(), ReconcileNode: warm.ReconcileNode,
			})
			assert.Equal(t, warmInfo.Status, store.StatusReady)
			warmHistory := warm.PreviousRender(t.Context(), owner, schedule.Result{})
			assert.Equal(t, warmHistory.Complete, persistent)
			assert.FatalIf(t, warmHistory.Assessment == nil, "missing warm assessment")
			warmHistory.Assessment.Close()
			st.AddObject(owner)
			st.SetIncluded(owner.Named(), false, 0)
			objects, warnings := st.Objects(), st.Warnings()
			status, statusExists := st.GetStatus(owner.Named())
			var events atomic.Int32
			for _, kind := range []store.EventKind{store.EventObjectAdded, store.EventStatusUpdated, store.EventArtifactUpdated} {
				t.Cleanup(st.AddListener(kind, func(manifest.NamedResource, any) { events.Add(1) }, false))
			}
			history := c.PreviousRender(t.Context(), owner, schedule.Result{})
			assert.FatalIf(t, history.Assessment == nil, "missing probe assessment")
			assert.Equal(t, history.Complete, false)
			assert.Equal(t, history.Records == nil, true)
			assert.Diff(t, promotion.indexed, []manifest.NamedResource{input.Named()})
			assert.Equal(t, len(promotion.promoted), 0)
			assert.Equal(t, events.Load(), int32(0))
			assert.Equal(t, slices.Equal(st.Objects(), objects), true)
			assert.Diff(t, st.Warnings(), warnings)
			afterStatus, afterExists := st.GetStatus(owner.Named())
			assert.Equal(t, afterStatus, status)
			assert.Equal(t, afterExists, statusExists)
			assert.Equal(t, history.Assessment.Reads.Admitted(), false)
			assert.Equal(t, history.Assessment.Reads.Valid(), true)
			assert.Equal(t, st.GetObject(input.Named()) == nil, true)
			assert.Equal(t, st.GetArtifact(owner.Named(), store.ArtifactContent) == nil, true)
			assert.Equal(t, c.Tasks.Failures(), int64(0))

			history.Assessment.Close()
			st.SetIncluded(owner.Named(), true, store.DemandOrdinary)
			info := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
				Tasks: c.Tasks, Store: st, ID: owner.Named(), ReconcileNode: c.ReconcileNode,
			})
			assert.Equal(t, info.Status, store.StatusReady)
			assert.Equal(t, slices.Contains(promotion.promoted, input.Named()), true)
			actual := st.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
			actualBytes, err := manifest.EncodeRender(actual.Manifests)
			assert.NoError(t, err)
			assert.Equal(t, actual.Manifests[0].Document["data"].(map[string]any)["value"], any("promoted"))

			fullFixture, fullStore, fullRoot := newControllerWithFixture(t)
			full := New(fullStore, fullFixture.Tasks, fullFixture.Trees)
			full.Configure(
				Options{Cache: fullFixture.Cache, Missing: depwait.NewMissingPolicy(tc.allowed)},
				sourcecache.RetryConfig{},
			)
			full.StartLifecycle()
			testutil.WriteFile(t, fullRoot, "apps/cm.yaml", document)
			fullStore.AddObject(owner)
			fullStore.AddObject(input)
			fullInfo := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
				Tasks: full.Tasks, Store: fullStore, ID: owner.Named(), ReconcileNode: full.ReconcileNode,
			})
			assert.Equal(t, fullInfo.Status, store.StatusReady)
			fullOutput := fullStore.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
			fullBytes, err := manifest.EncodeRender(fullOutput.Manifests)
			assert.NoError(t, err)
			assert.Equal(t, string(actualBytes), string(fullBytes))
		})
	}
}

type unreadableSecretCase struct {
	name     string
	kind     string
	object   manifest.BaseManifest
	mixed    bool
	optional bool
	allowed  []string
	value    string
}

func TestPreviousRender_UnreadableSecretMatchesNormalCapture(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	for _, tc := range []unreadableSecretCase{
		{name: "absent", kind: manifest.KindSecret},
		{
			name: "empty", kind: manifest.KindSecret,
			object: &manifest.Secret{Name: "unreadable", Namespace: "flux-system"},
		},
		{
			name: "permitted_absent_secret", kind: manifest.KindSecret,
			allowed: []string{manifest.KindSecret}, value: "fallback",
		},
		{
			name: "permitted_absent_configmap", kind: manifest.KindConfigMap,
			allowed: []string{manifest.KindConfigMap}, value: "fallback",
		},
		{
			name: "permitted_mixed_secret", kind: manifest.KindSecret,
			object: &manifest.Secret{
				Name: "unreadable", Namespace: "flux-system",
				StringData: map[string]any{
					"PLAIN": "readable", "VALUE": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
				},
			},
			mixed: true, allowed: []string{manifest.KindSecret}, value: "readable",
		},
		{
			name: "permitted_mixed_configmap", kind: manifest.KindConfigMap,
			object: &manifest.ConfigMap{
				Name: "unreadable", Namespace: "flux-system",
				Data: map[string]any{
					"PLAIN": "readable", "VALUE": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
				},
			},
			mixed: true, allowed: []string{manifest.KindConfigMap}, value: "readable",
		},
		{
			name: "required_mixed_secret", kind: manifest.KindSecret,
			object: &manifest.Secret{
				Name: "unreadable", Namespace: "flux-system",
				StringData: map[string]any{
					"PLAIN": "readable", "VALUE": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
					"OTHER": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
				},
			},
			mixed: true, value: "readable",
		},
		{
			name: "required_mixed_configmap", kind: manifest.KindConfigMap,
			object: &manifest.ConfigMap{
				Name: "unreadable", Namespace: "flux-system",
				Data: map[string]any{
					"PLAIN": "readable", "VALUE": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
					"OTHER": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
				},
			},
			mixed: true, value: "readable",
		},
		{
			name: "optional_mixed_secret", kind: manifest.KindSecret,
			object: &manifest.Secret{
				Name: "unreadable", Namespace: "flux-system",
				StringData: map[string]any{
					"PLAIN": "readable", "VALUE": "ENC[AES256_GCM,data:abc,iv:def,tag:ghi,type:str]",
				},
			},
			mixed: true, optional: true, value: "readable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture, st, root := newControllerWithFixture(t)
			cacheOwner := cachetest.New(t, t.TempDir(), sourcecache.New)
			trees := kustomize.NewTreeCache(cacheOwner, nil, fixture.Tasks)
			c := New(st, fixture.Tasks, trees)
			c.Configure(
				Options{Cache: cacheOwner, Missing: depwait.NewMissingPolicy(tc.allowed)},
				sourcecache.RetryConfig{},
			)
			c.StartLifecycle()
			testutil.WriteManifests(
				t,
				root,
				"apps/cm.yaml",
				manifesttest.ConfigMap(
					"",
					"output",
					map[string]string{"value": "${PLAIN:=fallback}", "missing": "${VALUE:=default}"},
				),
			)
			freezeSourceForTest(t, st)
			owner := &manifest.Kustomization{
				Name: "apps", Namespace: "flux-system", Path: "./apps",
				PostBuild: &kustomizev1.PostBuild{SubstituteFrom: []kustomizev1.SubstituteReference{
					{Kind: tc.kind, Name: "unreadable", Optional: tc.optional},
				}, Substitute: map[string]string{"ACTIVE": "yes"}},
			}
			input := manifest.NamedResource{Kind: tc.kind, Name: "unreadable", Namespace: owner.Namespace}
			st.AddObject(owner)
			if tc.object != nil {
				child, outcome, _ := loader.Prepare(
					manifest.DocOccurrence{Document: testutil.ObjectDocument(tc.object)},
					manifest.ParseDocOptions{RequiredIdentity: true},
				)
				assert.NoError(t, outcome.Err)
				st.AddDeclaration(store.Declaration{
					Obj: child.Obj, Doc: child.Doc, Role: store.RepositoryDeclaration, Warnings: child.Warnings,
				})
			}
			beforeWarnings := st.Warnings()
			history := c.PreviousRender(t.Context(), owner, schedule.Result{})
			assert.FatalIf(t, history.Assessment == nil, "missing probe assessment")
			normal := c.newExecution(owner.Named())
			defer normal.run.Close()
			_, err := normal.run.DataInputs(t.Context(), owner, normal.run.Data())
			assert.NoError(t, err)
			var unreadable []manifest.NamedResource
			if tc.mixed || !tc.optional && tc.object == nil && len(tc.allowed) != 0 {
				unreadable = []manifest.NamedResource{input}
			}
			assert.Diff(t, history.Assessment.Unreadable, unreadable)
			assert.Diff(t, history.Assessment.Unreadable, normal.run.Unreadable)
			assert.Diff(t, st.Warnings(), beforeWarnings)
			assert.Equal(t, len(st.Warnings()), 0)
			assert.Equal(t, st.GetArtifact(owner.Named(), store.ArtifactContent) == nil, true)
			history.Assessment.Close()
			if len(tc.allowed) == 0 && !tc.mixed {
				return
			}
			for _, regime := range []string{"cold", "reused"} {
				info := controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
					Tasks: c.Tasks, Store: st, ID: owner.Named(), ReconcileNode: c.ReconcileNode,
				})
				assert.Equal(t, info.Status, store.StatusReady)
				output := st.GetArtifact(owner.Named(), store.ArtifactContent).(*store.Emission)
				assert.Diff(
					t,
					output.Manifests[0].Document["data"],
					map[string]any{"value": tc.value, "missing": "default"},
				)
				assert.Diff(t, output.Unreadable, unreadable)
				tc.assertWarnings(t, st.Warnings(), beforeWarnings, input)
				replay := c.PreviousRender(t.Context(), owner, schedule.Result{})
				assert.FatalIf(t, replay.Assessment == nil, "missing %s assessment", regime)
				assert.Equal(t, replay.Complete, persistent)
				assert.Diff(t, replay.Assessment.Unreadable, normal.run.Unreadable)
				actualFacts := replay.Assessment.Reads.ReferenceFacts(input, nil, owner.Named())
				wantFacts := normal.run.Data().Lookup(input)
				assertCapturedReferenceFacts(t, &actualFacts, &wantFacts)
				replay.Assessment.Close()
				t.Logf("%s history: complete=%t, output and warning assertions evaluated", regime, replay.Complete)
			}
		})
	}
}

func assertCapturedReferenceFacts(t *testing.T, actualFacts, wantFacts *store.ReferenceFacts) {
	t.Helper()
	for _, pair := range [][2]manifest.Data{
		{actualFacts.Data, wantFacts.Data},
		{actualFacts.Original, wantFacts.Original},
	} {
		assert.Equal(t, pair[0] == nil, pair[1] == nil)
		if pair[0] != nil && pair[1] != nil {
			assert.Diff(t, pair[0].Snapshot(), pair[1].Snapshot())
			assert.Equal(t, pair[0].KeysKnown(), pair[1].KeysKnown())
		}
	}
	actualFacts.Data, actualFacts.Original = nil, nil
	wantFacts.Data, wantFacts.Original = nil, nil
	assert.Diff(t, actualFacts, wantFacts)
}

func (tc *unreadableSecretCase) assertWarnings(
	t *testing.T, warnings, beforeWarnings []manifest.Warning, input manifest.NamedResource,
) {
	t.Helper()
	if tc.mixed {
		keys := "VALUE"
		if !tc.optional && len(tc.allowed) == 0 {
			keys = "OTHER, VALUE"
		}
		assert.Diff(t, warnings, append(slices.Clone(beforeWarnings), manifest.Warning{
			Category: manifest.WarnUnresolvedSubstitution,
			Message:  "substituteFrom " + input.String() + " has unreadable variables: " + keys + "; supply a readable document",
			Count:    1,
		}))
		return
	}
	if tc.optional || tc.object != nil {
		assert.Diff(t, warnings, beforeWarnings)
		return
	}
	assert.FatalIf(t, len(warnings) != len(beforeWarnings)+1,
		"warnings = %+v, want one missing-reference warning", warnings)
	unresolved := warnings[len(warnings)-1]
	assert.Equal(t, unresolved.Category, manifest.WarnUnresolvedSubstitution)
	assert.Equal(t, unresolved.Count, 1)
	assert.Equal(t, unresolved.Message, fmt.Sprintf(
		`substituteFrom %s %q could not be read offline; its variables are unavailable, so their ${VAR} references may remain unsubstituted or resolve to defaults or empty values`,
		tc.kind,
		input.Name,
	))
	assert.Equal(t, len(unresolved.Detail), 0)
	assert.Equal(t, len(unresolved.Related), 0)
}

func TestPreviousRender_DataAssessmentHasNoRuntimeEffects(t *testing.T) {
	t.Parallel()
	for _, inherited := range []bool{false, true} {
		name := "fresh"
		if inherited {
			name = "inherited"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture, st, _ := newControllerWithFixture(t)
			promotion := &historyInputPromotion{
				store: st,
				input: &manifest.ConfigMap{Name: "not-indexed", Namespace: "flux-system"},
			}
			c := New(st, fixture.Tasks, fixture.Trees)
			c.Configure(Options{Cache: fixture.Cache, Existence: promotion}, sourcecache.RetryConfig{})
			c.StartLifecycle()
			owner := &manifest.Kustomization{
				Name:      "apps",
				Namespace: "flux-system",
				Path:      "./apps",
				PostBuild: &kustomizev1.PostBuild{
					SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: "input"}},
				},
			}
			producer := (&manifest.Kustomization{Name: "producer", Namespace: owner.Namespace}).Named()
			input := manifest.NamedResource{Kind: manifest.KindSecret, Name: "input", Namespace: owner.Namespace}
			st.AddObject(owner)
			st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
				input: {Productions: []manifest.Production{{Owner: producer, Declaration: producer}}},
			}})
			st.SetIncluded(owner.Named(), false, 0)
			prior := c.newExecution(owner.Named())
			defer prior.run.Close()
			var previous schedule.Result
			if inherited {
				prior.run.AdmissionPreparation = &selection.Preparation{}
				previous.Assessment = &prior.run
			}
			preparation := prior.run.AdmissionPreparation
			objects, warnings := st.Objects(), st.Warnings()
			status, known := st.GetStatus(owner.Named())
			var events atomic.Int32
			for _, event := range []store.EventKind{store.EventObjectAdded, store.EventStatusUpdated, store.EventArtifactUpdated} {
				t.Cleanup(st.AddListener(event, func(manifest.NamedResource, any) { events.Add(1) }, false))
			}
			history := c.PreviousRender(t.Context(), owner, previous)
			assert.FatalIf(t, history.Assessment == nil, "missing assessment")
			defer history.Assessment.Close()
			assert.Equal(t, history.Complete, false)
			assert.Equal(t, history.Assessment.Reads.Valid(), true)
			assert.Equal(t, history.Assessment.Reads.Admitted(), false)
			assert.Equal(t, history.Assessment.AdmissionPreparation, preparation)
			assert.Equal(t, prior.run.AdmissionPreparation == nil, true)
			assert.Equal(t, len(promotion.promoted), 0)
			assert.Equal(t, events.Load(), int32(0))
			assert.Equal(t, slices.Equal(st.Objects(), objects), true)
			assert.Diff(t, st.Warnings(), warnings)
			after, afterKnown := st.GetStatus(owner.Named())
			assert.Equal(t, after, status)
			assert.Equal(t, afterKnown, known)
			assert.Equal(t, st.GetDeclaration(owner.Named()), manifest.BaseManifest(owner))
			assert.Equal(t, st.GetDeclaration(input) == nil, true)
			assert.Equal(t, st.GetDeclaration(producer) == nil, true)
			assert.Equal(t, st.GetArtifact(owner.Named(), store.ArtifactContent) == nil, true)
			assert.Equal(t, c.Tasks.Failures(), int64(0))
			normal := c.newExecution(owner.Named())
			defer normal.run.Close()
			inputs, inputErr := normal.run.DataInputs(t.Context(), owner, normal.run.Data())
			assert.NoError(t, inputErr)
			resumed := false
			waitErr := normal.run.AwaitData(t.Context(), base.DataWait{
				Inputs: inputs,
				Resume: func(context.Context, manifest.DrainLevel, []values.Result) error {
					resumed = true
					return nil
				},
			}, manifest.DrainNone)
			blocked, isBlocked := errors.AsType[*depwait.BlockedError](waitErr)
			assert.Equal(t, isBlocked, true)
			assert.Diff(t, blocked.Deps, []manifest.NamedResource{producer})
			assert.Equal(t, resumed, false)
		})
	}
}

func TestPreviousRender_CapturedSourceReplacementInvalidatesHistory(t *testing.T) {
	t.Parallel()
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	fixture, st, root := newControllerWithFixture(t)
	cacheOwner := cachetest.New(t, t.TempDir(), sourcecache.New)
	trees := kustomize.NewTreeCache(cacheOwner, nil, fixture.Tasks)
	c := New(st, fixture.Tasks, trees)
	c.Configure(Options{Cache: cacheOwner}, sourcecache.RetryConfig{})
	c.StartLifecycle()
	testutil.WriteManifests(
		t,
		root,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "output", map[string]string{"value": "${VALUE}"}),
	)
	freezeSourceForTest(t, st)
	owner := &manifest.Kustomization{
		Name:      "apps",
		Namespace: "flux-system",
		Path:      "./apps",
		PostBuild: &kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindConfigMap, Name: "input"}},
		},
	}
	input := &manifest.ConfigMap{Name: "input", Namespace: owner.Namespace, Data: map[string]any{"VALUE": "stable"}}
	producer := &manifest.Kustomization{Name: "producer", Namespace: owner.Namespace}
	source := (&manifest.GitRepository{Name: "inputs", Namespace: owner.Namespace}).Named()
	for _, object := range []manifest.BaseManifest{owner, input, producer} {
		st.AddObject(object)
	}
	st.AddDeclaration(store.Declaration{Obj: input, Role: store.SuppliedDeclaration})
	st.SetArtifact(source, &store.SourceArtifact{Content: "before"})
	st.SetDiscoveryIndex(&manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		input.Named(): {
			Productions: []manifest.Production{
				{Owner: producer.Named(), Declaration: producer.Named(), Source: source},
			},
		},
	}})
	info := controllertest.DispatchToFixpoint(
		t.Context(),
		t,
		controllertest.Dispatch{Tasks: c.Tasks, Store: st, ID: owner.Named(), ReconcileNode: c.ReconcileNode},
	)
	assert.Equal(t, info.Status, store.StatusReady)
	history := c.PreviousRender(t.Context(), owner, schedule.Result{})
	assert.FatalIf(t, history.Assessment == nil, "missing assessment")
	defer history.Assessment.Close()
	assert.Equal(t, history.Complete, persistent)
	assert.Equal(t, history.Assessment.Reads.Valid(), true)
	beforeInput, beforeProducer := st.GetObject(input.Named()), st.GetDeclaration(producer.Named())
	replacement := &store.SourceArtifact{Content: "after"}
	st.SetArtifact(source, replacement)
	assert.Equal(t, history.Assessment.Reads.Valid(), false)
	assert.Equal(t, st.GetObject(input.Named()), beforeInput)
	assert.Equal(t, st.GetDeclaration(producer.Named()), beforeProducer)
	fresh := c.PreviousRender(t.Context(), owner, schedule.Result{})
	assert.FatalIf(t, fresh.Assessment == nil, "missing fresh assessment")
	defer fresh.Assessment.Close()
	assert.Equal(t, fresh.Complete, persistent)
	assert.Equal(t, fresh.Assessment.Reads.Valid(), true)
	normal := c.newExecution(owner.Named())
	defer normal.run.Close()
	inputs, err := normal.run.DataInputs(t.Context(), owner, normal.run.Data())
	assert.NoError(t, err)
	resumed := false
	assert.NoError(
		t,
		normal.run.AwaitData(
			t.Context(),
			base.DataWait{
				Inputs: inputs,
				Resume: func(context.Context, manifest.DrainLevel, []values.Result) error { resumed = true; return nil },
			},
			manifest.DrainNone,
		),
	)
	assert.Equal(t, resumed, true)
	captured := fresh.Assessment.Reads.ReferenceFacts(input.Named(), nil, owner.Named())
	expected := normal.run.Data().Lookup(input.Named())
	assert.Diff(t, captured.Data.Snapshot(), expected.Data.Snapshot())
	assert.Equal(t, captured.Data.KeysKnown(), expected.Data.KeysKnown())
	if captured.Original != nil && expected.Original != nil {
		assert.Diff(t, captured.Original.Snapshot(), expected.Original.Snapshot())
		assert.Equal(t, captured.Original.KeysKnown(), expected.Original.KeysKnown())
	} else {
		assert.Equal(t, captured.Original == nil, expected.Original == nil)
	}
	captured.Data, expected.Data, captured.Original, expected.Original = nil, nil, nil, nil
	assert.Diff(t, captured, expected)
}
