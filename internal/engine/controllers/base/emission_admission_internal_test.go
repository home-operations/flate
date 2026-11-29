package base

import (
	"testing"

	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestEmit_ReusesAdmissionAcrossExecution(t *testing.T) {
	t.Parallel()
	t.Run("partial", func(t *testing.T) {
		t.Parallel()
		testEmitReusedAdmission(t, false)
	})
	t.Run("complete", func(t *testing.T) {
		t.Parallel()
		testEmitReusedAdmission(t, true)
	})
}

func testEmitReusedAdmission(t *testing.T, complete bool) {
	t.Helper()
	st := store.New()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "./parent"}
	data := &manifest.ConfigMap{Name: "data", Namespace: parent.Namespace}
	st.AddObject(parent)
	st.AddObject(data)
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		parent.Named(): {File: "parent.yaml"},
	}}
	loader, _ := admissiontest.New(t, admissiontest.Config{
		Changes: detectChanges(t, []string{"parent.yaml"}, []string{"parent.yaml"}), Index: index, Inventory: st,
	})
	admissiontest.Commit(t, loader.Options.Session, nil)
	controller := New(st, task.NewBounded(2))
	controller.Configure(Options{Session: loader.Options.Session, Loader: loader, Index: index})
	first := newExecution(controller, parent.Named())
	defer first.Close()
	var work manifest.WorkRecorder
	first.Reads.SetWork(&work)
	child := &manifest.ConfigMap{Name: "child", Namespace: parent.Namespace}
	assert.NoError(t, first.Emit(t.Context(), parent.Named(), &store.Emission{
		Children: []store.Child{{Obj: child}}, Complete: complete,
	}, nil))
	_, err := first.readDataInput(t.Context(), data.Named(), first.Data())
	assert.NoError(t, err)
	before := work.Scope().Admission().Counts.OwnerPrepares

	sibling := &manifest.ConfigMap{Name: "sibling", Namespace: parent.Namespace}
	if !complete {
		st.RecordEmitted(parent.Named(), &store.Emission{Children: []store.Child{{Obj: sibling}}}, nil)
		assert.Equal(t, st.GetObject(sibling.Named()), manifest.BaseManifest(sibling))
	}
	assert.NoError(t, first.Emit(t.Context(), parent.Named(), &store.Emission{
		Children: []store.Child{{Obj: new(*child)}}, Complete: complete,
	}, nil))
	assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, before)
	next := newExecution(controller, parent.Named())
	defer next.Close()
	next.Reads.SetWork(&work)
	next.Take(schedule.Result{Assessment: first})
	first.Retire()
	t.Run("equivalent", func(t *testing.T) {
		var publication store.ReadSet
		publication.Init(st, parent.Named(), nil)
		defer publication.Close()
		publication.GetObject(child.Named())
		st.SetPreflight(child.Named(), store.PreflightFailure{Message: "temporary"})
		st.SetPreflight(child.Named(), store.PreflightFailure{})
		assert.Equal(t, publication.Valid(), false)

		assert.NoError(t, next.Emit(t.Context(), parent.Named(), &store.Emission{
			Children: []store.Child{{Obj: new(*child)}}, Complete: complete,
		}, nil))
		assert.Equal(t, work.Scope().Admission().Counts.OwnerPrepares, before)
		actual := st.GetObject(child.Named())
		assert.Equal(t, manifest.Equal(actual, child), true)
		if complete {
			assert.Equal(t, actual, manifest.BaseManifest(child))
		}
	})
	t.Run("changed", func(t *testing.T) {
		changed := new(*child)
		changed.Data = map[string]any{"key": "changed"}
		assert.NoError(t, next.Emit(t.Context(), parent.Named(), &store.Emission{
			Children: []store.Child{{Obj: changed}}, Complete: complete,
		}, nil))
		assert.Equal(t, manifest.Equal(st.GetObject(child.Named()), changed), true)
	})
	if !complete {
		t.Run("withdrawal", func(t *testing.T) {
			assert.NoError(t, next.Emit(t.Context(), parent.Named(), &store.Emission{
				Children: []store.Child{{Obj: new(*child)}}, Complete: true,
			}, nil))
			assert.Equal(t, st.GetObject(sibling.Named()), nil)
		})
	}
}
