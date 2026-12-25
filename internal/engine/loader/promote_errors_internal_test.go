package loader

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPromote_AdmissionErrors(t *testing.T) {
	t.Parallel()
	for _, site := range []string{"existing", "child", "final", "cancel"} {
		t.Run(site, func(t *testing.T) {
			t.Parallel()
			testPromoteAdmissionErrorsCase(t, &site)
		},
		)
	}
}

func testPromoteAdmissionErrorsCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	st := store.New()
	first := &manifest.ConfigMap{Name: "first", Namespace: "apps"}
	target := &manifest.ConfigMap{Name: "target", Namespace: "apps"}
	last := &manifest.ConfigMap{Name: "last", Namespace: "apps"}
	if *testCaseInput == "existing" {
		st.AddObject(target)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if *testCaseInput != "existing" {
		got, err := promoteForTest(ctx, t, st, first.Named(), PromoteOptions{Documents: []store.Child{{Obj: first}}})
		assert.NoError(t, err)
		assert.Equal(t, got, true)
	}
	if *testCaseInput == "final" {
		got, err := promoteForTest(ctx, t, st, target.Named(), PromoteOptions{Documents: []store.Child{{Obj: target}}})
		assert.NoError(t, err)
		assert.Equal(t, got, true)
	}
	input := &store.SourceArtifact{LocalPath: t.TempDir(), FS: fstest.MapFS{
		"objects.yaml": {Data: []byte(manifesttest.Truncated(&corev1.ConfigMap{}))},
	}}
	occurrence := selection.OccurrenceFacts{
		Declaration: selection.OccurrenceID{Source: input.LocalPath, File: "objects.yaml"},
		Identity:    target.Named(), Authored: target.Named(),
	}
	if *testCaseInput == "final" {
		occurrence.Identity, occurrence.Authored = last.Named(), last.Named()
	}
	want := manifest.ErrInput
	if *testCaseInput == "cancel" {
		cancel()
		want = context.Canceled
	}
	child, err := New(st).OccurrenceObject(ctx, &occurrence, input)
	got := child.Obj != nil
	assert.FatalIf(t, got || !errors.Is(err, want), "Promote = %v, %v, want false, %v", got, err, want)
	assert.FatalIf(
		t,
		(*testCaseInput) != "existing" && st.GetObject(first.Named()) == nil,
		"%s",
		"previously admitted independent object was rolled back",
	)
	if (*testCaseInput) == "child" || (*testCaseInput) == "cancel" {
		assert.FatalIf(
			t,
			st.GetObject(target.Named()) != nil || st.GetObject(last.Named()) != nil,
			"%s",
			"failure published the rejected or later sibling",
		)
	}
	assert.FatalIf(
		t,
		(*testCaseInput) == "final" && st.GetObject(target.Named()) == nil,
		"%s",
		"final admission error rolled back accepted publication",
	)
}
