package cli

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestCompareDocs_OrdersByIdentity(t *testing.T) {
	t.Parallel()
	mkDoc := func(apiVersion, kind, ns, name string) map[string]any {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion(apiVersion)
		obj.SetKind(kind)
		obj.SetName(name)
		obj.SetNamespace(ns)
		return obj.Object
	}
	cases := []struct {
		name string
		a, b map[string]any
		want int
	}{
		{
			"kind",
			manifesttest.Document(manifesttest.ConfigMap("a", "x", nil)),
			manifesttest.Document(&corev1.Secret{Namespace: "a", Name: "x"}),
			-1,
		},
		{"group", mkDoc("a.example/v1", "CM", "z", "x"), mkDoc("z.example/v1", "CM", "a", "x"), -1},
		{"core", mkDoc("v1", "CM", "z", "x"), mkDoc("a.example/v1", "CM", "a", "x"), -1},
		{"namespace", mkDoc("v1", "CM", "a", "x"), mkDoc("v1", "CM", "b", "x"), -1},
		{"name", mkDoc("v1", "CM", "a", "x"), mkDoc("v1", "CM", "a", "y"), -1},
		{"same", mkDoc("v1", "CM", "a", "x"), mkDoc("v1", "CM", "a", "x"), 0},
		{"version", mkDoc("a.example/v1", "CM", "a", "x"), mkDoc("a.example/v2", "CM", "a", "x"), 0},
		{"permissive group", mkDoc("a.example/v1/extra", "CM", "a", "x"), mkDoc("a.example/v2", "CM", "a", "x"), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := compareDocs(tc.a, tc.b)
			assert.ErrorIf(
				t,
				(got < 0) != (tc.want < 0) || (got == 0) != (tc.want == 0),
				"compareDocs(%v, %v) = %d, want sign of %d",
				tc.a,
				tc.b,
				got,
				tc.want,
			)
		})
	}
	first := mkDoc("a.example/v1", "CM", "ns", "shared")
	second := mkDoc("a.example/v2", "CM", "ns", "shared")
	foreign := mkDoc("z.example/v1", "CM", "ns", "shared")
	core := mkDoc("v1", "CM", "ns", "shared")
	docs := []map[string]any{foreign, second, core, first}
	result := &selection.Result{
		Manifests: []manifest.DocumentBatch{{Documents: docs}, {Documents: []map[string]any{core}}},
	}
	for range 2 {
		ordered, err := collectRendered(result, &buildFlags{})
		assert.NoError(t, err)
		assert.Diff(t, ordered, []map[string]any{core, second, first, foreign, core})
		assert.Diff(t, docs, []map[string]any{foreign, second, core, first})
	}
}

func TestCollectRendered_OnlyCRDs(t *testing.T) {
	t.Parallel()
	crd := map[string]any{"kind": manifest.KindCustomResourceDefinition}
	docs := []map[string]any{{"kind": "ConfigMap"}, crd, {"kind": "Secret"}, crd}
	result := &selection.Result{Manifests: []manifest.DocumentBatch{{Documents: docs}}}
	flags := &buildFlags{onlyKinds: []string{manifest.KindCustomResourceDefinition}}
	out, err := collectRendered(result, flags)
	assert.NoError(t, err)
	assert.Diff(t, out, []map[string]any{crd, crd})
	assert.Equal(t, docs[2]["kind"], any("Secret"))
	result.Manifests[0].Documents = docs[:1]
	out, err = collectRendered(result, flags)
	assert.NoError(t, err)
	assert.Equal(t, len(out), 0)
}
