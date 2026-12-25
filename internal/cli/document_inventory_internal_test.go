package cli

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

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
	for range 2 {
		order := emissionOrder(docs, &buildFlags{})
		ordered := make([]map[string]any, len(order))
		for i, position := range order {
			ordered[i] = docs[position]
		}
		assert.Diff(t, ordered, []map[string]any{core, second, first, foreign})
		assert.Diff(t, docs, []map[string]any{foreign, second, core, first})
	}
}

func TestEmissionOrder_OnlyKinds(t *testing.T) {
	t.Parallel()
	docs := []map[string]any{
		{"kind": "ConfigMap"},
		{"kind": "CustomResourceDefinition"},
		{"kind": "Secret"},
		{"kind": "CustomResourceDefinition"},
	}
	out := emissionOrder(docs, &buildFlags{onlyKinds: []string{manifest.KindCustomResourceDefinition}})
	assert.ErrorIf(t, docs[2]["kind"] != "Secret", "emissionOrder mutated the input: %+v", docs)
	assert.ErrorIf(t, len(out) != 2, "expected 2 CRDs, got %d: %+v", len(out), out)
	for _, d := range out {
		assert.ErrorIf(t, docs[d]["kind"] != "CustomResourceDefinition", "non-CRD slipped through: %v", d)
	}
}

func TestEmissionOrder_EmptyOnNoCRDs(t *testing.T) {
	t.Parallel()
	docs := []map[string]any{{"kind": "ConfigMap"}, {"kind": "Secret"}}
	{
		out := emissionOrder(
			docs,
			&buildFlags{onlyKinds: []string{manifest.KindCustomResourceDefinition}},
		)
		assert.ErrorIf(t, len(
			out,
		) != 0, "expected no docs for no-CRD input, got %+v", out)
	}
}
