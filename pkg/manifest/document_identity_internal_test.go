package manifest

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:paralleltest // testing.AllocsPerRun measures process-wide allocation counters for DocIdentity.
//nolint:paralleltest // testing.AllocsPerRun measures process-wide allocation counters for DocIdentity.
func TestDocIdentity_ReadOnly(t *testing.T) {
	wrong := manifesttest.Document(manifesttest.ConfigMap("", "", nil))
	wrong["apiVersion"], wrong["kind"], wrong["metadata"] = 1, false, "wrong"
	null := manifesttest.Document(manifesttest.ConfigMap("", "", nil))
	null["metadata"] = nil
	invalid := manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Widget"})
	invalid["metadata"] = map[string]any{"name": 1, "namespace": false}
	for _, tc := range []struct {
		name string
		doc  map[string]any
		want NamedResource
	}{
		{name: "nil"},
		{name: "empty", doc: map[string]any{}},
		{name: "wrong fields", doc: wrong},
		{name: "null metadata", doc: null, want: NamedResource{Kind: "ConfigMap"}},
		{name: "wrong metadata fields", doc: invalid, want: NamedResource{Group: "example.test", Kind: "Widget"}},
		{name: "core", doc: manifesttest.Document(manifesttest.ConfigMap("apps", "config", nil)), want: NamedResource{Kind: "ConfigMap", Namespace: "apps", Name: "config"}},
		{name: "group", doc: manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Widget", Name: "widget", Namespace: "apps"}), want: NamedResource{Group: "example.test", Kind: "Widget", Namespace: "apps", Name: "widget"}},
		{name: "version", doc: manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.test/v2", Kind: "Widget", Name: "widget", Namespace: "apps"}), want: NamedResource{Group: "example.test", Kind: "Widget", Namespace: "apps", Name: "widget"}},
		{name: "permissive group", doc: manifesttest.Document(&metav1.PartialObjectMetadata{APIVersion: "example.test/v1/extra", Kind: "Widget", Name: "widget"}), want: NamedResource{Group: "example.test", Kind: "Widget", Name: "widget"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := DeepCopyMap(tc.doc)
			for range 2 {
				assert.Equal(t, DocIdentity(tc.doc), tc.want)
			}
			assert.Diff(t, tc.doc, before)
			assert.Equal(t, testing.AllocsPerRun(100, func() { DocIdentity(tc.doc) }), float64(0))
		})
	}
}
