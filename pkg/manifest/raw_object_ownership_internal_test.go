package manifest

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestRawObject_DoesNotAliasParsedDoc(t *testing.T) {
	t.Parallel()
	original2 := manifesttest.Document(&corev1.ConfigMap{Name: "foo"})
	original2["spec"] = map[string]any{"key": "original"}
	doc := original2
	obj, err := parseRawObject(doc)
	assert.FatalIf(t, err != nil, "parseRawObject: %v", err)
	obj.Spec["key"] = "mutated"
	got := doc["spec"].(map[string]any)["key"]
	assert.ErrorIf(t, got != "original", "RawObject.Spec aliases parsed doc; got %q in source after mutation", got)
	clone := *obj
	clone.Spec = DeepCopyMap(obj.Spec)
	clone.Spec["key"] = "clone-only"
	assert.ErrorIf(t, obj.Spec["key"] != "mutated", "copied spec aliases original: copy mutation propagated to source")
}
