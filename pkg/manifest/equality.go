package manifest

import (
	"maps"
	"reflect"
	"slices"
	"strings"
)

// Equal compares manifest content without derived projection-cache state.
func Equal(a, b BaseManifest) bool {
	if a == b {
		return true
	}
	if r, ok := a.(*RawObject); ok {
		other, ok := b.(*RawObject)
		return ok && r.equal(other)
	}
	if k, ok := a.(*Kustomization); ok {
		other, ok := b.(*Kustomization)
		return ok && k.equal(other)
	}
	if h, ok := a.(*HelmRelease); ok {
		other, ok := b.(*HelmRelease)
		return ok && h.equal(other)
	}
	return reflect.DeepEqual(a, b)
}

// ValueEqual compares JSON-shaped values directly, preserving container nilness and scalar types.
// Other values retain [reflect.DeepEqual] semantics.
func ValueEqual(a, b any) bool {
	switch v := a.(type) {
	case map[string]any:
		other, ok := b.(map[string]any)
		return ok && (v == nil) == (other == nil) && maps.EqualFunc(v, other, ValueEqual)
	case []any:
		other, ok := b.([]any)
		return ok && (v == nil) == (other == nil) && slices.EqualFunc(v, other, ValueEqual)
	case nil, string, bool, int, int64, float64:
		return a == b
	default:
		return reflect.DeepEqual(a, b)
	}
}

// LabelsEqual compares labels with documents[0] for a and documents[1] for b.
// A typed left operand requires typed labels on both operands and ignores documents.
// Otherwise documents take precedence over raw-spec label inputs. Both paths skip
// excluded keys and treat nil and empty label maps as equal.
func LabelsEqual(a, b BaseManifest, documents [2]map[string]any, excluded func(string) bool) bool {
	if KindOf(a).TypedLabels {
		if !KindOf(b).TypedLabels {
			return false
		}
		al, bl := a.GetLabels(), b.GetLabels()
		if excluded == nil {
			return maps.Equal(al, bl)
		}
		return mapEqualExcept(al, bl, excluded, func(a, b string) bool { return a == b })
	}
	al, bl := labels(a, documents[0]), labels(b, documents[1])
	if excluded == nil {
		return maps.EqualFunc(al, bl, ValueEqual)
	}
	return MapEqualExcept(al, bl, excluded)
}

func labels(obj BaseManifest, input map[string]any) map[string]any {
	if raw, ok := obj.(*RawObject); ok && input == nil {
		input = raw.labelInput()
	}
	metadata, _ := input[metadataKey].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	return labels
}

// MapEqualExcept compares non-excluded keys and values, treating nil and empty maps equally.
// The excluded predicate MUST be non-nil; values use ValueEqual.
func MapEqualExcept[V any](a, b map[string]V, excluded func(string) bool) bool {
	return mapEqualExcept(a, b, excluded, func(a, b V) bool { return ValueEqual(a, b) })
}

func mapEqualExcept[V any](a, b map[string]V, excluded func(string) bool, equal func(V, V) bool) bool {
	for key, value := range a {
		if excluded(key) {
			continue
		}
		other, ok := b[key]
		if !ok || !equal(value, other) {
			return false
		}
	}
	for key := range b {
		if !excluded(key) {
			if _, ok := a[key]; !ok {
				return false
			}
		}
	}
	return true
}

// OutputEqual compares authoritative desired documents after removing type-owned leaves that do not affect rendering.
// Unknown fields remain significant; supplied documents preserve fields outside typed specs.
func OutputEqual(a, b BaseManifest, documents [2]map[string]any) (bool, error) {
	if a == nil || b == nil || a.Named() != b.Named() {
		return a == b, nil
	}
	left, _ := a.(*Kustomization)
	right, _ := b.(*Kustomization)
	if documents[0] == nil && documents[1] == nil && left != nil && right != nil &&
		LabelsEqual(left, right, documents, IsOwnershipLabel) && left.equalExceptLabels(right) {
		return true, nil
	}
	policy, ok := a.(interface{ outputFields() string })
	if !ok && (documents[0] == nil || documents[1] == nil) {
		return Equal(a, b) && ValueEqual(documents[0], documents[1]), nil
	}
	if documents[0] != nil && documents[1] != nil && ValueEqual(documents[0], documents[1]) {
		return true, nil
	}
	if !ok {
		return ValueEqual(WithoutOwnershipLabels(documents[0]), WithoutOwnershipLabels(documents[1])), nil
	}
	fields := policy.outputFields()
	for side, object := range [2]BaseManifest{a, b} {
		doc := documents[side]
		if doc == nil {
			var err error
			doc, err = ObjectDocument(object.Named(), object)
			if err != nil {
				return false, err
			}
		}
		doc = DeepCopyMap(doc)
		for field := range strings.FieldsSeq(fields) {
			removeOutputField(doc, field)
		}
		documents[side] = WithoutOwnershipLabels(doc)
	}
	return ValueEqual(documents[0], documents[1]), nil
}

func removeOutputField(value any, path string) bool {
	switch value := value.(type) {
	case map[string]any:
		field, rest, nested := strings.Cut(path, ".")
		if !nested {
			delete(value, field)
		} else if child, ok := value[field]; ok && removeOutputField(child, rest) {
			delete(value, field)
		}
		return len(value) == 0
	case []any:
		if path == "*" {
			return true
		}
		empty := true
		for _, child := range value {
			empty = removeOutputField(child, path) && empty
		}
		return empty
	}
	return false
}
