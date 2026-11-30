package manifest

import (
	"encoding/base64"
	"maps"
	"slices"
	"strings"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/core/sopsdata"
)

// SanitizeDocument retains canonical ciphertext and removes only SOPS metadata.
//
//nolint:gocritic // DocOccurrence preserves an immutable value snapshot across this boundary.
func SanitizeDocument(o DocOccurrence) (DocOccurrence, bool) {
	doc, warnings, changed := sanitizeDocument(o.Document, o.Warnings, DocKind(o.Document), DocAPIVersion(o.Document))
	o.Document, o.Warnings = doc, warnings
	return o, changed
}

func sanitizeDocument(
	doc map[string]any,
	warnings []Warning,
	kind, apiVersion string,
) (map[string]any, []Warning, bool) {
	if apiVersion != CoreAPIVersion || kind != KindSecret && kind != KindConfigMap {
		return doc, warnings, false
	}
	for i := range warnings {
		if warnings[i].Resource != DocIdentity(doc) {
			warnings = slices.Clone(warnings)
			for j := range warnings {
				warnings[j].Resource = DocIdentity(doc)
			}
			break
		}
	}
	if _, present := doc["sops"]; !present {
		return doc, warnings, false
	}
	doc = maps.Clone(doc)
	delete(doc, "sops")
	return doc, warnings, true
}

// SubstitutionDocument keeps recognized ciphertext opaque to expression evaluation.
//
//nolint:gocritic // The SDK preserves immutable value snapshots and the value method set.
func (o DocOccurrence) SubstitutionDocument() map[string]any {
	doc := o.Document
	kind := DocKind(doc)
	if DocAPIVersion(doc) != CoreAPIVersion || kind != KindSecret && kind != KindConfigMap {
		return doc
	}
	var projected map[string]any
	for _, field := range []string{dataKey, stringDataKey, binaryDataKey} {
		value, changed := substitutionField(doc[field], kind == KindSecret && field == dataKey)
		if !changed {
			continue
		}
		if projected == nil {
			projected = maps.Clone(doc)
		}
		projected[field] = value
	}
	if projected != nil {
		return projected
	}
	return doc
}

func substitutionField(raw any, secretData bool) (any, bool) {
	if value, ok := raw.(string); ok {
		if opaqueField(value) && strings.Contains(value, "$") {
			return strings.ReplaceAll(value, "$", "$$"), true
		}
		return raw, false
	}
	data, _ := raw.(map[string]any)
	var encoding *base64.Encoding
	if secretData {
		encoding = base64.StdEncoding
	}
	var replaced map[string]any
	for key, raw := range data {
		value, ok := raw.(string)
		if !ok || !strings.Contains(value, "$") || !sopsdata.Encrypted(value, encoding, secretData) {
			continue
		}
		if replaced == nil {
			replaced = maps.Clone(data)
		}
		replaced[key] = strings.ReplaceAll(value, "$", "$$")
	}
	if replaced != nil {
		return replaced, true
	}
	return raw, false
}

// SubstituteAnnotationKey is Flux kustomize-controller's per-resource
// opt-out for postBuild substitution. A resource carrying this label
// or annotation with value "disabled" is excluded from envsubst,
// commonly used for ConfigMaps that embed shell scripts whose
// $${VAR[@]} bash array expansions would otherwise crash the parser.
const SubstituteAnnotationKey = "kustomize.toolkit.fluxcd.io/substitute"

// HasSubstituteDisabled reports whether a manifest doc carries the
// substitute-disabled label or annotation. flate skips envsubst on
// such resources, mirroring Flux's per-resource opt-out.
func HasSubstituteDisabled(doc map[string]any) bool {
	md, _ := doc[metadataKey].(map[string]any)
	if md == nil {
		return false
	}
	for _, field := range []string{labelsKey, annotationsKey} {
		m, _ := md[field].(map[string]any)
		if v, _ := m[SubstituteAnnotationKey].(string); v == kustomizev1.DisabledValue {
			return true
		}
	}
	return false
}
