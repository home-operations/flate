package diff

import (
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
)

// The copy flag is true only when every manifest on the side was deep-copied.
func normalizeDocs(docs []Doc, attrs, fields []string, hook func(map[string]any)) ([]Doc, bool) {
	if len(attrs) == 0 && len(fields) == 0 && hook == nil && !docsContainBinaryData(docs) {
		return docs, false
	}
	out := make([]Doc, len(docs))
	for i := range docs {
		out[i] = docs[i]
		out[i].Manifest = normalizeManifest(docs[i].Manifest, attrs, fields, hook)
	}
	return out, true
}

func normalizeManifest(m map[string]any, attrs, fields []string, hook func(map[string]any)) map[string]any {
	if m == nil {
		return nil
	}
	c := manifest.DeepCopyMap(m)
	manifest.StripResourceAttributes(c, attrs)
	manifest.StripResourceFields(c, fields)
	RedactBinaryData(c)
	if hook != nil {
		hook(c)
	}
	return c
}

// Empty binaryData maps also require normalization copies.
func docsContainBinaryData(docs []Doc) bool {
	for i := range docs {
		if _, ok := configMapBinaryData(docs[i].Manifest); ok {
			return true
		}
	}
	return false
}

// RedactBinaryData replaces ConfigMap binary values with their report summaries.
func RedactBinaryData(doc map[string]any) {
	binaryData, ok := configMapBinaryData(doc)
	if !ok {
		return
	}
	for k, v := range binaryData {
		binaryData[k] = binaryDataSummary(v)
	}
}

func configMapBinaryData(m map[string]any) (map[string]any, bool) {
	if manifest.DocKind(m) != manifest.KindConfigMap {
		return nil, false
	}
	bd, ok := m["binaryData"].(map[string]any)
	return bd, ok
}

const (
	binaryDataRawSummaryFormat = "<redacted binary data: %d base64 chars sha256:%s>"
	binaryDataSummaryFormat    = "<redacted binary data: %d bytes sha256:%s>"
)

func binaryDataSummary(v any) string {
	s, ok := v.(string)
	if !ok {
		return "<redacted binary data>"
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(s))
	if err != nil {
		return fmt.Sprintf(binaryDataRawSummaryFormat, len(s), manifest.SHA256Hex([]byte(s))[:16])
	}
	return fmt.Sprintf(binaryDataSummaryFormat, len(decoded), manifest.SHA256Hex(decoded)[:16])
}
