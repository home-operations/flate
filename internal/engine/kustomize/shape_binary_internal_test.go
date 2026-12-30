package kustomize

import (
	"bytes"
	"encoding/json"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestShape_BinarySubstitutionFraming(t *testing.T) {
	t.Parallel()
	config := func(data map[string]string) map[string]any {
		doc := manifesttest.Document(manifesttest.ConfigMap("", "", data))
		delete(doc, "metadata")
		return doc
	}
	const cipher = "ENC[AES256_GCM,data:$TOKEN,iv:y,tag:z,type:str]"
	binaryKey := config(map[string]string{"TOKEN": cipher})
	binaryKey["\xff"] = "binary"
	shapedKey := config(map[string]string{"TOKEN": cipher})
	shapedKey["�"] = "binary"
	for _, tc := range []struct {
		name            string
		decoded, shaped map[string]any
		prepared        bool
	}{
		{
			name:    "binary opaque dollar",
			decoded: config(map[string]string{"TOKEN": "ENC[AES256_GCM,data:\xff$TOKEN,iv:y,tag:z,type:str]"}),
			shaped:  config(map[string]string{"TOKEN": "ENC[AES256_GCM,data:�$$TOKEN,iv:y,tag:z,type:str]"}), prepared: true,
		},
		{
			name:    "binary value with opaque dollar",
			decoded: config(map[string]string{"TOKEN": cipher, "RAW": "\xff"}),
			shaped:  config(map[string]string{"TOKEN": cipher, "RAW": "�"}), prepared: true,
		},
		{name: "binary key normalization", decoded: binaryKey, shaped: shapedKey, prepared: true},
		{name: "binary without projected syntax", decoded: config(map[string]string{"RAW": "\xff"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The native YAML codec emits !!binary for non-UTF-8 input before JSON normalizes it.
			input, err := yaml.Marshal(tc.decoded)
			assert.NoError(t, err)
			docs, err := manifest.DecodeDocs(bytes.NewReader(input), manifest.RequiredDocuments)
			assert.NoError(t, err)
			assert.FatalIf(t, len(docs) != 1, "decoded %d documents", len(docs))
			assert.NoError(t, docs[0].Err)
			assert.Diff(t, docs[0].Document, tc.decoded)
			data, err := values.SubstitutionDocument(docs[0], true)
			assert.NoError(t, err)
			assert.Equal(t, data != nil, tc.prepared)
			names := values.SubstitutionNames(data)
			assert.Equal(t, names != nil, true)
			assert.Equal(t, len(names), 0)
			assert.Diff(t, docs[0].Document, tc.decoded)
			ks := &manifest.Kustomization{PostBuild: &kustomizev1.PostBuild{
				Substitute: map[string]string{"OTHER": "readable"},
			}}
			shape := PrepareShape(&RenderRequest{Spec: ks}, docs)
			assert.NoError(t, shape.Apply(t.Context(), ShapeOptions{Strict: true}))
			want := tc.shaped
			if want == nil {
				want = tc.decoded
			}
			assert.Diff(t, docs[0].Document, want)
			encoded, err := json.Marshal(docs[0].Document)
			assert.NoError(t, err)
			assert.Equal(t, string(encoded), string(manifesttest.JSON(want).Raw))
			assert.Equal(t, docs[0].Ordinal, 0)
			assert.Equal(t, len(docs[0].ConsumedUnreadable), 0)
		})
	}
}
