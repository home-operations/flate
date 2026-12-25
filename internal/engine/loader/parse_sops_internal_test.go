package loader

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestPrepare_UnreadableBeforeValidation(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	input := &manifest.Secret{
		Name:       "input",
		Namespace:  "apps",
		Data:       map[string]any{"SECRET": cipher},
		StringData: map[string]any{"EMPTY": ""},
	}
	doc := testutil.ObjectDocument(input)
	child, outcome, _ := Prepare(
		manifest.DocOccurrence{Document: doc},
		manifest.ParseDocOptions{RequiredIdentity: true},
	)
	assert.NoError(t, outcome.Err)
	s := store.New()
	s.AddDeclaration(
		store.Declaration{
			Obj:      child.Obj,
			Doc:      child.Doc,
			Role:     store.SuppliedDeclaration,
			Warnings: child.Warnings,
		},
	)
	data := s.ReferenceFacts(input.Named(), nil, manifest.NamedResource{}).Data
	result1, err := data.Value("SECRET")
	present := result1.Found
	assert.NoError(t, err)
	assert.Equal(t, present, true)
	assert.Equal(t, result1.Encrypted, true)
	result2, err := data.Value("EMPTY")
	empty, present := result2.Value, result2.Found
	assert.NoError(t, err)
	assert.Equal(t, present, true)
	assert.Equal(t, empty, "")
	assert.Equal(t, input.Data["SECRET"], any(cipher))
	assert.Equal(t, doc["data"].(map[string]any)["SECRET"], any(cipher))
	warnings := s.Warnings()
	assert.Equal(t, len(warnings), 0)
}

func TestInputCache_CiphertextHydration(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"Secret", "ConfigMap"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			owner, err := cache.New(t.Context(), t.TempDir())
			assert.NoError(t, err)
			defer func() { assert.NoError(t, owner.Close()) }()
			persistent := cache.RenderPersistenceDisabledReason() == ""
			assert.Equal(t, owner.CanPersistRenders(), persistent)
			doc := manifesttest.Document(
				manifesttest.ConfigMap("apps", "input", map[string]string{"PLAIN": "cGxhaW4="}),
			)
			if kind == "Secret" {
				doc = manifesttest.Document(
					&corev1.Secret{Name: "input", Namespace: "apps", Data: map[string][]byte{"PLAIN": []byte("plain")}},
				)
			}
			doc["data"].(map[string]any)["SECRET"] = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
			files := fstest.MapFS{
				"object.yaml": {Data: []byte(manifesttest.YAML(doc))},
			}
			var output string
			var warnings []manifest.Warning
			for _, regime := range []string{"cold", "warm"} {
				l := cachedFixtureLoader(t, root, files, owner)
				saved := l.documents.cache[filepath.Join(root, "object.yaml")].objects
				assert.Equal(t, len(saved), 1)
				assert.Equal(t, saved[0].payload != nil, persistent)
				assert.Equal(t, len(saved[0].Warnings), 0)
				occurrence, known := l.Occurrence(manifest.NamedResource{Kind: kind, Name: "input", Namespace: "apps"})
				assert.Equal(t, known, true)
				child, err := l.OccurrenceObject(t.Context(), &occurrence, nil)
				assert.NoError(t, err)
				assert.Diff(t, child.Warnings, saved[0].Warnings)
				data := child.Doc["data"].(map[string]any)
				_, present := data["SECRET"]
				assert.Equal(t, present, true)
				assert.Equal(t, data["SECRET"], any("ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"))
				assert.Equal(t, data["PLAIN"], any("cGxhaW4="))
				encoded, err := manifest.EncodeRender([]manifest.DocOccurrence{{Document: child.Doc}})
				assert.NoError(t, err)
				if regime == "cold" {
					output, warnings = string(encoded), child.Warnings
				} else {
					assert.Equal(t, string(encoded), output)
					assert.Diff(t, child.Warnings, warnings)
				}
				assert.NoError(t, l.PersistInputs(t.Context()))
				l.Close()
			}
		})
	}
}
