package resourceset_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/core/resourcesetinput"
	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestApplyDataOperations_CopyAndChecksum(t *testing.T) {
	t.Parallel()
	shared := manifesttest.Document(
		&corev1.ConfigMap{
			BinaryData: map[string][]byte{"bin": {1, 2}},
			Data:       map[string]string{"bin": "shadowed", "text": "value"},
			Name:       "shared",
			Namespace:  "sources",
		},
	)
	sourceSecret := manifesttest.Document(&corev1.Secret{
		Name: "shared", Namespace: "sources", Type: "example.test/custom",
		Data:       map[string][]byte{"KEY": []byte("base"), "OTHER": []byte("é"), "key": {0xff}},
		StringData: map[string]string{"KEY": "overlay"},
	})
	deployment := manifesttest.Document(&appsv1.Deployment{
		Annotations: map[string]string{
			fluxopv1.ChecksumFromAnnotation: " ConfigMap/apps/copied , Secret/apps/late, ,ConfigMap/apps/copied ",
		},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Annotations: map[string]string{
			fluxopv1.ChecksumFromAnnotation: "Secret/apps/late,ConfigMap/apps/copied,ConfigMap/apps/copied",
		}}},
	})
	mixed, _, err := unstructured.NestedFieldNoCopy(deployment, "metadata", "annotations")
	assert.NoError(t, err)
	reversed, _, err := unstructured.NestedFieldNoCopy(deployment, "spec", "template", "metadata", "annotations")
	assert.NoError(t, err)
	readable := map[string]any{fluxopv1.ChecksumFromAnnotation: "ConfigMap/apps/copied"}
	unavailable := map[string]any{
		fluxopv1.ChecksumFromAnnotation: "ConfigMap/apps/deferred,ConfigMap/apps/copied,ConfigMap/apps/deferred",
		fluxopv1.ChecksumAnnotation:     "stale",
	}
	empty := map[string]any{fluxopv1.ChecksumFromAnnotation: " , , "}
	unrelated := map[string]any{fluxopv1.ChecksumFromAnnotation: "bad input"}
	deployment["list"] = []any{map[string]any{"metadata": map[string]any{"annotations": readable}}}
	deployment["annotations"] = unrelated
	copyAnnotation := map[string]string{fluxopv1.CopyFromAnnotation: "sources/shared", "keep": "annotation"}
	copiedConfigMap := manifesttest.Document(&corev1.ConfigMap{
		Name: "copied", Namespace: "apps", Annotations: copyAnnotation, Labels: map[string]string{"keep": "label"},
		Data: map[string]string{"stale": "text"}, BinaryData: map[string][]byte{"stale": {0}},
	})
	copiedSecret := manifesttest.Document(&corev1.Secret{
		Name: "copied-secret", Namespace: "apps", Annotations: copyAnnotation,
		Data: map[string][]byte{"key": {0}, "keep": {0}}, StringData: map[string]string{"key": "stale"},
	})
	foreign := manifesttest.Document(&corev1.Secret{
		APIVersion: "example.test/v1", Kind: manifest.KindSecret, Namespace: "apps", Name: "late",
		Data: map[string][]byte{"key": []byte("base")}, StringData: map[string]string{"key": "overlaid"},
	})
	foreign["type"] = []any{"ignored"}
	docs := []map[string]any{
		deployment,
		{"metadata": map[string]any{"annotations": unavailable}},
		{"metadata": map[string]any{"annotations": empty}},
		manifesttest.Document(&corev1.ConfigMap{
			Namespace: "apps", Name: "deferred",
			Annotations: map[string]string{fluxopv1.ConvertKubeConfigFromAnnotation: "sources/managed"},
		}),
		copiedConfigMap,
		copiedSecret,
		manifesttest.Document(
			&corev1.Secret{Name: "late", Namespace: "apps", StringData: map[string]string{"key": "first"}},
		),
		foreign,
	}
	operations, err := resourcesetinput.CollectDataOperations(
		len(docs),
		func(i int) map[string]any { return docs[i] },
		false,
	)
	assert.NoError(t, err)
	external := make(map[resourcesetinput.ResourceKey]*values.SourceData)
	for _, doc := range []map[string]any{shared, sourceSecret} {
		id := resourcesetinput.Key(doc)
		parsed, parseErr := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
		assert.NoError(t, parseErr)
		data, readErr := values.ReadSourceData(id, parsed.Object.(manifest.Data))
		assert.NoError(t, readErr)
		external[id] = data
	}
	omitted, err := resourceset.ApplyDataOperations(docs, &operations, external)
	assert.NoError(t, err)
	assert.Diff(t, slices.Collect(operations.External()), []resourcesetinput.ResourceKey{
		{Kind: "ConfigMap", Namespace: "sources", Name: "shared"},
		{Kind: "Secret", Namespace: "sources", Name: "shared"},
	})
	assert.Diff(t, omitted, []resourcesetinput.ResourceKey{{Kind: "ConfigMap", Namespace: "apps", Name: "deferred"}})
	assert.Diff(t, copiedConfigMap["data"], shared["data"])
	assert.Diff(t, copiedConfigMap["binaryData"], shared["binaryData"])
	assert.Diff(
		t,
		copiedSecret["data"],
		map[string]any{"KEY": "YmFzZQ==", "OTHER": "w6k=", "keep": "AA==", "key": "/w=="},
	)
	assert.Diff(t, copiedSecret["stringData"], map[string]any{"KEY": "overlay"})
	assert.Diff(t, copiedSecret["type"], sourceSecret["type"])
	object := unstructured.Unstructured{Object: copiedConfigMap}
	assert.Equal(t, object.GetLabels()["keep"], "label")
	assert.Equal(t, object.GetAnnotations()["keep"], "annotation")
	assert.Equal(t, object.GetAnnotations()[fluxopv1.CopyFromAnnotation], "sources/shared")
	assert.Equal(
		t,
		mixed.(map[string]any)[fluxopv1.ChecksumAnnotation],
		"sha256:a68f6bc268d0b89a0112b0894b4225552444dc21cc2374a1d52975cee03fe412",
	)
	assert.Equal(
		t,
		reversed.(map[string]any)[fluxopv1.ChecksumAnnotation],
		"sha256:46ce6accc3e524a53567e48112d14cb0a8345985681c9a4aee11ed6cc313a113",
	)
	assert.Equal(
		t,
		readable[fluxopv1.ChecksumAnnotation],
		"sha256:f33753b59e741f11b8340365df780c9373eb13cb8d696f52a50edb418bb87951",
	)
	assert.Equal(
		t,
		empty[fluxopv1.ChecksumAnnotation],
		"sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	)
	assert.Equal(t, unavailable[fluxopv1.ChecksumAnnotation], nil)
	assert.Equal(t, unrelated[fluxopv1.ChecksumAnnotation], nil)

	t.Run("malformed destination data", func(t *testing.T) {
		t.Parallel()
		target := manifesttest.Document(
			&corev1.Secret{Name: "malformed", Namespace: "apps", Annotations: copyAnnotation},
		)
		target["data"] = "scalar"
		operations, err := resourcesetinput.CollectDataOperations(
			1,
			func(int) map[string]any { return target },
			false,
		)
		assert.NoError(t, err)
		_, err = resourceset.ApplyDataOperations([]map[string]any{target}, &operations, external)
		assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
	})
}

func TestApplyDataOperations_SecretType(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		target any
		want   string
	}{
		{name: "default", want: "Opaque"},
		{name: "explicit", target: "example.test/explicit", want: "example.test/explicit"},
		{name: "invalid", target: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			input := &manifest.Secret{Name: "empty", Namespace: "sources"}
			id := resourcesetinput.ResourceKey{Kind: "Secret", Namespace: input.Namespace, Name: input.Name}
			target := manifesttest.Document(
				&corev1.Secret{Annotations: map[string]string{fluxopv1.CopyFromAnnotation: "sources/empty"}},
			)
			if tc.target != nil {
				target["type"] = tc.target
			}
			docs := []map[string]any{target}
			operations, err := resourcesetinput.CollectDataOperations(
				len(docs),
				func(i int) map[string]any { return docs[i] },
				false,
			)
			assert.NoError(t, err)
			source, err := values.ReadSourceData(id, input)
			assert.NoError(t, err)
			_, err = resourceset.ApplyDataOperations(
				docs,
				&operations,
				map[resourcesetinput.ResourceKey]*values.SourceData{id: source},
			)
			if tc.want == "" {
				assert.Equal(t, errors.Is(err, manifest.ErrInput), true)
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, target["type"], tc.want)
			assert.Diff(t, target["stringData"], map[string]any{})
		})
	}
}

func TestApplyDataOperations_InvalidBase64UnderOverlay(t *testing.T) {
	t.Parallel()
	broken := manifesttest.Document(
		&corev1.Secret{Name: "broken", Namespace: "apps", StringData: map[string]string{"key": "clear"}},
	)
	broken["data"] = map[string]any{"key": "!"}
	docs := []map[string]any{
		{
			"metadata": map[string]any{
				"annotations": map[string]any{fluxopv1.ChecksumFromAnnotation: "Secret/apps/broken"},
			},
		},
		broken,
	}
	operations, err := resourcesetinput.CollectDataOperations(
		len(docs),
		func(i int) map[string]any { return docs[i] },
		false,
	)
	assert.NoError(t, err)
	_, err = resourceset.ApplyDataOperations(docs, &operations, nil)
	assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "got %v, want classified input error", err)
	assert.Equal(t, strings.Contains(err.Error(), `failed to decode base64 in Secret/apps/broken data["key"]`), true)
}
