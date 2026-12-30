package manifest

import (
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseDoc_PoolReuseConsistency(t *testing.T) {
	t.Parallel()
	hr := []byte(
		manifesttest.YAML(
			&helmv2.HelmRelease{
				Name:      "app",
				Namespace: "default",
				Spec: helmv2.HelmReleaseSpec{
					Chart: &helmv2.HelmChartTemplate{
						Spec: helmv2.HelmChartTemplateSpec{
							Chart:   "app-template",
							Version: "3.5.1",
							SourceRef: &helmv2.CrossNamespaceObjectReference{
								Kind:      sourcev1.HelmRepositoryKind,
								Name:      "bjw-s",
								Namespace: "flux-system",
							},
						},
					},
					Values: manifesttest.JSON(map[string]any{"replicas": 2, "env": map[string]any{"TZ": "UTC"}}),
				},
			},
		),
	)
	apps := manifesttest.KustomizationFrom("flux-system", "apps", "./apps", manifesttest.GitSource("", "flux-system"))
	apps.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"X": "y"}}
	ks := []byte(
		manifesttest.YAML(apps),
	)
	cm := []byte(
		manifesttest.YAML(manifesttest.ConfigMap("ns", "cm", map[string]string{"key1": "value1", "key2": "value2"})),
	)
	secret := manifesttest.YAML(
		&corev1.Secret{Name: "credentials", Namespace: "ns", Data: map[string][]uint8{"key": []byte("value")}},
	)
	deployment := &unstructured.Unstructured{Object: manifesttest.Document(&appsv1.Deployment{Name: "app"})}
	deployment.Object["spec"] = map[string]any{"value": "keep"}
	raw := manifesttest.YAML(deployment)
	for _, input := range []string{string(hr), string(ks), string(cm), secret, raw} {
		t.Run(DocKind(mustYAML(t, input)), func(t *testing.T) {
			t.Parallel()
			testParseDocPoolReuseConsistencyCase(t, &input)
		},
		)
	}

	for _, input := range []string{string(hr), string(ks), string(cm), secret, raw} {
		docs, err := decodeDocMaps(strings.NewReader(input))
		assert.NoError(t, err)
		doc := docs[0]
		delete(doc["metadata"].(map[string]any), "namespace")
		before := DeepCopyMap(doc)
		opts := ParseDocOptions{DefaultNamespace: "apps"}
		parsed, err := ParseDoc(doc, opts)
		obj, authoritative, changed := parsed.Object, parsed.Document, parsed.Changed
		assert.NoError(t, err)
		assert.Equal(t, obj.Named().Namespace, "apps")
		assert.Equal(t, changed, true)
		parsed2, err := ParseDoc(authoritative, opts)
		replay, retained, changed := parsed2.Object, parsed2.Document, parsed2.Changed
		assert.NoError(t, err)
		assert.Equal(t, replay.Named(), obj.Named())
		assert.Equal(t, changed, false)
		{
			next, err := decodeDocMaps(
				strings.NewReader(
					manifesttest.YAML(manifesttest.ConfigMap("other", "next", map[string]string{"key": "next"})),
				),
			)
			assert.NoError(t, err)
			_, err = ParseDoc(next[0], opts)
			assert.NoError(t, err)
			ReleaseDoc(next[0])
		}
		assert.Diff(t, doc, before)
		expected := DeepCopyMap(before)
		expected["metadata"].(map[string]any)["namespace"] = "apps"
		assert.Diff(t, authoritative, expected)
		assert.Diff(t, retained, expected)
		if obj, ok := obj.(*RawObject); ok {
			assert.Diff(t, obj.Spec, before["spec"])
		}
	}
}

func testParseDocPoolReuseConsistencyCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	docs, err := decodeDocMaps(strings.NewReader((*testCaseInput)))
	assert.NoError(t, err)
	parsed4, err := ParseDoc(docs[0], defaultParseDocOptions())
	obj := parsed4.Object
	assert.NoError(t, err)
	before := Fingerprint(obj)
	var projected map[string]any
	if k, ok := obj.(*Kustomization); ok {
		projected, err = k.RenderDocument()
		assert.NoError(t, err)
	}
	ReleaseDoc(docs[0])
	next, err := decodeDocMaps(
		strings.NewReader(manifesttest.YAML(manifesttest.ConfigMap("", "next", map[string]string{"key": "next"}))),
	)
	assert.NoError(t, err)
	ReleaseDoc(next[0])
	assert.Equal(t, Fingerprint(obj), before)
	switch v := obj.(type) {
	case *Kustomization:
		doc, err := v.RenderDocument()
		assert.NoError(t, err)
		assert.Diff(t, doc, projected)
		start := make(chan struct{})
		done := make(chan error, 2)
		for i := range 2 {
			changed := v.Clone()
			changed.Path = fmt.Sprintf("typed-%d", i)
			changed.PostBuild.Substitute["X"] = changed.Path
			go func() {
				<-start
				edited, renderDocumentErr := changed.RenderDocument()
				if renderDocumentErr == nil && edited["spec"].(map[string]any)["path"] != changed.Path {
					renderDocumentErr = fmt.Errorf("projection did not reflect typed path %q", changed.Path)
				}
				done <- renderDocumentErr
			}()
		}
		close(start)
		for range 2 {
			assert.NoError(t, <-done)
		}
		unchanged, err := v.RenderDocument()
		assert.NoError(t, err)
		assert.Diff(t, unchanged, projected)
		assert.Diff(t, doc, projected)
		assert.Equal(t, v.PostBuild.Substitute["X"], "y")
	case *ConfigMap:
		assert.Equal(t, v.Data["key1"], any("value1"))
	case *Secret:
		assert.Equal(t, v.Data["key"], any("dmFsdWU="))
	case *RawObject:
		assert.Equal(t, v.Spec["value"], any("keep"))
	}
}
