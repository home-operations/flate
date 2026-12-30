package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func widgetDefinition(scope apix.ResourceScope) *apix.CustomResourceDefinition {
	return &apix.CustomResourceDefinition{
		APIVersion: apix.SchemeGroupVersion.String(), Kind: manifest.KindCustomResourceDefinition,
		Name: "widgets.example.io",
		Spec: apix.CustomResourceDefinitionSpec{
			Group: "example.io", Scope: scope,
			Names: apix.CustomResourceDefinitionNames{Kind: "Widget", Plural: "widgets"},
		},
	}
}

func suppliedWidget(namespace string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("example.io/v1")
	obj.SetKind("Widget")
	obj.SetName("custom")
	obj.SetNamespace(namespace)
	obj.Object["spec"] = map[string]any{"payload": "retained"}
	return obj
}

func TestLoadSubstitutions_InputValidation(t *testing.T) {
	t.Parallel()
	const value = "private-fixture-value"
	sequence := manifesttest.YAML([]string{value})
	empty := "---\n" + manifesttest.YAML(nil) + "---\n\n"
	repeated, err := kyaml.Parse(manifesttest.YAML(map[string]string{"VALUE": value}))
	assert.NoError(t, err)
	repeated.YNode().Content = append(repeated.YNode().Content, repeated.YNode().Content...)
	duplicate, err := repeated.String()
	assert.NoError(t, err)

	malformed := func(obj runtime.Object, field string, replacement any) string {
		raw := manifesttest.Document(obj)
		if replacement == nil {
			delete(raw, field)
		} else {
			raw[field] = replacement
		}
		return manifesttest.YAML(raw)
	}
	cm := manifesttest.ConfigMap("apps", "external", map[string]string{"VALUE": value})
	secret := &corev1.Secret{Name: "auth", Namespace: "apps"}
	source := &sourcev1.GitRepository{Name: "source", Namespace: "apps"}
	broken := manifesttest.JSON(map[string][]string{"data": {value}}).Raw
	for _, tc := range []struct {
		name, body string
		ordinal    int
	}{
		{"scalar", manifesttest.YAML(value), 1},
		{"sequence", sequence, 1},
		{"ordinal after null", empty + "---\n" + sequence, 3},
		{"decoder error", string(broken[:len(broken)-2]), 1},
		{"duplicate YAML key", duplicate, 1},
		{"empty mapping", manifesttest.YAML(map[string]any{}), 1},
		{"invalid api", malformed(cm, "apiVersion", "example.io/v1/invalid"), 1},
		{"invalid Secret data", malformed(secret, "data", map[string]string{"password": value + "%%%"}), 1},
		{"invalid data bag", malformed(cm, "data", []string{value}), 1},
		{"missing apiVersion", malformed(cm, "apiVersion", nil), 1},
		{"missing kind", malformed(cm, "kind", nil), 1},
		{"custom kind missing namespace", manifesttest.Manifests(suppliedWidget(""), widgetDefinition(apix.NamespaceScoped)), 1},
		{"typed decoding error", malformed(source, "spec", map[string]string{"interval": value}), 1},
		{"missing namespace", manifesttest.Manifests(manifesttest.ConfigMap("", cm.Name, cm.Data)), 1},
		{"missing name", manifesttest.Manifests(manifesttest.ConfigMap(cm.Namespace, "", cm.Data)), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := substitutionInput(t, tc.body)
			c := commonFlags{supply: []string{path}}
			err := c.loadInputs(t.Context(), nil)
			assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "expected input error: %v", err)
			for _, text := range []string{path, fmt.Sprintf("document %d", tc.ordinal)} {
				assert.FatalIf(t, !strings.Contains(err.Error(), text), "missing %q in %v", text, err)
			}
			assert.FatalIf(
				t,
				strings.Contains(err.Error(), value),
				"%v",
				"input value leaked in error",
			)
		})
	}
	t.Run("unreadable", func(t *testing.T) {
		t.Parallel()
		c := commonFlags{supply: []string{filepath.Join(t.TempDir(), "absent.yaml")}}
		if err := c.loadInputs(t.Context(), nil); !errors.Is(err, manifest.ErrInput) {
			t.Fatalf("expected input error: %v", err)
		}
	})
	t.Run("canceled before unreadable file", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c := commonFlags{supply: []string{filepath.Join(t.TempDir(), "absent.yaml")}}
		if err := c.loadInputs(ctx, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation before file I/O: %v", err)
		}
	})
	t.Run("empty and null", func(t *testing.T) {
		t.Parallel()
		c := commonFlags{supply: []string{substitutionInput(t, empty)}}
		if err := c.loadInputs(t.Context(), nil); err != nil || len(c.suppliedObjects) != 0 {
			t.Fatalf("empty documents: %v", err)
		}
	})
}

func TestLoadSubstitutions_CustomScope(t *testing.T) {
	t.Parallel()
	object := suppliedWidget("")
	cluster := widgetDefinition(apix.ClusterScoped)
	namespaced := widgetDefinition(apix.NamespaceScoped)
	for _, tc := range []struct {
		name      string
		inputs    [][]runtime.Object
		namespace string
		wantErr   bool
	}{
		{name: "unknown scope", inputs: [][]runtime.Object{{object}}},
		{name: "cluster CRD first", inputs: [][]runtime.Object{{cluster, object}}},
		{name: "cluster CRD last", inputs: [][]runtime.Object{{object, cluster}}},
		{name: "cluster CRD in another file", inputs: [][]runtime.Object{{object}, {cluster}}},
		{name: "later CRD changes to cluster scope", inputs: [][]runtime.Object{{namespaced, object}, {cluster}}},
		{name: "later CRD changes to namespaced scope", inputs: [][]runtime.Object{{cluster, object}, {namespaced}}, wantErr: true},
		{name: "namespaced CRD in another file", inputs: [][]runtime.Object{{object}, {namespaced}}, wantErr: true},
		{name: "authored namespace", inputs: [][]runtime.Object{{suppliedWidget("apps")}, {namespaced}}, namespace: "apps"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var paths []string
			for _, input := range tc.inputs {
				paths = append(paths, substitutionInput(t, manifesttest.Manifests(input...)))
			}
			c := commonFlags{supply: paths}
			err := c.loadInputs(t.Context(), nil)
			if tc.wantErr {
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput), "missing namespace error: %v", err)
				return
			}
			assert.NoError(t, err)
			found := false
			for _, child := range c.suppliedObjects {
				id := child.Obj.Named()
				if id.Kind != "Widget" {
					continue
				}
				found = true
				assert.FatalIf(
					t,
					id.Namespace != tc.namespace || id.Name != "custom",
					"custom identity changed: %+v",
					id,
				)
			}
			assert.Equal(t, found, true)
		})
	}
}
