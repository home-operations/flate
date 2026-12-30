package krusty_test

import (
	"path/filepath"
	"strings"
	"testing"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/kustomize/api/types"

	appsv1 "k8s.io/api/apps/v1"

	fluxkustomize "github.com/fluxcd/pkg/kustomize"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/openapi"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func widget(items ...map[string]string) *unstructured.Unstructured {
	object := manifesttest.Document(
		&metav1.PartialObjectMetadata{APIVersion: "schema.example/v1", Kind: "Widget", Name: "app"},
	)
	object["spec"] = map[string]any{"items": items}
	return &unstructured.Unstructured{Object: object}
}

func buildWorkloads() string {
	deployment := &appsv1.Deployment{Name: "app"}
	deployment.Spec.Template.Spec.Containers = []corev1.Container{
		{Name: "main", Image: "nginx:1"},
		{Name: "sidecar", Image: "busybox:1"},
	}
	return manifesttest.Manifests(
		deployment,
		widget(
			map[string]string{"name": "first", "value": "old"},
			map[string]string{"name": "second", "value": "keep"},
		),
	)
}

func schemaConfig(schema map[string]string) string {
	deployment := &appsv1.Deployment{Name: "app"}
	deployment.Spec.Template.Spec.Containers = []corev1.Container{{Name: "main", Image: "nginx:2"}}
	return manifesttest.YAML(types.Kustomization{
		Resources: []string{"resources.yaml"}, OpenAPI: schema,
		Patches: []types.Patch{
			{Patch: manifesttest.YAML(deployment)},
			{Patch: manifesttest.YAML(widget(map[string]string{"name": "first", "value": "new"}))},
		},
	})
}

func widgetSchema() string {
	item := apix.JSONSchemaProps{
		Type:       "object",
		Properties: map[string]apix.JSONSchemaProps{"name": {Type: "string"}, "value": {Type: "string"}},
	}
	// The OpenAPI v2 patch extensions are absent from the API server's CRD schema types.
	items := map[string]any{
		"type":                         "array",
		"items":                        item,
		"x-kubernetes-patch-strategy":  "merge",
		"x-kubernetes-patch-merge-key": "name",
	}
	spec := map[string]any{"type": "object", "properties": map[string]any{"items": items}}
	definition := map[string]any{
		"type": "object",
		"x-kubernetes-group-version-kind": []metav1.GroupVersionKind{
			{Group: "schema.example", Version: "v1", Kind: "Widget"},
		},
		"properties": map[string]any{"spec": spec},
	}
	return string(
		manifesttest.JSON(map[string]any{"definitions": map[string]any{"schema.example.v1.Widget": definition}}).Raw,
	)
}

func buildFixture(t *testing.T) buildFiles {
	t.Helper()
	root := t.TempDir()
	resources, schema := buildWorkloads(), widgetSchema()
	configs := map[string]string{
		"plain":          schemaConfig(nil),
		"custom":         schemaConfig(map[string]string{"path": "schema.json"}),
		"nested":         manifesttest.Resources("../custom"),
		"default":        schemaConfig(map[string]string{"version": openapi.DefaultOpenAPI}),
		"unsupported":    schemaConfig(map[string]string{"version": "not-built-in"}),
		"unreadable":     schemaConfig(map[string]string{"path": "missing.json"}),
		"conflict":       schemaConfig(map[string]string{"path": "schema.json", "version": openapi.DefaultOpenAPI}),
		"ordinary-error": manifesttest.Resources("missing.yaml"),
		"resource-error": manifesttest.YAML(
			types.Kustomization{Resources: []string{"missing.yaml"}, OpenAPI: map[string]string{"path": "schema.json"}},
		),
		"parent-file": manifesttest.Resources("../shared.yaml"),
		"plugin": manifesttest.YAML(
			types.Kustomization{Resources: []string{"../shared.yaml"}, Transformers: []string{"transformer.yaml"}},
		),
	}
	for dir, config := range configs {
		testutil.WriteFile(t, root, dir+"/kustomization.yaml", config)
		testutil.WriteFile(t, root, dir+"/resources.yaml", resources)
		testutil.WriteFile(t, root, dir+"/schema.json", schema)
	}
	testutil.WriteManifests(t, root, "shared.yaml", manifesttest.ConfigMap("", "shared", nil))
	testutil.WriteManifests(
		t,
		root,
		"plugin/transformer.yaml",
		&metav1.PartialObjectMetadata{APIVersion: "schema.example/v1", Kind: "ExternalTransformer", Name: "external"},
	)
	for _, behavior := range []string{"create", "merge", "replace", "disabled"} {
		control := types.Kustomization{
			Resources:          []string{"../generator-base"},
			ConfigMapGenerator: []types.ConfigMapArgs{{Name: "settings", LiteralSources: []string{"new=value"}}},
			SecretGenerator:    []types.SecretArgs{{Name: "credentials", LiteralSources: []string{"token=synthetic"}}},
		}
		if behavior == "merge" || behavior == "replace" {
			control.ConfigMapGenerator[0].Behavior = behavior
			control.SecretGenerator[0].Behavior = behavior
		} else {
			control.Resources[0] = "../generator-base/pod.yaml"
		}
		if behavior == "disabled" {
			control.GeneratorOptions = &types.GeneratorOptions{DisableNameSuffixHash: true}
		}
		testutil.WriteFile(t, root, "generator-"+behavior+"/kustomization.yaml", manifesttest.YAML(control))
	}
	testutil.WriteFile(
		t,
		root,
		"generator-base/kustomization.yaml",
		manifesttest.Resources("configmap.yaml", "secret.yaml", "pod.yaml"),
	)
	testutil.WriteManifests(
		t,
		root,
		"generator-base/configmap.yaml",
		manifesttest.ConfigMap("", "settings", map[string]string{"original": "retained"}),
	)
	testutil.WriteManifests(
		t,
		root,
		"generator-base/secret.yaml",
		&corev1.Secret{Name: "credentials", Type: "Opaque", Data: map[string][]uint8{"original": []byte("synthetic")}},
	)
	testutil.WriteManifests(
		t,
		root,
		"generator-base/pod.yaml",
		&corev1.Pod{
			Name: "consumer",
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "app",
						Image: "example.test/app:v1",
						EnvFrom: []corev1.EnvFromSource{
							{ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "settings"}},
							{SecretRef: &corev1.SecretEnvSource{Name: "credentials"}},
						},
					},
				},
			},
		},
	)

	return buildFiles{fs: filesys.MakeFsOnDisk(), root: root}
}

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestBuild_BuiltinRetention(t *testing.T) {
	fixture := buildFixture(t)

	krusty.BuildMutex.Lock()
	defer krusty.BuildMutex.Unlock()
	openapi.ResetOpenAPI()
	defer openapi.ResetOpenAPI()

	first, err := krusty.Build(fixture.fs, filepath.Join(fixture.root, "plain"), false)
	assert.NoError(t, err)
	want, err := first.AsYaml()
	assert.NoError(t, err)
	meta := yaml.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"}
	definition := openapi.SchemaForResourceType(meta).Schema
	for _, dir := range []string{"plain", "ordinary-error"} {
		t.Run(dir, func(t *testing.T) {
			rm, buildErr := krusty.Build(fixture.fs, filepath.Join(fixture.root, dir), false)
			switch {
			case dir == "plain":

				assert.NoError(t, buildErr)
				got, asYamlErr := rm.AsYaml()
				assert.NoError(t, asYamlErr)
				assert.Diff(t, string(got), string(want))

			case buildErr == nil:

				t.Fatal("expected missing-resource error")
			}
			assert.Equal(t, openapi.SchemaForResourceType(meta).Schema, definition)
		})
	}

	openapi.ResetOpenAPI()
	custom, err := krusty.Build(fixture.fs, filepath.Join(fixture.root, "custom"), false)
	assert.NoError(t, err)
	got, err := custom.AsYaml()
	assert.NoError(t, err)
	for _, retained := range []string{"name: sidecar", "name: second"} {
		assert.ErrorIf(
			t,
			!strings.Contains(string(got), retained),
			"cold additive custom build lost %q:\n%s",
			retained,
			got,
		)
	}
}

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestBuild_FluxParity(t *testing.T) {
	fixture := buildFixture(t)

	cases := []struct {
		name    string
		failure string
	}{
		{"plain", ""},
		{"custom", ""},
		{"nested", ""},
		{"default", ""},
		{"unsupported", "not built in"},
		{"unreadable", "missing.json"},
		{"conflict", "cannot use both"},
		{"resource-error", "missing.yaml"},
		{"parent-file", ""},
		{"generator-create", ""},
		{"generator-merge", ""},
		{"generator-replace", ""},
		{"generator-disabled", ""},
		{"plugin", "external plugins disabled"},
	}
	krusty.BuildMutex.Lock()
	defer krusty.BuildMutex.Unlock()
	openapi.ResetOpenAPI()
	defer openapi.ResetOpenAPI()
	type result struct{ output, failure string }
	expected := make(map[string]result, len(cases))
	for _, tc := range cases {
		rm, err := fluxkustomize.Build(fixture.fs, filepath.Join(fixture.root, tc.name))
		if tc.failure != "" {
			assert.FatalIf(
				t,
				err == nil || !strings.Contains(err.Error(), tc.failure),
				"%s: expected Flux error containing %q, got %v",
				tc.name,
				tc.failure,
				err,
			)
			expected[tc.name] = result{failure: err.Error()}
			continue
		}
		assert.NoError(t, err)
		out, err := rm.AsYaml()
		assert.NoError(t, err)
		expected[tc.name] = result{output: string(out)}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			openapi.ResetOpenAPI()
			for _, dir := range []string{"plain", tc.name, "plain"} {
				rm, err := krusty.Build(fixture.fs, filepath.Join(fixture.root, dir), false)
				want := expected[dir]
				if want.failure != "" {
					assert.FatalIf(t, err == nil, "%s: expected error %q", dir, want.failure)
					assert.Equal(t, err.Error(), want.failure)
					assert.ErrorIf(
						t,
						!strings.Contains(err.Error(), tc.failure),
						"%s: expected error containing %q, got %v",
						dir,
						tc.failure,
						err,
					)
				} else {
					assert.NoError(t, err)
					out, err := rm.AsYaml()
					assert.NoError(t, err)
					assert.Diff(t, string(out), want.output)
				}
			}
		})
	}
}

//nolint:paralleltest // Tests mutate the process-wide OpenAPI schema and scope memo.
func TestBuild_PanicRecovery(t *testing.T) {
	fixture := buildFixture(t)

	testutil.WriteFile(
		t,
		fixture.root,
		"malformed/kustomization.yaml",
		schemaConfig(map[string]string{"path": "schema.json"}),
	)
	testutil.WriteFile(t, fixture.root, "malformed/resources.yaml", buildWorkloads())
	testutil.WriteFile(t, fixture.root, "malformed/schema.json", "{invalid")
	testutil.WriteFile(
		t,
		fixture.root,
		"invalid-object/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Namespace: "test", NamePrefix: "test", Resources: []string{"resource.yaml"}},
		),
	)
	testutil.WriteManifests(
		t,
		fixture.root,
		"invalid-object/resource.yaml",
		&metav1.PartialObjectMetadata{
			APIVersion: "invalid[value,kind:synthetic]",
			Kind:       "invalid[value,kind:synthetic]",
			Name:       "app",
		},
	)
	krusty.BuildMutex.Lock()
	defer krusty.BuildMutex.Unlock()
	openapi.ResetOpenAPI()
	defer openapi.ResetOpenAPI()
	expected := make(map[string]string)
	for _, dir := range []string{"malformed", "invalid-object"} {
		_, err := fluxkustomize.Build(fixture.fs, filepath.Join(fixture.root, dir))
		assert.FatalIf(
			t,
			err == nil || !strings.HasPrefix(err.Error(), "recovered from kustomize build panic:"),
			"%s: expected real Flux recovered panic, got %v",
			dir,
			err,
		)
		expected[dir] = err.Error()
	}
	for _, dir := range []string{"malformed", "invalid-object"} {
		t.Run(dir, func(t *testing.T) {
			openapi.ResetOpenAPI()
			definitions := openapi.Schema()
			_, err := krusty.Build(fixture.fs, filepath.Join(fixture.root, dir), false)
			assert.FatalIf(t, err == nil, "%v", "expected recovered panic")
			assert.Equal(t, err.Error(), expected[dir])
			assert.Equal(t, openapi.GetSchemaVersion(), openapi.DefaultOpenAPI)
			assert.Equal(t, len(definitions.Definitions), 0)
			_, err = krusty.Build(fixture.fs, filepath.Join(fixture.root, "plain"), false)
			assert.NoError(t, err)
			namespaced, found := openapi.IsNamespaceScoped(
				yaml.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"},
			)
			assert.Equal(t, found, true)
			assert.Equal(t, namespaced, true)
		})
	}
}

type buildFiles struct {
	fs   filesys.FileSystem
	root string
}
