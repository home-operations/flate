package helm

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/kustomize"
	"helm.sh/helm/v4/pkg/action"
	chartcommon "helm.sh/helm/v4/pkg/chart/common"
	"sigs.k8s.io/kustomize/kyaml/filesys"
	"sigs.k8s.io/kustomize/kyaml/openapi"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"

	kustomizestate "github.com/home-operations/flate/internal/engine/kustomize/krusty"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestNewPostRenderer_NilWhenNoKustomize(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		renderers []helmv2.PostRenderer
		usable    bool
	}{
		{name: "empty"},
		{name: "without Kustomize", renderers: []helmv2.PostRenderer{{}}},
		{name: "with Kustomize", renderers: []helmv2.PostRenderer{{Kustomize: &helmv2.Kustomize{}}}, usable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pr := newPostRenderer(tc.renderers)
			assert.Equal(t, pr != nil, tc.usable)
			hr := &manifest.HelmRelease{PostRenderers: tc.renderers}
			inst, _ := newInstallAction(
				new(action.Configuration),
				hr,
				Options{},
				chartcommon.DefaultCapabilities.Copy(),
			)
			assert.Equal(t, inst.PostRenderer != nil, tc.usable)
		})
	}
}

func TestKustomizePostRenderer_PatchAppliesToHelmOutput(t *testing.T) {
	t.Parallel()
	in := bytes.NewBufferString(
		manifesttest.Manifests(manifesttest.ConfigMap("default", "app", map[string]string{"greeting": "hello"})),
	)
	pr := newPostRenderer([]helmv2.PostRenderer{{
		Kustomize: &helmv2.Kustomize{
			Patches: []kustomize.Patch{{
				Patch: manifesttest.JSONPatch("replace", "/data/greeting", "bonjour"),
				Target: &kustomize.Selector{
					Kind: "ConfigMap",
					Name: "app",
				},
			}},
		},
	}})
	assert.FatalIf(t, pr == nil, "%s", "expected non-nil post renderer")
	out, err := pr.Run(in)
	assert.FatalIf(t, err != nil, "Run: %v", err)
	got := out.String()
	assert.ErrorIf(t, !strings.Contains(got, "greeting: bonjour"), "patch not applied:\n%s", got)
}

//nolint:paralleltest // A recovered kustomize panic resets the process-wide OpenAPI schema.
func TestKustomizePostRenderer_RecoversKustomizePanic(t *testing.T) {
	pr := newPostRenderer([]helmv2.PostRenderer{{
		Kustomize: &helmv2.Kustomize{
			Patches: []kustomize.Patch{{
				Patch:  manifesttest.JSONPatch("add", "/metadata/labels", map[string]string{"app": "demo"}),
				Target: &kustomize.Selector{Name: "app"},
			}},
		},
	}})
	assert.FatalIf(t, pr == nil, "%s", "expected non-nil post renderer")
	out, err := pr.Run(bytes.NewBufferString(
		manifesttest.Manifests(
			&metav1.PartialObjectMetadata{
				APIVersion: "invalid[value,kind:synthetic]",
				Kind:       "invalid[value,kind:synthetic]",
				Name:       "app",
			},
		),
	))
	assert.FatalIf(t, out != nil, "Run output = %q, want nil", out)
	assert.FatalIf(t, err == nil, "%s", "Run: expected the recovered kustomize panic")
	assert.Equal(
		t,
		err.Error(),
		"postRenderer: kustomize build: recovered from kustomize build panic: "+
			"number of previous names, number of previous namespaces, number of previous kinds not equal",
	)
}

//nolint:paralleltest // The test holds the process-wide build mutex.
func TestKustomizePostRenderer_HoldsBuildMutex(t *testing.T) {
	pr := newPostRenderer([]helmv2.PostRenderer{{
		Kustomize: &helmv2.Kustomize{
			Patches: []kustomize.Patch{{
				Patch:  manifesttest.JSONPatch("replace", "/data/greeting", "bonjour"),
				Target: &kustomize.Selector{Kind: "ConfigMap", Name: "app"},
			}},
		},
	}})
	assert.FatalIf(t, pr == nil, "%s", "expected non-nil post renderer")
	in := bytes.NewBufferString(
		manifesttest.Manifests(manifesttest.ConfigMap("default", "app", map[string]string{"greeting": "hello"})),
	)

	kustomizestate.BuildMutex.Lock()
	done := make(chan struct{})
	go func() {
		_, _ = pr.Run(in)
		close(done)
	}()
	select {
	case <-done:
		kustomizestate.BuildMutex.Unlock()
		t.Fatal("post-render completed while BuildMutex was held: it does not serialize on the shared krusty lock")
	case <-time.After(300 * time.Millisecond):
	}
	kustomizestate.BuildMutex.Unlock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("post-render did not complete after releasing BuildMutex")
	}
}

func TestKustomizePostRenderer_ImageOverride(t *testing.T) {
	t.Parallel()
	input := manifesttest.YAML(
		&appsv1.Deployment{
			Name:      "app",
			Namespace: "default",
			Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx:1.19"}}},
				},
			},
		},
	)
	fs := filesys.MakeFsInMemory()
	assert.NoError(t, fs.WriteFile("/kustomization.yaml", []byte(manifesttest.Resources("deployment.yaml"))))
	assert.NoError(t, fs.WriteFile("/deployment.yaml", []byte(input)))
	kustomizestate.BuildMutex.Lock()
	openapi.ResetOpenAPI()
	definition := openapi.SchemaForResourceType(
		yaml.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"},
	).Schema
	kustomizestate.BuildMutex.Unlock()
	t.Cleanup(func() {
		kustomizestate.BuildMutex.Lock()
		defer kustomizestate.BuildMutex.Unlock()
		openapi.ResetOpenAPI()
	})
	pr := newPostRenderer([]helmv2.PostRenderer{{
		Kustomize: &helmv2.Kustomize{
			Images: []kustomize.Image{{Name: "nginx", NewTag: "1.25"}},
		},
	}})
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 2 {
		wg.Go(func() {
			<-start
			for range 4 {
				if worker == 0 {
					testPostRendererOriginalImage(t, fs)
				} else {
					out, err := pr.Run(bytes.NewBufferString(input))
					if err != nil {
						t.Errorf("Run: %v", err)
					} else if !strings.Contains(out.String(), "nginx:1.25") {
						t.Errorf("image not overridden:\n%s", out.String())
					}
				}
				kustomizestate.BuildMutex.Lock()
				assert.Equal(
					t,
					openapi.SchemaForResourceType(
						yaml.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"},
					).Schema,
					definition,
				)
				kustomizestate.BuildMutex.Unlock()
			}
		})
	}
	close(start)
	wg.Wait()
}

func testPostRendererOriginalImage(t *testing.T, fs filesys.FileSystem) {
	t.Helper()

	kustomizestate.BuildMutex.Lock()
	rm, err := kustomizestate.Build(fs, "/", false)
	if err != nil {
		t.Errorf("Build: %v", err)
	} else {
		out, err := rm.AsYaml()
		assert.ErrorIf(
			t,
			err != nil || !strings.Contains(string(out), "nginx:1.19"),
			"Build output: %s; error: %v",
			out,
			err,
		)
	}
	kustomizestate.BuildMutex.Unlock()
}
