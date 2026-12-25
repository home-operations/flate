package cli

import (
	"net/http"
	"path/filepath"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	helmregistry "helm.sh/helm/v4/pkg/registry"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	ownedChartName    = "demo"
	ownedChartVersion = "0.1.0"
)

func newOwnedChartRegistry(t *testing.T) *testutil.ChartRegistry {
	t.Helper()
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	labels := map[string]string{"app": ownedChartName}
	workload := &appsv1.Deployment{
		Name: ownedChartName,
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: ownedChartName, Image: "example.invalid/" + ownedChartName + ":" + ownedChartVersion,
				}}},
			},
		},
	}
	registry := testutil.NewChartRegistry(t, []map[string]string{
		{
			ownedChartName + "/" + chartutil.ChartfileName: manifesttest.ChartMetadata(
				ownedChartName,
				ownedChartVersion,
			),
			ownedChartName + "/" + chartutil.TemplatesDir + "/object.yaml": manifesttest.YAML(workload),
		},
	}, false)
	previous, ok := http.DefaultTransport.(*http.Transport)
	assert.FatalIf(t, !ok, "registry fixture requires a concrete HTTP transport")
	transport := previous.Clone()
	transport.DialTLSContext = registry.TLS.DialContext
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previous })
	return registry
}

//nolint:paralleltest // The registry fixture replaces http.DefaultTransport and sets DOCKER_CONFIG.
func TestRun_DiffImages_OwnedOCIRepository(t *testing.T) {
	preservePersistenceNoticeState(t)
	registry := newOwnedChartRegistry(t)
	root := t.TempDir()
	const apps = "manifests/apps/demo/ks.yaml"
	const system = "flux-system"
	hour := metav1.Duration{Duration: time.Hour}
	owner := func(ns, name, dir string) *kustomizev1.Kustomization {
		ks := manifesttest.KustomizationFrom(ns, name, "./manifests/"+dir, manifesttest.GitSource("", system))
		ks.Spec.Interval, ks.Spec.Prune = hour, true
		if ns == "" {
			ks.Spec.SourceRef.Namespace, ks.Spec.TargetNamespace = system, ownedChartName
		}
		return ks
	}
	backend := owner("", "backend", "apps/demo/backend")
	frontend := owner("", "frontend", "apps/demo/frontend")
	frontend.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: backend.Name}}
	testutil.WriteFile(t, root, apps, manifesttest.Manifests(backend, frontend))
	settings := manifesttest.ConfigMap(system, "settings", map[string]string{"EXAMPLE": "value"})
	variables := owner(system, "vars", "vars")
	parent := owner(system, "apps", "apps")
	parent.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: variables.Name}}
	parent.Spec.PostBuild = manifesttest.SubstituteFrom(manifest.KindConfigMap, settings.Name)
	patch := &kustomizev1.Kustomization{Name: "unused", Namespace: "unused"}
	patch.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Group: helmv2.GroupVersion.Group, Kind: helmv2.HelmReleaseKind},
		Patch: manifesttest.MergePatch(&helmv2.HelmRelease{
			Name: patch.Name, Spec: helmv2.HelmReleaseSpec{Interval: metav1.Duration{Duration: 2 * time.Hour}},
		}),
	}}
	parent.Spec.Patches = []fluxpatch.Patch{{
		Target: &fluxpatch.Selector{Group: kustomizev1.GroupVersion.Group, Kind: kustomizev1.KustomizationKind},
		Patch:  manifesttest.MergePatch(patch),
	}}
	testutil.WriteFile(t, root, "manifests/cluster/ks.yaml", manifesttest.Manifests(variables, parent))
	testutil.WriteFile(t, root, variables.Spec.Path+"/settings.yaml", manifesttest.YAML(settings))
	testutil.WriteFile(t, root, backend.Spec.Path+"/config.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("", backend.Name, map[string]string{"example": "x"})))
	source := &sourcev1.OCIRepository{Name: frontend.Name, Spec: sourcev1.OCIRepositorySpec{
		URL:       registry.URL,
		Interval:  &hour,
		Reference: &sourcev1.OCIRepositoryRef{Tag: ownedChartVersion},
		LayerSelector: &sourcev1.OCILayerSelector{
			MediaType: helmregistry.ChartLayerMediaType,
			Operation: sourcev1.OCILayerCopy,
		},
	}}
	release := testutil.HelmRelease(
		frontend.Name,
		"",
		"",
		manifest.NamedResource{Kind: sourcev1.OCIRepositoryKind, Name: source.Name},
	)
	release.Spec.Interval = hour
	testutil.WriteFile(t, root, frontend.Spec.Path+"/source.yaml", manifesttest.YAML(source))
	testutil.WriteFile(t, root, frontend.Spec.Path+"/release.yaml", manifesttest.YAML(release))
	testutil.WriteFile(t, root, parent.Spec.Path+"/kustomization.yaml", manifesttest.Resources("./"+ownedChartName))
	testutil.WriteFile(
		t,
		root,
		parent.Spec.Path+"/"+ownedChartName+"/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{
			Namespace: ownedChartName, Resources: []string{"./ks.yaml"},
		}),
	)
	testutil.WriteFile(t, root, backend.Spec.Path+"/kustomization.yaml", manifesttest.Resources("./config.yaml"))
	testutil.WriteFile(
		t,
		root,
		frontend.Spec.Path+"/kustomization.yaml",
		manifesttest.Resources("./release.yaml", "./source.yaml"),
	)

	base := testutil.GitCommitAll(t, testutil.GitInit(t, root), "base", &git.CommitOptions{
		Author: &object.Signature{Name: "Fixture", Email: "fixture@example.test"},
	})
	backend.Spec.Interval.Duration *= 2
	testutil.WriteFile(t, root, apps, manifesttest.Manifests(backend, frontend))
	result := runCLI(t, "diff", "images", "--base", base.String(), "--path", filepath.Join(root, "manifests"),
		"--output", "json", "--no-progress", "--concurrency", "2", "--cache-dir", "")
	assert.ErrorIf(t, result.code != 0, "diff images exited %d:\n%s", result.code, result.stderr)
	assert.Equal(t, result.stdout, "[]\n")
	assert.Equal(t, result.stderr, "")
	assert.Equal(t, registry.Requests.Load() > 0, true)
}
