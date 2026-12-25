package orchestrator

import (
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testSuppliedSourceReference(t *testing.T, kind, mode string) {
	t.Helper()
	suppliedSourceReferenceFixtureResult1 := suppliedSourceReferenceFixture(t, kind)
	root, artifact, inputs := suppliedSourceReferenceFixtureResult1.root, suppliedSourceReferenceFixtureResult1.artifact, suppliedSourceReferenceFixtureResult1.declarations
	tree := Tree{Path: root, RepoRoot: root}
	if mode == "changed" {
		tree.ExternalChanges = detectChanges(t, []string{"consumer.yaml"}, []string{"consumer.yaml"})
	}
	id := manifest.NamedResource{Group: manifest.SourceDomain, Kind: kind, Namespace: "supply-only", Name: "external"}
	cfg := Config{Concurrency: 2, Supply: inputs}
	if mode == "selected all" {
		for info := range manifest.Kinds() {
			if info.Render {
				cfg.Selection.Roots = append(
					cfg.Selection.Roots,
					manifest.NamedResource{Group: info.Group, Kind: info.Kind},
				)
			}
		}
	}
	if mode == "selected reference" {
		cfg.Selection.Roots = []manifest.NamedResource{id}
	}
	o, err := newTestOrchestrator(t, tree, cfg)
	assert.NoError(t, err)
	fetcher := &countedChartFetcher{chart: artifact}
	charts := &sharedRepositoryFetcher{calls: map[manifest.NamedResource]int{}}
	if kind == manifest.KindHelmRepository || kind == manifest.KindHelmChart {
		o.src.Fetchers[manifest.KindHelmChart] = charts
	} else {
		o.src.Fetchers[kind] = fetcher
	}
	result, err := o.render(t.Context(), t)
	assert.NoError(t, err)
	if mode == "selected reference" {
		if len(result.Manifests) != 0 || fetcher.calls.Load() != 0 || len(charts.calls) != 0 {
			t.Fatal("reference produced output or acquired a source")
		}
	} else if kind == manifest.KindOCIRepository || kind == manifest.KindBucket {
		if fetcher.calls.Load() != 1 {
			t.Fatalf("acquisitions=%d", fetcher.calls.Load())
		}
	}
	assertSuppliedSourceReference(t, o, result, mode)
}

type suppliedReferenceFixture struct {
	root         string
	artifact     string
	declarations []store.Declaration
}

func suppliedSourceReferenceFixture(t *testing.T, kind string) suppliedReferenceFixture {
	t.Helper()
	root, artifact := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, artifact, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, artifact, "app/cm.yaml", manifesttest.ConfigMap("apps", "from-source", nil))
	const namespace = "supply-only"
	var consumer runtime.Object = manifesttest.KustomizationFrom("apps", "consumer", "./app", kustomizev1.CrossNamespaceSourceReference{Kind: kind, Name: "external", Namespace: namespace})
	var declarations []runtime.Object
	for _, name := range []string{"external", "unused"} {
		var object runtime.Object
		switch kind {
		case manifest.KindBucket:
			object = &sourcev1.Bucket{
				Name:      name,
				Namespace: namespace,
				Spec:      sourcev1.BucketSpec{Endpoint: "fixture.invalid", BucketName: "fixture"},
			}
		case manifest.KindHelmChart, manifest.KindHelmRepository:
			chart, repository := "chart", name
			if kind == manifest.KindHelmChart {
				chart, repository = name, "repository"
			}
			repo := &sourcev1.HelmRepository{
				Name:      repository,
				Namespace: namespace,
				Spec:      sourcev1.HelmRepositorySpec{URL: "https://fixture.invalid/charts"},
			}
			hc := &sourcev1.HelmChart{
				Name:      chart,
				Namespace: namespace,
				Spec: sourcev1.HelmChartSpec{
					Chart:   "demo",
					Version: "1.0.0",
					SourceRef: sourcev1.LocalHelmChartSourceReference{
						Kind: sourcev1.HelmRepositoryKind,
						Name: repository,
					},
				},
			}
			var extra runtime.Object
			object, extra = repo, hc
			if kind == manifest.KindHelmChart {
				object, extra = hc, repo
			}
			if name == "external" {
				declarations = append(declarations, extra)
				consumer = &helmv2.HelmRelease{
					Name:      "consumer",
					Namespace: "apps",
					Spec: helmv2.HelmReleaseSpec{
						Interval: metav1.Duration{Duration: time.Hour},
						ChartRef: &helmv2.CrossNamespaceSourceReference{
							Kind:      sourcev1.HelmChartKind,
							Name:      chart,
							Namespace: namespace,
						},
					},
				}
			}
		default:
			object = &sourcev1.OCIRepository{
				Name:      name,
				Namespace: namespace,
				Spec: sourcev1.OCIRepositorySpec{
					URL:       "oci://fixture.invalid/chart",
					Reference: &sourcev1.OCIRepositoryRef{Tag: "latest"},
				},
			}
		}
		declarations = append(declarations, object)
	}
	testutil.WriteManifests(t, root, "consumer.yaml", consumer)
	stream := manifesttest.Manifests(declarations...)
	inputs, err := loader.LoadDocuments(t.Context(), strings.NewReader(stream), "supply.yaml")
	assert.NoError(t, err)
	return suppliedReferenceFixture{root: root, artifact: artifact, declarations: inputs}
}
