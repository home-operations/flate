package orchestrator

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"helm.sh/helm/v4/pkg/chart/common"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/helm"
	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/helmchart"
	"github.com/home-operations/flate/internal/engine/source/oci"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

const dynamicEmissionSourceURL = "https://example.test/cluster.git"

// The late provider depends on both optional readers completing. The emitted
// name is an input expression, so discovery cannot supply a producer edge.
func BenchmarkDirtyRerun_DynamicEmissionChain(b *testing.B) {
	root := b.TempDir()
	testutil.WriteFile(
		b,
		root,
		"kustomization.yaml",
		manifesttest.Resources("source.yaml", "consumer.yaml", "release.yaml", "sets.yaml"),
	)
	testutil.WriteFile(
		b,
		root,
		"source.yaml",
		manifesttest.YAML(
			manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
		),
	)
	consumerInput := dagOwner("consumer", "app", "")
	consumerInput.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "late-settings", Optional: true}},
	}
	testutil.WriteFile(b, root, "consumer.yaml", manifesttest.YAML(consumerInput))
	testutil.WriteFile(b, root, "app/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(
		b,
		root,
		"app/cm.yaml",
		manifesttest.ConfigMap("flux-system", "ks-output", map[string]string{"value": "${VALUE:=early}"}),
	)
	release := testutil.HelmRelease(
		"consumer",
		"flux-system",
		"charts/app",
		manifest.NamedResource{Kind: sourcev1.GitRepositoryKind, Name: "flux-system"},
	)
	release.Spec.Values = manifesttest.JSON(common.Values{"VALUE": "early"})
	release.Spec.ValuesFrom = []helmv2.ValuesReference{
		{Kind: "ConfigMap", Name: "late-settings", ValuesKey: "HELM_VALUES", Optional: true},
	}
	release.Spec.Interval.Duration = 0
	testutil.WriteManifests(b, root, "release.yaml", release)
	testutil.WriteFile(b, root, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
	template := manifesttest.ConfigMap("flux-system", "hr-output", map[string]string{"value": "HELM_VALUE"})
	testutil.WriteFile(
		b,
		root,
		"charts/app/templates/cm.yaml",
		strings.Replace(manifesttest.YAML(template), "HELM_VALUE", "{{ .Values.VALUE | quote }}", 1),
	)
	labels := map[string]string{"color": "blue"}
	out := manifesttest.ConfigMap(
		"flux-system",
		"<< inputs.name >>",
		map[string]string{
			"VALUE":       "<< inputs.VALUE >>",
			"HELM_VALUES": manifesttest.YAML(common.Values{"VALUE": "<< inputs.VALUE >>"}),
		},
	)
	emitter := selectedResources("flux-system", "emitter", labels, out)
	late := &fluxopv1.ResourceSetInputProvider{
		Name:      "late",
		Namespace: "flux-system",
		Labels:    labels,
		Spec: fluxopv1.ResourceSetInputProviderSpec{
			Type:          fluxopv1.InputProviderStatic,
			DefaultValues: manifesttest.SetInput(map[string]any{"name": "late-settings", "VALUE": "late"}),
		},
	}
	provider := &fluxopv1.ResourceSet{
		Name:      "late-provider",
		Namespace: "flux-system",
		Spec: fluxopv1.ResourceSetSpec{DependsOn: []fluxopv1.Dependency{
			{APIVersion: kustomizev1.GroupVersion.String(), Kind: manifest.KindKustomization, Name: "consumer"},
			{APIVersion: helmv2.GroupVersion.String(), Kind: manifest.KindHelmRelease, Name: "consumer"},
		}, ResourcesTemplate: manifesttest.YAML(late)},
	}
	testutil.WriteManifests(b, root, "sets.yaml", emitter, provider)
	benchmarkDirtyRerunDynamicEmissionChainSegment(b, &root)
}

func benchmarkDirtyRerunDynamicEmissionChainSegment(b *testing.B, root *string) {
	b.Helper()
	for _, workers := range []int{2, 16, runtime.NumCPU() * 4} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			benchmarkDirtyRerunDynamicEmissionChainCase(b, root, workers)
		})
	}
}

func benchmarkDirtyRerunDynamicEmissionChainCase(b *testing.B, root *string, workers int) {
	b.Helper()
	cfg := treeConfig{
		CacheDir: b.TempDir(), Concurrency: workers,
		Path:     *root,
		RepoRoot: *root,
		SelfURLs: []string{dynamicEmissionSourceURL},
	}
	assert.NoError(b, snapshotSubstitutions(&cfg.Config))
	var renders int64
	b.ReportAllocs()
	for b.Loop() {
		input, path, err := baseline.Directories{}.Admit(b.Context(), cfg.Path, cfg.RepoRoot, manifest.WorkScope{})
		if err != nil {
			b.Fatal(err)
		}
		owner, err := sourcecache.New(b.Context(), cfg.CacheDir)
		if err != nil {
			b.Fatal(err)
		}
		config, tree := cfg.Config, cfg.Tree
		config.Cache, config.Network, config.HelmClient = owner, new(source.Network), helm.NewClient(owner, nil)
		config.chartFetcher = helmchart.New(
			&oci.Fetcher{Cache: config.Cache, Network: config.Network, RegistryConfig: config.RegistryConfig},
			helmchart.Config{
				Cache:                      config.Cache,
				Network:                    config.Network,
				Concurrency:                config.Concurrency,
				DisableChartDigestTracking: config.HelmOptions.DisableChartDigestTracking,
			},
		)
		tree.Input, tree.Path = input, path
		o, constructionErr := newOrchestrator(b.Context(), new(config), new(tree), task.NewBounded(config.Concurrency))
		assert.NoError(b, constructionErr)
		if localErr := o.bootstrap(b.Context()); localErr != nil {
			b.Fatal(localErr)
		}
		var actualRenders atomic.Int64
		unsubRender := o.store.AddListener(
			store.EventArtifactUpdated,
			func(_ manifest.NamedResource, payload any) {
				if _, ok := payload.(*store.Emission); ok {
					actualRenders.Add(1)
				}
			},
			false,
		)
		err = o.run(b.Context())
		o.stop()
		config.Network.Close()
		err = errors.Join(err, owner.Close())
		unsubRender()
		if err != nil {
			b.Fatal(err)
		}
		if failed := o.store.FailedResources(); len(failed) != 0 {
			b.Fatalf("failed resources: %v", failed)
		}
		cm, ok := o.store.Get[*manifest.ConfigMap](
			manifest.NamedResource{
				Kind:      manifest.KindConfigMap,
				Namespace: "flux-system",
				Name:      "late-settings",
			},
		)
		if !ok || cm.Data["VALUE"] != "late" {
			b.Fatal("late input was not emitted")
		}
		renders += actualRenders.Load()
	}
	b.ReportMetric(float64(renders)/float64(b.N), "renders/op")
}
