package testutil

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"helm.sh/helm/v4/pkg/helmpath"
	repov1 "helm.sh/helm/v4/pkg/repo/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"helm.sh/helm/v4/pkg/chart/common"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"helm.sh/helm/v4/pkg/registry"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"oras.land/oras-go/v2"
	"oras.land/oras-go/v2/content/memory"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/credentials"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// HelmIndexPath returns the endpoint at the root of the test chart server.
func HelmIndexPath() string { return "/" + helmpath.CacheIndexFile("") }

// IndexedChart keeps the advertised location separate from the artifact content.
func IndexedChart(name, version, location, digest string) *repov1.ChartVersion {
	if location == "" {
		location = name + "-" + version + ".tgz"
	}
	return &repov1.ChartVersion{
		Metadata: &chartv2.Metadata{Name: name, Version: version}, URLs: []string{location}, Digest: digest,
	}
}

// HelmIndex fixes timestamps because equal repository snapshots must have equal bytes.
func HelmIndex(charts ...*repov1.ChartVersion) string {
	index := repov1.NewIndexFile()
	index.Generated = time.Time{}
	for _, chart := range charts {
		index.Entries[chart.Name] = append(index.Entries[chart.Name], chart)
	}
	return manifesttest.YAML(index)
}

// HelmRelease uses a chart reference for artifacts and a source-relative chart for repositories.
func HelmRelease(name, namespace, chart string, source manifest.NamedResource) *helmv2.HelmRelease {
	r := &helmv2.HelmRelease{
		Name: name, Namespace: namespace,
		Spec: helmv2.HelmReleaseSpec{Interval: metav1.Duration{Duration: time.Minute}},
	}
	if source.Kind == sourcev1.OCIRepositoryKind || source.Kind == manifest.KindExternalArtifact {
		r.Spec.ChartRef = &helmv2.CrossNamespaceSourceReference{
			Kind:      source.Kind,
			Name:      source.Name,
			Namespace: source.Namespace,
		}
	} else {
		r.Spec.Chart = &helmv2.HelmChartTemplate{Spec: helmv2.HelmChartTemplateSpec{
			Chart: chart,
			SourceRef: &helmv2.CrossNamespaceObjectReference{
				Kind:      source.Kind,
				Name:      source.Name,
				Namespace: source.Namespace,
			},
		}}
	}
	return r
}

// ArchiveChart pins member timestamps so a chart has one digest across replays.
func ArchiveChart(tb testing.TB, chart *chartv2.Chart) common.File {
	tb.Helper()
	chart.StampModTimes(time.Unix(0, 0).UTC())
	filename, err := chartutil.Save(chart, tb.TempDir())
	assert.NoError(tb, err)
	body, err := os.ReadFile(filename)
	assert.NoError(tb, err)
	return common.File{Name: filepath.Base(filename), Data: body}
}

// AnonymousRegistry disables ORAS native credential discovery by supplying an explicit empty entry.
func AnonymousRegistry(tb testing.TB, host string) string {
	tb.Helper()
	filename := filepath.Join(tb.TempDir(), "config.json")
	store, err := credentials.NewFileStore(filename)
	assert.NoError(tb, err)
	assert.NoError(tb, store.Put(tb.Context(), host, auth.EmptyCredential))
	return filename
}

// RegistryImage keeps the packed manifest and its addressed blobs in one offline store.
type RegistryImage struct {
	Store    *memory.Store
	Manifest ocispec.Descriptor
	Blobs    []ocispec.Descriptor
}

// PackImage uses the generic OCI media types for a plain source archive and Helm's for a chart.
func PackImage(tb testing.TB, metadata *chartv2.Metadata, archive []byte) *RegistryImage {
	tb.Helper()
	configType, layerType := ocispec.MediaTypeImageConfig, ocispec.MediaTypeImageLayerGzip
	var value any = ocispec.ImageConfig{}
	if metadata != nil {
		value = metadata
		configType, layerType = registry.ConfigMediaType, registry.ChartLayerMediaType
	}
	cfg, err := json.Marshal(value)
	assert.NoError(tb, err)
	store := memory.New()
	ctx := tb.Context()
	config, err := oras.PushBytes(ctx, store, configType, cfg)
	assert.NoError(tb, err)
	layer, err := oras.PushBytes(ctx, store, layerType, archive)
	assert.NoError(tb, err)
	image, err := oras.PackManifest(ctx, store, oras.PackManifestVersion1_1, "", oras.PackManifestOptions{
		ConfigDescriptor: &config, Layers: []ocispec.Descriptor{layer},
		ManifestAnnotations: map[string]string{ocispec.AnnotationCreated: time.Unix(0, 0).UTC().Format(time.RFC3339)},
	})
	assert.NoError(tb, err)
	return &RegistryImage{Store: store, Manifest: image, Blobs: []ocispec.Descriptor{config, layer}}
}
