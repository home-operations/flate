package fluxgen

import (
	"net/http"
	"os"
	"path"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	"helm.sh/helm/v4/pkg/helmpath"
	"helm.sh/helm/v4/pkg/registry"
	repov1 "helm.sh/helm/v4/pkg/repo/v1"
	"oras.land/oras-go/v2/content"
	orasregistry "oras.land/oras-go/v2/registry"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

const (
	syncRegistryConfig = "@@inputs@@/" + registry.CredentialsFileBasename
	distributionRoot   = "/v2/"
	manifestRoute      = "manifests"
	contentType        = "Content-Type"
)

func (c *ChartOrigin) serveHTTP(tb testing.TB, plan *testfixture.Generated, namespace string) {
	tb.Helper()
	index := repov1.NewIndexFile()
	index.Generated = time.Unix(0, 0).UTC()
	add := func(filename, body string) {
		file := path.Join(c.Source.Name, filename)
		plan.Files[file] = body
		plan.Schema.Transport = append(plan.Schema.Transport, testfixture.Response{
			Host: c.host(), Method: http.MethodGet, Path: "/" + filename, Status: http.StatusOK, Body: file,
		})
	}
	for _, version := range c.Versions {
		chart := valueChart(c.Name, namespace, version, true)
		archive := testutil.ArchiveChart(tb, chart)
		assert.NoError(tb, index.MustAdd(chart.Metadata, archive.Name, c.url(), ""))
		add(archive.Name, string(archive.Data))
	}
	index.SortEntries()
	for _, entry := range index.Entries[c.Name] {
		entry.Created = index.Generated
	}
	add(helmpath.CacheIndexFile(""), manifesttest.YAML(index))
}

func serveRegistry(
	tb testing.TB,
	plan *testfixture.Generated,
	ref orasregistry.Reference,
	chart *chartv2.Chart,
) ocispec.Descriptor {
	tb.Helper()
	return serveImage(tb, plan, ref, testutil.PackImage(tb, chart.Metadata, testutil.ArchiveChart(tb, chart).Data))
}

func serveImage(
	tb testing.TB,
	plan *testfixture.Generated,
	ref orasregistry.Reference,
	image *testutil.RegistryImage,
) ocispec.Descriptor {
	tb.Helper()
	assert.NoError(tb, ref.Validate())
	registryCredentials(tb, plan, ref.Host())
	ctx := tb.Context()
	assert.NoError(tb, image.Store.Tag(ctx, image.Manifest, ref.Reference))
	tag, err := image.Store.Resolve(ctx, ref.Reference)
	assert.NoError(tb, err)
	respond := func(kind, id string, desc ocispec.Descriptor) {
		body, err := content.FetchAll(ctx, image.Store, desc)
		assert.NoError(tb, err)
		filename := path.Join(inputsDir, desc.Digest.Encoded())
		plan.Files[filename] = string(body)
		for _, method := range []string{http.MethodHead, http.MethodGet} {
			plan.Schema.Transport = append(plan.Schema.Transport, testfixture.Response{
				Host: ref.Host(), Method: method, Path: path.Join(distributionRoot, ref.Repository, kind, id),
				Status: http.StatusOK, Body: filename, Headers: map[string]string{
					contentType: desc.MediaType, "Docker-Content-Digest": desc.Digest.String(),
				},
			})
		}
	}
	respond(manifestRoute, ref.Reference, tag)
	respond(manifestRoute, image.Manifest.Digest.String(), image.Manifest)
	for _, blob := range image.Blobs {
		respond("blobs", blob.Digest.String(), blob)
	}
	return tag
}

func serveRegistryTags(
	tb testing.TB,
	plan *testfixture.Generated,
	ref orasregistry.Reference,
	tagsFile string,
) ocispec.Descriptor {
	tb.Helper()
	chart := &chartv2.Chart{
		Metadata: &chartv2.Metadata{
			APIVersion: chartv2.APIVersionV2,
			Name:       ref.Repository,
			Version:    "0.0.0-" + ref.Reference,
		},
	}
	result := serveRegistry(tb, plan, ref, chart)
	plan.Schema.Transport = append(plan.Schema.Transport, testfixture.Response{
		Host:    ref.Host(),
		Method:  http.MethodGet,
		Path:    path.Join(distributionRoot, ref.Repository, "tags/list"),
		Status:  http.StatusOK,
		Headers: map[string]string{contentType: "application/json"},
		Body:    tagsFile,
	})
	return result
}

func registryCredentials(tb testing.TB, plan *testfixture.Generated, host string) {
	tb.Helper()
	plan.Schema.Inputs = inputsDir
	body, err := os.ReadFile(testutil.AnonymousRegistry(tb, host))
	assert.NoError(tb, err)
	plan.Files[path.Join(inputsDir, registry.CredentialsFileBasename)] = string(body)
}
