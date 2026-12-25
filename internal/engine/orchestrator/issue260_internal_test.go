package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sourcev1beta2 "github.com/fluxcd/source-controller/api/v1beta2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	src "github.com/home-operations/flate/internal/engine/source"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

type fakeOCIFetcher struct{ localPath string }

func (f fakeOCIFetcher) Fetch(
	_ context.Context,
	_ manifest.BaseManifest,
	_ *store.ReadSet,
	_ *sourcecache.Policy,
) (src.PreparedFetch, error) {
	return src.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			return &store.SourceArtifact{
				Kind:      manifest.KindOCIRepository,
				URL:       "oci://example.test/homepage-config",
				LocalPath: f.localPath,
				Revision:  "test",
				Key:       "test",
				FS:        os.DirFS(f.localPath),
			}, nil
		},
	}, nil
}

// A newly admitted emitted consumer MUST admit its source before publication.
func TestIssue260_OCIRepoFetchedWhenConsumerJoinsKeepSetAtRuntime(t *testing.T) {
	t.Parallel()
	owner := manifesttest.KustomizationFrom(
		"flux-system",
		"cluster-apps",
		"./kubernetes/apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	owner.Spec.Interval.Duration = 10 * time.Minute
	owner.Spec.Prune = true
	owner.Spec.TargetNamespace = "default"
	clusterKS := "---\n" + manifesttest.Manifests(
		manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
		owner,
	)

	ownerOwner := manifesttest.KustomizationFrom(
		"",
		"homepage-config",
		"./kubernetes/apps/default/homepage/config",
		kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "homepage-config"},
	)
	ownerOwner.Spec.Interval.Duration = 10 * time.Minute
	ownerOwner.Spec.Prune = true
	homepage := manifesttest.KustomizationFrom(
		"",
		"homepage",
		"./kubernetes/apps/default/homepage",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	homepage.Spec.Interval.Duration = 10 * time.Minute
	homepage.Spec.Prune = true
	homepageKS := "---\n" +
		manifesttest.YAML(ownerOwner) + "---\n" +
		manifesttest.YAML(homepage)

	dir := t.TempDir()
	testutil.WriteFileAt(t, filepath.Join(dir, "kubernetes", "flux", "cluster", "ks.yaml"), clusterKS)
	testutil.WriteFileAt(t, filepath.Join(dir, "kubernetes", "apps", "default", "homepage", "ks.yaml"), homepageKS)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "default", "homepage", "repos", "ocirepository.yaml"),
		manifesttest.YAML(
			&sourcev1beta2.OCIRepository{
				Name: "homepage-config",
				Spec: sourcev1beta2.OCIRepositorySpec{
					Interval:  metav1.Duration{Duration: 10 * time.Minute},
					URL:       "oci://example.test/homepage-config",
					Reference: &sourcev1beta2.OCIRepositoryRef{Tag: "v1.0.0"},
				},
			},
		),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "default", "homepage", "config", "kustomization.yaml"),
		manifesttest.Resources(),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "default", "homepage", "app", "kustomization.yaml"),
		manifesttest.Resources(),
	)
	testutil.WriteFileAt(
		t,
		filepath.Join(dir, "kubernetes", "apps", "networking", "echo.yaml"),
		manifesttest.YAML(manifesttest.ConfigMap("", "echo", map[string]string{"msg": "hello"})),
	)

	o, err := newTestOrchestrator(t, Tree{
		Path: dir,
		ExternalChanges: detectChanges(
			t,
			[]string{"kubernetes/apps/networking/echo.yaml"},
			[]string{"kubernetes/apps/networking/echo.yaml"},
		),
	}, Config{Concurrency: 2})
	assert.FatalIf(t, err != nil, "New: %v", err)
	o.src.Fetchers[manifest.KindOCIRepository] = fakeOCIFetcher{localPath: dir}

	res, err := o.render(t.Context(), t)
	if err != nil {
		t.Logf("Render returned err: %v", err)
	}
	for id, info := range res.Failed {
		assert.ErrorIf(t, strings.Contains(info.String(), "artifact not found"),
			"issue #260 regressed: %s reports %s", id, info.String())
	}
}
