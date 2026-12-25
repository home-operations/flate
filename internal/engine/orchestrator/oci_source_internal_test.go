package orchestrator

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/schedule"
	src "github.com/home-operations/flate/internal/engine/source"

	"github.com/home-operations/flate/internal/testutil/assert"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/gitrepo"
	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type generatedOCIFetcher struct {
	root      string
	err       error
	fetched   atomic.Bool
	calls     atomic.Int64
	wantRetry sourcecache.RetryConfig
}

func (f *generatedOCIFetcher) Fetch(
	_ context.Context,
	obj manifest.BaseManifest,
	reads *store.ReadSet,
	policy *sourcecache.Policy,
) (src.PreparedFetch, error) {
	return src.PreparedFetch{
		Fetch: func(ctx context.Context, local *store.SourceArtifact) (*store.SourceArtifact, error) {
			if local != nil {
				return local, ctx.Err()
			}

			f.calls.Add(1)
			if reads == nil {
				return nil, fmt.Errorf("missing captured inputs")
			}
			if policy.Retry != f.wantRetry {
				return nil, fmt.Errorf("unexpected retry: %+v", policy.Retry)
			}
			if obj.Named().Name == "app" {
				f.fetched.Store(true)
			}
			if f.err != nil {
				return nil, f.err
			}
			location, err := gitrepo.Locate(ctx, f.root, f.root)
			if err != nil {
				return nil, err
			}
			directory, err := gittree.OpenDirectory(ctx, location)
			if err != nil {
				return nil, err
			}
			defer func() { _ = directory.Close() }()
			input := directory.Artifact()
			input.Kind, input.Digest, input.Provider = manifest.KindOCIRepository, "sha256:fixture", store.ProviderFetch
			return input, nil
		},
	}, nil
}

func TestRender_DeferredOCIArtifactRoot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		producer bool
		digest   bool
		badRoot  bool
		rootPath string
		fetchErr error
	}{
		{name: "missing"},
		{name: "produced", producer: true},
		{name: "digest_without_source_root", producer: true, digest: true},
		{name: "digest_with_source_root", producer: true, digest: true},
		{name: "digest_with_nested_source_root", producer: true, digest: true, rootPath: "nested/checkout"},
		{name: "tag_with_full_source_root", producer: true, rootPath: "."},
		{name: "tag_with_nested_source_root", producer: true, rootPath: "nested/checkout"},
		{name: "tag_with_missing_root", producer: true, badRoot: true},
		{name: "fetch_failed", producer: true, fetchErr: manifest.NewError(manifest.ErrFlux, nil, "fixture fetch failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderDeferredOCIArtifactRootCase(t, &tc)
		},
		)
	}
}

func testRenderDeferredOCIArtifactRootCase(t *testing.T, testCaseInput *struct {
	name string

	producer bool
	digest   bool
	badRoot  bool
	rootPath string
	fetchErr error
},
) {
	t.Helper()

	root, artifact := testutil.TempDir(t), t.TempDir()
	testutil.WriteManifests(
		t,
		root,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom(
			"flux-system",
			"consumer",
			"./payload",
			kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.OCIRepositoryKind, Name: "app"},
		),
	)
	var sourceRoots []string
	ref := &sourcev1.OCIRepositoryRef{Tag: "latest"}
	if testCaseInput.badRoot || testCaseInput.name == "digest_with_source_root" {
		sourceRoots = []string{"app=missing"}
	}
	if directory := testCaseInput.rootPath; directory != "" {
		sourceRoots = []string{"app=" + directory}
		testutil.WriteFile(t, root, directory+"/payload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			t,
			root,
			directory+"/payload/cm.yaml",
			manifesttest.ConfigMap("", "checkout-output", nil),
		)
	}
	if testCaseInput.digest {
		ref = &sourcev1.OCIRepositoryRef{Digest: "sha256:" + strings.Repeat("a", 64)}
	}
	if testCaseInput.producer {
		repo := &sourcev1.OCIRepository{
			Name:      "<< inputs.name >>",
			Namespace: "flux-system",
			Spec: sourcev1.OCIRepositorySpec{
				URL:       "oci://fixture.invalid/app",
				Interval:  &metav1.Duration{Duration: time.Hour},
				Reference: ref,
			},
		}
		testutil.WriteManifests(
			t,
			root,
			"flux/rs.yaml",
			&fluxopv1.ResourceSet{Name: "producer", Namespace: repo.Namespace, Spec: fluxopv1.ResourceSetSpec{
				Inputs:            []fluxopv1.ResourceSetInput{manifesttest.SetInput(map[string]any{"name": "app"})},
				ResourcesTemplate: manifesttest.YAML(repo),
			}},
		)
	}
	testutil.WriteFile(t, artifact, "payload/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, artifact, "payload/cm.yaml", manifesttest.ConfigMap("", "artifact-output", nil))
	retry := sourcecache.RetryConfig{Attempts: 2}
	o, err := newTestOrchestrator(
		t,
		Tree{Path: root + "/flux", RepoRoot: root},
		Config{SourceRoots: sourceRoots, SourceRetry: retry, CacheDir: t.TempDir(), Concurrency: 2},
	)
	assert.FatalIf(t, err != nil, "%v", err)
	f := &generatedOCIFetcher{root: artifact, err: testCaseInput.fetchErr, wantRetry: retry}
	o.src.Fetchers[manifest.KindOCIRepository] = f
	res, err := o.render(t.Context(), t)
	if testCaseInput.badRoot {
		assert.FatalIf(t, err == nil, "accepted late source with a missing directory")
		assert.Equal(t, f.fetched.Load(), false)
		assert.Equal(t, strings.Contains(err.Error(), "OCIRepository.source.toolkit.fluxcd.io/flux-system/app"), true)
		assert.Equal(t, strings.Contains(err.Error(), `local source path "missing"`), true)
		assert.Equal(t, strings.Contains(err.Error(), "--source-root"), false)
		return
	}
	assert.FatalIf(
		t,
		(err == nil) != (testCaseInput.producer && testCaseInput.fetchErr == nil),
		"Render error=%v",
		err,
	)
	id := testutil.KustomizationID("flux-system", "consumer")
	if testCaseInput.fetchErr != nil {
		o.ksc.ReconcileNode(t.Context(), id, manifest.DrainCascade, schedule.Result{})
		status, _ := o.store.GetStatus(id)
		if !f.fetched.Load() || status.Status != store.StatusFailed ||
			!strings.Contains(status.Message, "fixture fetch failed") ||
			strings.Contains(status.Message, "unknown OCI artifact root") {
			t.Fatalf("fetched=%t status=%+v", f.fetched.Load(), status)
		}
		return
	}
	status, _ := o.store.GetStatus(id)
	if !testCaseInput.producer {
		missing := manifest.NamedResource{
			Group:     manifest.SourceDomain,
			Kind:      manifest.KindOCIRepository,
			Namespace: "flux-system",
			Name:      "app",
		}
		if f.fetched.Load() || status.Status != store.StatusFailed ||
			slices.Contains(
				status.BlockedBy(),
				missing,
			) || !strings.Contains(status.Message, "path is not a directory") {
			t.Fatalf("fetched=%t status=%+v", f.fetched.Load(), status)
		}
		assert.FatalIf(
			t,
			len(outputByParent(res.Manifests)[id]) != 0,
			"%v",
			"missing source emitted consumer payload",
		)
		return
	}
	local := testCaseInput.rootPath != "" && !testCaseInput.digest
	docs := outputByParent(res.Manifests)[id]
	assert.Equal(t, f.fetched.Load(), !local)
	assert.Equal(t, status.Status, store.StatusReady)
	assert.FatalIf(t, len(docs) != 1, "expected one consumer document, got %v", docs)
	sourceID := manifest.NamedResource{
		Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "flux-system", Name: "app",
	}
	input, ok := o.store.GetArtifact(sourceID, store.ArtifactContent).(*store.SourceArtifact)
	assert.FatalIf(t, !ok || !input.Available(), "source was not published")
	output, provider := "artifact-output", store.ProviderFetch
	if local {
		assert.Equal(t, f.calls.Load(), int64(0))
		origin := filepath.Join(root, testCaseInput.rootPath)
		assert.Equal(t, input.LocalRoot, origin)
		if testCaseInput.rootPath == "." {
			assert.Equal(t, filepath.Clean(input.OriginPath(input.LocalPath)), origin)
			assert.Equal(t, input.Extent, store.ExtentInput)
		}
		output, provider = "checkout-output", store.ProviderAlias
	}
	assert.Equal(t, input.Provider, provider)
	assert.Equal(t, manifest.DocMetadata(docs[0]).Name, output)
}
