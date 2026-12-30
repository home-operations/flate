package kustomize

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// BenchmarkRender_SmallKS measures the end-to-end Render call
// for a tiny single-resource kustomize tree. Reasonable upper bound on
// the per-KS cost in a real run.
func BenchmarkRender_SmallKS(b *testing.B) {
	src := b.TempDir()
	testutil.WriteFile(b, src, "kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(b, src, "cm.yaml", manifesttest.ConfigMap("ns", "smoke", map[string]string{"k": "v"}))

	cache := newTestTreeCache(b, "")

	rawSpec := parsedKS(b, manifesttest.Document(manifesttest.Kustomization("ns", "small", "./")))
	input := localSource(b, src)
	ctx := context.Background()
	req := RenderRequest{Source: input, Label: src, SubPath: ".", Spec: rawSpec}
	content := PrepareShape(&req, nil).Content()
	accepted := acceptBenchmarkRender(b, cache, &req, content)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, _, err := Render(ctx, cache, req, sourcecache.RetryConfig{})
		if err == nil {
			if recordErr := cache.owner.RecordRender(
				ctx,
				acceptanceForEmission(req.Spec.Named(), accepted, content),
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatalf("Render: %v", err)
		}
		if len(out) == 0 {
			b.Fatalf("empty render")
		}
	}
}

// BenchmarkRender_CacheHit measures read-set replay on a warm disk render cache.
func BenchmarkRender_CacheHit(b *testing.B) {
	src := b.TempDir()
	resources := make([]string, 0, 20)
	for i := range 20 {
		name := fmt.Sprintf("cm-%d", i)
		resources = append(resources, name+".yaml")
		testutil.WriteFile(b, src, "app/"+name+".yaml", cmYAML(name))
	}
	testutil.WriteFile(b, src, "app/kustomization.yaml", existingKustomization(resources...))
	cache := newTestTreeCache(b, b.TempDir())
	if sourcecache.RenderPersistenceDisabledReason() != "" {
		b.Skip("warm render benchmark requires eligible build metadata")
	}
	req := RenderRequest{
		Source:  localSource(b, src),
		Label:   src,
		SubPath: "app",
		Spec:    parsedKS(b, manifesttest.Document(manifesttest.Kustomization("ns", "cached", "./app"))),
	}
	ctx := b.Context()
	content := PrepareShape(&req, nil).Content()
	accepted := acceptBenchmarkRender(b, cache, &req, content)
	_, receipt2, err := Render(ctx, cache, req, sourcecache.RetryConfig{})
	if err == nil {
		if recordErr := cache.owner.RecordRender(
			ctx,
			sourcecache.RenderAcceptance{
				Sources: []manifest.SourceEvidence{},
				Owner:   req.Spec.Named(),
				Receipt: receipt2,
				Records: emptyRenderInventory,
				Content: content,
			},
		); recordErr !=
			nil {
			b.Fatal(recordErr)
		}
	}
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		out, _, err := Render(ctx, cache, req, sourcecache.RetryConfig{})
		if err == nil {
			if recordErr := cache.owner.RecordRender(
				ctx,
				acceptanceForEmission(req.Spec.Named(), accepted, content),
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("empty render")
		}
	}
}

// BenchmarkRender_DeepComponentStack measures Render against a
// KS whose kustomize tree pulls in 5 nested Components — the real cost
// pattern when a flux-system overlay stacks multiple shared component
// fragments.
func BenchmarkRender_DeepComponentStack(b *testing.B) {
	src := b.TempDir()
	const depth = 5

	// Root kustomization that pulls in level-0 as a component, which
	// chains down through ../level-1 ... level-(depth-1).
	testutil.WriteFile(
		b,
		src,
		"kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources:  []string{"cm.yaml"},
				Components: []string{"./components/level-" + "0"},
			},
		),
	)
	testutil.WriteManifests(b, src, "cm.yaml", manifesttest.ConfigMap("ns", "root", map[string]string{"k": "v"}))
	for i := range depth {
		base := fmt.Sprintf("components/level-%d", i)
		body := manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"./cm.yaml"},
			},
		)
		if i < depth-1 {
			body += manifesttest.YAML(types.Kustomization{Components: []string{"../level-" + strconv.Itoa(i+1)}})
		}
		testutil.WriteFile(b, src, base+"/kustomization.yaml", body)
		testutil.WriteManifests(
			b,
			src,
			base+"/cm.yaml",
			manifesttest.ConfigMap("ns", "cm-"+strconv.Itoa(i), map[string]string{"k": "v"}),
		)
	}

	cache := newTestTreeCache(b, "")

	rawSpec := parsedKS(b, manifesttest.Document(manifesttest.Kustomization("ns", "deep", "./")))
	input := localSource(b, src)
	ctx := context.Background()
	req := RenderRequest{Source: input, Label: src, SubPath: ".", Spec: rawSpec}
	content := PrepareShape(&req, nil).Content()
	accepted := acceptBenchmarkRender(b, cache, &req, content)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, _, err := Render(ctx, cache, req, sourcecache.RetryConfig{})
		if err == nil {
			if recordErr := cache.owner.RecordRender(
				ctx,
				acceptanceForEmission(req.Spec.Named(), accepted, content),
			); recordErr != nil {
				b.Fatal(recordErr)
			}
		}

		if err != nil {
			b.Fatalf("Render: %v", err)
		}
		if len(out) == 0 {
			b.Fatalf("empty render")
		}
	}
}

// BenchmarkRender_MultiKSPerRoot measures concurrent renders of distinct
// subPaths under the SAME source root — the bulk of a single-cluster repo,
// with private construction overlays over a shared read-only source.
func BenchmarkRender_MultiKSPerRoot(b *testing.B) {
	src := b.TempDir()
	const apps = 40
	for i := range apps {
		testutil.WriteFile(b, src, fmt.Sprintf("apps/app-%d/kustomization.yaml", i),
			manifesttest.Resources("cm.yaml"))
		testutil.WriteManifests(
			b,
			src,
			fmt.Sprintf("apps/app-%d/cm.yaml", i),
			manifesttest.ConfigMap("ns", "app-"+strconv.Itoa(i), map[string]string{"k": "v"}),
		)
	}

	cache := newTestTreeCache(b, "")
	input := localSource(b, src)
	ctx := context.Background()
	rawSpec := parsedKS(
		b,
		manifesttest.Document(
			&kustomizev1.Kustomization{Name: "multi", Namespace: "ns", Spec: kustomizev1.KustomizationSpec{}},
		),
	)

	content := PrepareShape(&RenderRequest{Source: input, Spec: rawSpec}, nil).Content()
	requests := make([]RenderRequest, apps)
	accepted := make([]*store.Emission, apps)
	for i := range apps {
		requests[i] = RenderRequest{Source: input, Label: src, SubPath: fmt.Sprintf("apps/app-%d", i), Spec: rawSpec}
		accepted[i] = acceptBenchmarkRender(b, cache, &requests[i], content)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var ctr atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := int(ctr.Add(1)) % apps
			out, _, err := Render(ctx, cache, requests[i], sourcecache.RetryConfig{})
			if err == nil {
				if recordErr := cache.owner.RecordRender(
					ctx,
					acceptanceForEmission(rawSpec.Named(), accepted[i], content),
				); recordErr != nil {
					b.Fatal(recordErr)
				}
			}

			if err != nil {
				b.Fatalf("Render: %v", err)
			}
			if len(out) == 0 {
				b.Fatalf("empty render")
			}
		}
	})
}

func BenchmarkRender_CacheHitConstructed(b *testing.B) {
	BenchmarkRender_CacheHit(b)
}

func acceptBenchmarkRender(b *testing.B, cache *TreeCache, incoming *RenderRequest, content any) *store.Emission {
	b.Helper()
	request := *incoming
	_, receipt, err := Render(b.Context(), cache, request, sourcecache.RetryConfig{})
	if err != nil {
		b.Fatal(err)
	}
	emission := acceptedEmission(b, request.Spec.Named(), receipt, content)
	if recordRenderErr := cache.owner.RecordRender(
		b.Context(),
		acceptanceForEmission(request.Spec.Named(), emission, content),
	); recordRenderErr != nil {
		b.Fatal(recordRenderErr)
	}
	_, receipt, err = Render(b.Context(), cache, request, sourcecache.RetryConfig{})
	if err != nil {
		b.Fatal(err)
	}
	return acceptedEmission(b, request.Spec.Named(), receipt, content)
}
