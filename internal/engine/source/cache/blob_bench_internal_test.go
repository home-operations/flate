package cache

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func incompressible(n int, seed uint64) []byte {
	b := make([]byte, n)
	x := seed
	for i := range b {
		x = x*6364136223846793005 + 1442695040888963407
		b[i] = byte(x >> 56)
	}
	return b
}

func mixedWindowPayload(seed uint64) []byte {
	payload := incompressible(4<<20, seed)
	manifests := syntheticManifests(200)
	const segment = 64 << 10
	for offset := 0; offset < len(payload); offset += 2 * segment {
		copy(payload[offset:offset+segment], manifests)
	}
	return payload
}

func syntheticManifests(docs int) []byte {
	var b strings.Builder
	for i := range docs {
		fmt.Fprint(
			&b,
			"---\n"+manifesttest.Manifests(
				&corev1.ConfigMap{
					Name:      "app-config-" + strconv.Itoa(i),
					Namespace: "flux-system",
					Labels: map[string]string{
						"app.kubernetes.io/name":                "app-" + strconv.Itoa(i),
						"app.kubernetes.io/instance":            "app-" + strconv.Itoa(i),
						"kustomize.toolkit.fluxcd.io/name":      "apps",
						"kustomize.toolkit.fluxcd.io/namespace": "flux-system",
					},
					Data: map[string]string{
						"KEY_ONE": "value-one-" + strconv.Itoa(i),
						"KEY_TWO": "value-two-" + strconv.Itoa(i),
						"CONFIG":  "server.host=example.local\nserver.port=8080\nlog.level=info\n",
					},
				},
			),
		)
	}
	return []byte(b.String())
}

func BenchmarkBlob_Put(b *testing.B) {
	c, err := New(b.Context(), b.TempDir())
	assert.NoError(b, err)

	b.Cleanup(func() { _ = c.Close() })
	payload := syntheticManifests(200)
	key := BlobKey{Content: "render-benchmark"}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		_, _, _, err := c.Blob(b.Context(), key, &Policy{MaxAge: 0}, producer(payload, &ocispec.Descriptor{}))
		assert.NoError(b, err)
	}
}

func BenchmarkBlob_PublishBatch(b *testing.B) {
	const count = 256
	root := b.TempDir()
	payload := syntheticManifests(1)
	b.ReportAllocs()
	for b.Loop() {
		c, err := New(b.Context(), root)
		assert.NoError(b, err)
		for i := range count {
			key := BlobKey{Content: fmt.Sprintf("render-benchmark-%d", i)}
			_, _, _, err = c.Blob(b.Context(), key, &Policy{}, producer(payload, &ocispec.Descriptor{}))
			assert.NoError(b, err)
		}
		assert.NoError(b, c.Close())
	}
}

func BenchmarkBlob_Get(b *testing.B) {
	c, err := New(b.Context(), b.TempDir())
	assert.NoError(b, err)

	b.Cleanup(func() { _ = c.Close() })
	payload := syntheticManifests(200)
	key := BlobKey{Content: "render-benchmark"}
	_, _, _, err = c.Blob(b.Context(), key, &Policy{MaxAge: 0}, producer(payload, &ocispec.Descriptor{}))
	assert.NoError(b, err)

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		r, _, _, err := c.Blob(b.Context(), key, &Policy{MaxAge: Forever}, nil)
		assert.NoError(b, err)

		stream, err := r.Open("content")
		assert.NoError(b, err)

		_, err = io.Copy(io.Discard, stream)
		closeErr := stream.Close()
		assert.FatalIf(b, err != nil || closeErr != nil, "read=%v, close=%v", err, closeErr)
	}
}

// Each operation is an eight-write batch; keys are reused to bound disk occupancy.
func BenchmarkBlob_PutParallel(b *testing.B) {
	const callers = 8
	c, err := New(b.Context(), b.TempDir())
	assert.NoError(b, err)

	b.Cleanup(func() { _ = c.Close() })
	keys := make([]BlobKey, callers)
	payloads := make([][]byte, callers)
	var batchBytes int64
	for i := range callers {
		keys[i] = BlobKey{Content: fmt.Sprintf("render-benchmark-%d", i)}
		payloads[i] = mixedWindowPayload(uint64(i + 1))
		batchBytes += int64(len(payloads[i]))
	}
	b.SetBytes(batchBytes)
	b.ReportAllocs()
	for b.Loop() {
		start := make(chan struct{})
		var ready, joined sync.WaitGroup
		ready.Add(callers)
		for i := range callers {
			joined.Go(func() {
				ready.Done()
				<-start
				_, _, _, err := c.Blob(
					b.Context(),
					keys[i],
					&Policy{MaxAge: 0},
					producer(payloads[i], &ocispec.Descriptor{}),
				)
				if err != nil {
					b.Error(err)
					return
				}
			})
		}
		ready.Wait()
		close(start)
		joined.Wait()
	}
	b.ReportMetric(callers, "writes/op")
}
