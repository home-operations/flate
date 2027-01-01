package cache

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
)

func BenchmarkAcquire_GeneratedTree(b *testing.B) {
	c := cachetest.New(b, b.TempDir(), New)
	files := map[string]string{}
	for i := range 360 {
		files[fmt.Sprintf("apps/workload-%03d/cm.yaml", i)] = "apiVersion: v1\nkind: ConfigMap\n"
	}
	var buf bytes.Buffer
	testutil.WriteTar(b, &buf, files, 0o600)
	key := ArchiveKey{Content: "generated-tree", Policy: fixedPolicy}
	policy := &Policy{MaxAge: Forever}
	fill := producer(buf.Bytes(), &ocispec.Descriptor{})
	_, _, _, err := c.Acquire(b.Context(), key, policy, fill)
	assert.NoError(b, err)
	for b.Loop() {
		_, _, _, err := c.Acquire(b.Context(), key, policy, fill)
		assert.NoError(b, err)
	}
}

func BenchmarkAcquire_Warm(b *testing.B) {
	for _, backing := range []string{"memory", "disk"} {
		b.Run(backing, func(b *testing.B) {
			root := ""
			if backing == "disk" {
				root = b.TempDir()
			}
			c, err := New(b.Context(), root)
			assert.NoError(b, err)

			b.Cleanup(func() { _ = c.Close() })
			var buf bytes.Buffer
			testutil.WriteTar(b, &buf, map[string]string{"file": string(make([]byte, 4096))}, 0o600)
			key := ArchiveKey{Content: "source-benchmark"}
			input, _, _, err := c.Acquire(
				b.Context(),
				key,
				&Policy{MaxAge: time.Hour},
				producer(buf.Bytes(), &ocispec.Descriptor{}),
			)
			assert.NoError(b, err)

			b.Run("acquire", func(b *testing.B) {
				for b.Loop() {
					{
						_, _, _, err := c.Acquire(
							b.Context(),
							key,
							&Policy{MaxAge: time.Hour},
							func(context.Context, ProducerInput) (ProducerResult, error) {
								b.Fatal("warm acquisition called producer")
								return ProducerResult{}, nil
							},
						)
						assert.NoError(b, err)
					}
				}
			})
			b.Run("stat", func(b *testing.B) {
				for b.Loop() {
					_, err := fs.Stat(input, "file")
					assert.NoError(b, err)
				}
			})
			b.Run("open", func(b *testing.B) {
				for b.Loop() {
					file, err := input.Open("file")
					assert.NoError(b, err)
					{
						err := file.Close()
						assert.NoError(b, err)
					}
				}
			})
		})
	}
}
