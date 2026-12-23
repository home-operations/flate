package cache

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func BenchmarkSweep_RetireTags(b *testing.B) {
	const count = 256
	root := b.TempDir()
	data := []byte("payload")
	desc := content.NewDescriptorFromBytes("application/octet-stream", data)
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		store, err := oci.NewWithContext(b.Context(), filepath.Join(root, ociDir))
		assert.NoError(b, err)
		store.AutoSaveIndex = false
		assert.NoError(b, store.Push(b.Context(), desc, bytes.NewReader(data)))
		for i := range count {
			assert.NoError(b, store.Tag(b.Context(), desc, fmt.Sprintf("render-%064d", i)))
		}
		assert.NoError(b, store.SaveIndex())
		stamp := time.Now().Add(-24 * time.Hour)
		assert.NoError(b, os.Chtimes(filepath.Join(root, blobPath(desc.Digest)), stamp, stamp))
		b.StartTimer()
		result, err := Sweep(b.Context(), root, SweepOpts{MaxAge: time.Hour})
		assert.NoError(b, err)
		assert.Equal(b, len(result.Errors), 0)
		assert.Equal(b, len(result.Removed), count)
	}
}
