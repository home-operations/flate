package loader

import (
	"fmt"
	"strings"
	"testing"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func BenchmarkProjectAuthored_SharedBootstrapPath(b *testing.B) {
	root := b.TempDir()
	testutil.WriteFile(b, root, "app/kustomization.yaml", manifesttest.Resources())
	var docs strings.Builder
	for i := range 64 {
		if i != 0 {
			docs.WriteString("---\n")
		}
		docs.WriteString(manifesttest.YAML(manifesttest.Kustomization("apps", fmt.Sprintf("peer-%d", i), "./app")))
	}
	testutil.WriteFile(b, root, "app/peers.yaml", docs.String())
	l := New(store.New())
	l.SourceRoot = root
	if _, err := l.Load(b.Context(), root, manifest.NamedResource{}, nil); err != nil {
		b.Fatal(err)
	}
	assert.NoError(b, l.Admit(b.Context(), root))
	if len(l.kustomizations()) != 64 || len(l.Kustomizations()) != 0 {
		b.Fatal("inactive bootstrap evidence missing or runnable")
	}
	b.ReportAllocs()
	for b.Loop() {
		if l.projectAuthored(root, nil) {
			b.Fatal("unchanged projection changed")
		}
	}
}
