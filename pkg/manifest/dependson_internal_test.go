package manifest

import (
	"testing"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseDoc_DependsOnNames(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", "${PREFIX:-}"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			consumer := manifesttest.Kustomization("", "consumer", "")
			consumer.Spec.DependsOn = []fluxmeta.DependencyReference{{Name: name}}
			doc := manifesttest.Document(consumer)
			_, err := ParseDoc(doc, ParseDocOptions{})
			assert.FatalIf(t, (err != nil) != (name == ""), "authored dependency %q: err=%v", name, err)
		})
	}
}
