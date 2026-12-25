package manifest

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestParseDoc_BuildDirectives(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"Kustomization", "Component"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			parsed, err := ParseDoc(
				manifesttest.Document(
					&metav1.PartialObjectMetadata{Kind: kind, APIVersion: types.KustomizationVersion},
				),
				ParseDocOptions{DefaultNamespace: "apps"},
			)
			obj := parsed.Object
			assert.FatalIf(t, err != nil || obj != nil, "ParseDoc = %T, %v; want nil, nil", obj, err)
		})
	}
}
