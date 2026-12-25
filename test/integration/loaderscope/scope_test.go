package loaderscope_test

import (
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/loader"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestScopeStartup(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"set.yaml",
		manifesttest.YAML(
			&fluxopv1.ResourceSet{
				Name:      "set",
				Namespace: "authored",
				Spec: fluxopv1.ResourceSetSpec{
					DependsOn: []fluxopv1.Dependency{
						{
							APIVersion: "rbac.authorization.k8s.io/v1",
							Kind:       "ClusterRole",
							Name:       "role",
							Namespace:  "explicit",
						},
					},
				},
			},
		),
	)
	s := store.New()
	l := loader.New(s)
	{
		_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
		assert.FatalIf(t, err != nil, "%v", err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	rs, ok := s.Get[*manifest.ResourceSet](
		manifest.NamedResource{
			Group:     manifest.FluxOperatorDomain,
			Kind:      manifest.KindResourceSet,
			Name:      "set",
			Namespace: "authored",
		},
	)
	assert.FatalIf(t, !ok, "%v", "standalone loader did not admit the ResourceSet")
	for ref := range manifest.References(rs, manifest.ReferenceRelations) {
		assert.FatalIf(t, ref.Namespace != "", "cluster dependency namespace = %q", ref.Namespace)
	}
	assert.FatalIf(
		t,
		manifest.KindOf(&manifest.RawObject{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Namespace"}).
			Namespaced(),
		"%v",
		"loader startup did not install builtin scope authority",
	)
}
