package selection

import (
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestSelection_Matches(t *testing.T) {
	t.Parallel()
	core := manifest.NamedResource{Kind: "ConfigMap", Namespace: "apps", Name: "values"}
	for _, tt := range []struct {
		name  string
		roots []manifest.NamedResource
		id    manifest.NamedResource
		want  bool
	}{
		{name: "universal", id: core, want: true},
		{name: "core", roots: []manifest.NamedResource{{Kind: "ConfigMap"}}, id: core, want: true},
		{name: "exact group", roots: []manifest.NamedResource{{Group: "example.com", Kind: "ConfigMap"}}, id: core},
		{name: "namespace", roots: []manifest.NamedResource{{Kind: "ConfigMap", Namespace: "other"}}, id: core},
		{name: "name", roots: []manifest.NamedResource{{Kind: "ConfigMap", Name: "other"}}, id: core},
		{name: "cluster scoped", roots: []manifest.NamedResource{{Group: apix.GroupName, Kind: "CustomResourceDefinition", Namespace: "apps"}}, id: manifest.NamedResource{Group: apix.GroupName, Kind: "CustomResourceDefinition", Name: "tests.example.com"}, want: true},
		{name: "union", roots: []manifest.NamedResource{{Kind: "Secret"}, {Kind: "ConfigMap"}}, id: core, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			{
				got := (Request{Roots: tt.roots}).Matches(tt.id)
				assert.FatalIf(t, got != tt.want, "Matches(%v) = %v, want %v", tt.id, got, tt.want)
			}
		})
	}
}

func TestSelection_CompleteKindsIncludeStandaloneNamespace(t *testing.T) {
	t.Parallel()
	intent := Request{}
	for info := range manifest.Kinds() {
		if info.Render {
			intent.Roots = append(
				intent.Roots,
				manifest.NamedResource{Group: info.Group, Kind: info.Kind, Namespace: "apps"},
			)
		}
	}
	assert.Equal(
		t,
		intent.Matches(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "apps", Name: "data"}),
		true,
	)
	assert.Equal(
		t,
		intent.Matches(manifest.NamedResource{Kind: manifest.KindConfigMap, Namespace: "other", Name: "data"}),
		false,
	)
	assert.Equal(
		t,
		intent.Matches(
			manifest.NamedResource{Group: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster"},
		),
		true,
	)
}
