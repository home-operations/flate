package resourceset_test

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_ResourcesTemplate(t *testing.T) {
	t.Parallel()
	tmpl := "---\n" + manifesttest.Manifests(
		manifesttest.ConfigMap("flux-system", "<< inputs.name >>", nil),
		&corev1.Namespace{Name: "<< inputs.name >>"},
	)
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"name": manifesttest.JSON("a")},
			{"name": manifesttest.JSON("b")},
		},
		ResourcesTemplate: tmpl,
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.ErrorIf(t, len(docs) != 4, "expected 4 docs (2 inputs × 2 docs each), got %d", len(docs))
	t.Run("invalid stream separator", func(t *testing.T) {
		t.Parallel()
		candidate := &manifest.ResourceSet{
			Name:              "stream",
			ResourcesTemplate: "\n---oops: kept\n" + manifesttest.YAML(manifesttest.ConfigMap("", "rejected", nil)),
		}
		_, _, err := renderProviders(candidate, nil, nil)
		assert.FatalIf(
			t,
			!errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
			"error = %v, want classified invalid stream separator",
			err,
		)
	})
	t.Run("duplicate mapping keys", func(t *testing.T) {
		t.Parallel()
		object := manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: "postgresql.cnpg.io/v1", Kind: "Cluster", Name: "db"},
		)
		object["spec"] = map[string]map[string]string{"postgresql": {"value": "first"}}
		doc, err := kyaml.Parse(manifesttest.YAML(object))
		assert.NoError(t, err)
		spec, err := doc.Pipe(kyaml.Lookup("spec"))
		assert.NoError(t, err)
		fields := spec.YNode()
		fields.Content = append(
			fields.Content,
			kyaml.NewScalarRNode("postgresql").YNode(),
			kyaml.NewMapRNode(&map[string]string{"value": "last"}).YNode(),
		)
		text, err := doc.String()
		assert.NoError(t, err)
		candidate := &manifest.ResourceSet{Name: "duplicate-keys", ResourcesTemplate: "--- # comment\n" + text}
		docs, _, err := renderProviders(candidate, nil, nil)
		assert.NoError(t, err)
		assert.FatalIf(t, len(docs) != 1, "documents = %d, want 1", len(docs))
		assert.Diff(t, docs[0].Document["spec"], map[string]any{"postgresql": map[string]any{"value": "last"}})
	})
}

func TestRender_SlugifyLength(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, input, want string }{
		{"truncate", strings.Repeat("a", 64), strings.Repeat("a", 63)},
		{"smart truncate", strings.Repeat("a", 32) + " " + strings.Repeat("b", 32), strings.Repeat("a", 32)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rs := &manifest.ResourceSet{
				Name: "slug", Namespace: "apps",
				Inputs:            []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON(tc.input)}},
				ResourcesTemplate: manifesttest.YAML(manifesttest.ConfigMap("", "<< inputs.name | slugify >>", nil)),
			}
			docs, _, err := renderProviders(rs, nil, nil)
			assert.NoError(t, err)
			assert.FatalIf(t, len(docs) != 1, "documents = %d, want 1", len(docs))
			assert.Equal(t, docs[0].Document["metadata"].(map[string]any)["name"].(string), tc.want)
		})
	}
}
