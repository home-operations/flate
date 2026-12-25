package manifest

import (
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"k8s.io/apimachinery/pkg/runtime"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestProjectProducer_EntryPrecondition(t *testing.T) {
	t.Parallel()
	kustomization := manifesttest.Kustomization("apps", "owner", "./entry")
	kustomization.APIVersion, kustomization.Kind = "<< inputs.group >>.toolkit.fluxcd.io/v1", KindKustomization
	template := &fluxopv1.FluxInstance{
		APIVersion: "{{ printf \"%s.%s\" \"fluxcd\" \"controlplane.io/v1\" }}",
		Kind:       fluxopv1.FluxInstanceKind,
		Name:       "owner",
		Namespace:  "apps",
		Spec: fluxopv1.FluxInstanceSpec{
			Sync: &fluxopv1.Sync{
				Kind: sourcev1.GitRepositoryKind,
				URL:  "https://fixture.invalid/repo",
				Ref:  "main",
				Path: "./entry",
			},
		},
	}
	set := func(template string, inputs ...fluxopv1.ResourceSetInput) *fluxopv1.ResourceSet {
		return &fluxopv1.ResourceSet{
			Name: "producer", Namespace: "apps",
			Spec: fluxopv1.ResourceSetSpec{Inputs: inputs, ResourcesTemplate: template},
		}
	}
	release := &helmv2.HelmRelease{
		Name:      "producer",
		Namespace: "apps",
		Spec: helmv2.HelmReleaseSpec{
			ChartRef: &helmv2.CrossNamespaceSourceReference{Kind: KindOCIRepository, Name: "chart"},
		},
	}
	withValue := release.DeepCopy()
	withValue.Spec.Values = manifesttest.JSON(map[string]string{"api": FluxKustomizeDomain})
	for _, tc := range []struct {
		name     string
		producer runtime.Object
		content  [][]byte
		complete bool
		possible bool
	}{
		{name: "ResourceSet envelope alone", producer: set(""), complete: true},
		{name: "ResourceSet unknown inputs", producer: set(""), possible: true},
		{
			name: "ResourceSet literal group", producer: set(manifesttest.YAML(metav1.TypeMeta{APIVersion: "kustomize.toolkit.fluxcd.io/v9"})),
			complete: true, possible: true,
		},
		{
			name:     "ResourceSet templated group",
			producer: set(manifesttest.YAML(kustomization), manifesttest.SetInput(map[string]any{"group": "kustomize"})),
			complete: true, possible: true,
		},
		{
			name: "HelmRelease templated group", producer: release, complete: true,
			content: [][]byte{[]byte(manifesttest.YAML(template))}, possible: true,
		},
		{
			name: "ResourceSet resolved input", producer: set(""), complete: true,
			content: [][]byte{manifesttest.JSON(map[string]string{"api": FluxOperatorDomain}).Raw}, possible: true,
		},
		{
			name: "ResourceSet inline input", producer: set("", manifesttest.SetInput(map[string]any{"api": FluxKustomizeDomain})),
			complete: true, possible: true,
		},
		{
			name: "HelmRelease nested continuation", producer: release, complete: true,
			content: [][]byte{[]byte(manifesttest.YAML(&helmv2.HelmRelease{}))}, possible: true,
		},
		{
			name: "ResourceSet nested continuation", producer: set(manifesttest.YAML(&helmv2.HelmRelease{})),
			complete: true, possible: true,
		},
		{
			name: "HelmRelease nested ResourceSet", producer: release, complete: true,
			content: [][]byte{[]byte(manifesttest.YAML(&fluxopv1.ResourceSet{}))}, possible: true,
		},
		{
			name: "HelmRelease unrelated workload", producer: release, complete: true,
			content: [][]byte{[]byte(manifesttest.YAML(&appsv1.Deployment{}))},
		},
		{name: "HelmRelease negative", producer: release, complete: true},
		{name: "HelmRelease unknown chart", producer: release, possible: true},
		{
			name: "HelmRelease resolved value", producer: release, complete: true,
			content: [][]byte{[]byte(FluxOperatorDomain)}, possible: true,
		},
		{name: "HelmRelease declaration value", producer: withValue, complete: true, possible: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parsed, err := ParseDoc(manifesttest.Document(tc.producer), ParseDocOptions{})
			assert.NoError(t, err)
			object := parsed.Object
			content := slices.Values(tc.content)
			if !tc.complete {
				content = nil
			}
			_, possible := ProjectProducer(object, content)
			assert.Equal(t, possible, tc.possible)
		})
	}
}

func TestDecodeDocs_ApplicationProjection(t *testing.T) {
	t.Parallel()
	owner := manifesttest.KustomizationFrom(
		"apps",
		"owner",
		"./clusters/test",
		manifesttest.GitSource("sources", "content"),
	)
	owner.Spec.SourceRef.APIVersion = sourcev1.GroupVersion.String()
	owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: "prerequisite"}}
	owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"ignored": "invalid"}}
	instance := &fluxopv1.FluxInstance{Name: "flux", Namespace: "apps", Spec: fluxopv1.FluxInstanceSpec{
		Sync: &fluxopv1.Sync{
			Kind: sourcev1.GitRepositoryKind,
			URL:  "https://fixture.invalid/repo",
			Ref:  "refs/heads/main",
			Path: "./clusters/test",
		},
		Distribution: fluxopv1.Distribution{Version: "2.x", Registry: "invalid"},
	}}
	for _, tc := range []struct{ name, document string }{
		{KindKustomization, manifesttest.YAML(owner)},
		{fluxopv1.FluxInstanceKind, manifesttest.YAML(instance)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			version, rest, _ := strings.Cut(tc.document, "\n")
			escaped := strings.TrimSuffix(strings.TrimPrefix(version, "apiVersion: "), "1") + "\\x31"
			content := "apiVersion: \"" + escaped + "\"\n" + strings.Replace(rest, ": invalid", ": !!int invalid", 1)
			docs, err := DecodeDocs(strings.NewReader(content), ApplicationDocuments)
			assert.NoError(t, err)
			assert.NoError(t, DocumentFailure(docs))
			assert.Equal(t, len(docs), 1)
			parsed, err := ParseDoc(docs[0].Document, ParseDocOptions{})
			assert.NoError(t, err)
			object := parsed.Object
			application, present := ApplicationFor(object)
			assert.Equal(t, present, true)
			assert.Equal(t, application.Path, "./clusters/test")
			if tc.name == KindKustomization {
				assert.Equal(t, application.Source.Namespace, "sources")
				assert.Equal(t, object.(*Kustomization).DependsOn[0].Name, "prerequisite")
			}
		})
	}
}

func TestDecodeDocs_ApplicationProjectionRetainsLists(t *testing.T) {
	t.Parallel()
	one := manifesttest.KustomizationFrom("apps", "one", "./one", manifesttest.GitSource("sources", "one"))
	one.Spec.DependsOn = []fluxmeta.DependencyReference{{Name: "prerequisite"}}
	input := manifesttest.Manifests(
		manifesttest.List(
			manifesttest.List(
				one,
				manifesttest.KustomizationFrom("apps", "two", "./two", manifesttest.GitSource("", "two")),
			),
			&fluxopv1.FluxInstance{
				Name:      "flux",
				Namespace: "apps",
				Spec: fluxopv1.FluxInstanceSpec{
					Sync: &fluxopv1.Sync{
						Kind: sourcev1.GitRepositoryKind,
						URL:  "https://fixture.invalid/repo",
						Ref:  "refs/heads/main",
						Path: "./three",
					},
				},
			},
		),
		&metav1.PartialObjectMetadata{
			APIVersion: fluxopv1.GroupVersion.String(),
			Kind:       fluxopv1.FluxInstanceKind,
			Name:       "absent",
			Namespace:  "apps",
		},
	)
	docs, err := DecodeDocs(strings.NewReader(input), ApplicationDocuments)
	assert.NoError(t, err)
	assert.NoError(t, DocumentFailure(docs))
	assert.Equal(t, len(docs), 2)
	outer := docs[0].Document["items"].([]any)
	assert.Equal(t, len(outer), 2)
	nested := outer[0].(map[string]any)["items"].([]any)
	assert.Equal(t, len(nested), 2)
	for i, name := range []string{"one", "two"} {
		parsed, parseErr := ParseDoc(nested[i].(map[string]any), ParseDocOptions{})
		assert.NoError(t, parseErr)
		object := parsed.Object.(*Kustomization)
		assert.Equal(t, object.Path, "./"+name)
		assert.Equal(t, object.SourceRef.Name, name)
		assert.Equal(t, object.SourceRef.Namespace, []string{"sources", ""}[i])
		assert.Equal(t, len(object.DependsOn), []int{1, 0}[i])
	}
	parsed, err := ParseDoc(outer[1].(map[string]any), ParseDocOptions{})
	assert.NoError(t, err)
	application, present := ApplicationFor(parsed.Object)
	assert.Equal(t, present, true)
	assert.Equal(t, application.Path, "./three")
	_, hasSpec := docs[1].Document["spec"]
	assert.Equal(t, hasSpec, false)
}
