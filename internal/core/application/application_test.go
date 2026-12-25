package application_test

import (
	"bytes"
	"regexp"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/core/application"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestContains_Forms(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, content string
		possible      bool
	}{
		{"empty", "", false},
		{"workload", manifesttest.YAML(&appsv1.Deployment{}), false},
		{"kustomize group", kustomizev1.GroupVersion.String(), true},
		{"operator group", fluxopv1.GroupVersion.String(), true},
		{"helm group", helmv2.GroupVersion.String(), true},
		{"unrelated group", sourcev1.GroupVersion.String(), false},
		{"kustomization", "kind: Kustomization", true},
		{"flux instance", "kind: FluxInstance", true},
		{"helm release", "kind: HelmRelease", true},
		{"resource set", "kind: ResourceSet", true},
		{"json", `{"kind":"Kustomization"}`, true},
		{"single quotes", "'kind': 'FluxInstance'", true},
		{"mixed quotes", "\"kind': \"ResourceSet'", true},
		{"quoted key missing opening quote", "kind': ResourceSet", false},
		{"unquoted key with opening quote", "'kind: ResourceSet", true},
		{"key suffix", "notkind: ResourceSet", true},
		{"key case", "Kind: ResourceSet", false},
		{"value case", "kind: resourceset", false},
		{"short value", "kind: Resource", false},
		{"value suffix letter", "kind: ResourceSets", false},
		{"value suffix digit", "kind: ResourceSet1", false},
		{"value suffix underscore", "kind: ResourceSet_", false},
		{"value suffix punctuation", "kind: ResourceSet-", true},
		{"value suffix unicode", "kind: ResourceSeté", true},
		{"value suffix invalid utf8", "kind: ResourceSet\xff", true},
		{"whitespace", "kind\t\n\f\r :\t\n\f\r ResourceSet", true},
		{"vertical tab before colon", "kind\v: ResourceSet", false},
		{"vertical tab after colon", "kind:\vResourceSet", false},
		{"unicode space", "kind:\u00a0ResourceSet", false},
		{"space after quote", "kind: ' ResourceSet'", false},
		{"double value quote", "kind: ''ResourceSet", false},
		{"helm kind template", "kind: {{ .Values.kind }}", true},
		{"resource set kind template", "kind: << inputs.kind >>", true},
		{"quoted kind template", `"kind": "{{ .Values.kind }}"`, true},
		{"unclosed kind template", "kind: {{", true},
		{"incomplete kind template", "kind: {", false},
		{"envsubst kind", "kind: ${KIND}", false},
		{"later match", "kind: Deployment\nkind: ResourceSet", true},
		{"overlapping quoted keys", "'kind'kind': ResourceSet", true},
		{"resource set computed group", manifesttest.Manifests(&metav1.PartialObjectMetadata{APIVersion: "<< inputs.group >>.toolkit.fluxcd.io/v1", Kind: "Kustomization"}), true},
		{"helm computed group", manifesttest.YAML(&metav1.PartialObjectMetadata{APIVersion: "{{ printf \"%s.%s\" \"fluxcd\" \"controlplane.io/v1\" }}", Kind: fluxopv1.FluxInstanceKind}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, application.Contains([]byte(tc.content)), tc.possible)
		})
	}
}

func FuzzContains(f *testing.F) {
	for _, seed := range []string{
		"", "kind: Deployment", "kind: ResourceSet", `{"kind":"HelmRelease"}`,
		"'kind'kind': FluxInstance", "kind:\t{{", "kind: <<", "kind: ResourceSet\xff",
		kustomizev1.GroupVersion.Group, fluxopv1.GroupVersion.Group, helmv2.GroupVersion.Group,
	} {
		f.Add([]byte(seed))
	}
	screen := regexp.MustCompile(
		`(?:kind\s*:|["']kind["']\s*:)\s*["']?(?:(?:Kustomization|FluxInstance|HelmRelease|ResourceSet)(?:[^A-Za-z0-9_]|$)|\{\{|<<)`,
	)
	f.Fuzz(func(t *testing.T, content []byte) {
		want := bytes.Contains(content, []byte(kustomizev1.GroupVersion.Group)) ||
			bytes.Contains(content, []byte(fluxopv1.GroupVersion.Group)) ||
			bytes.Contains(content, []byte(helmv2.GroupVersion.Group)) || screen.Match(content)
		assert.Equal(t, application.Contains(content), want)
	})
}
