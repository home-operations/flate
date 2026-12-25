package resourceset_test

import (
	"strings"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	appsv1 "k8s.io/api/apps/v1"
	rbacv1 "k8s.io/api/rbac/v1"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// TestRender_PermuteScopesByProviderName locks the core Permute
// semantic: each provider's input set is nested under its normalized
// name, so templates dereference `inputs.<provider>.foo` instead of
// the flat `inputs.foo`. Matches flux-operator/internal/inputs/
// permuter.go. With one RSET-inline input and one Static RSIP, the
// Cartesian product is 1×1=1 — the cardinality match is the same as
// Flatten, but the SCOPING differs, which is the observable change.
func TestRender_PermuteScopesByProviderName(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name:          "myrset",
		Namespace:     "default",
		InputStrategy: &fluxopv1.InputStrategySpec{Name: fluxopv1.InputStrategyPermute},
		Inputs:        []fluxopv1.ResourceSetInput{{"env": manifesttest.JSON("prod")}},
		InputsFrom: []fluxopv1.InputProviderReference{{
			Kind: manifest.KindResourceSetInputProvider, Name: "myrsip",
		}},
		// Permute templates dereference inputs by provider name.
		// `myrset` (the rs.Name) wraps the inline input;
		// `myrsip` wraps the RSIP's defaultValues.
		ResourcesTemplate: manifesttest.YAML(
			manifesttest.ConfigMap(
				"default",
				"<< index inputs \"myrset\" \"env\" >>-<< index inputs \"myrsip\" \"tenant\" >>",
				nil,
			),
		),
	}
	rsip := &manifest.ResourceSetInputProvider{
		Name: "myrsip", Namespace: "default",
		Type:          fluxopv1.InputProviderStatic,
		DefaultValues: fluxopv1.ResourceSetInput{"tenant": manifesttest.JSON("alpha")},
	}
	resolver := func(ref fluxopv1.InputProviderReference, _ manifest.NamedResource) ([]*manifest.ResourceSetInputProvider, error) {
		if ref.Name == "myrsip" {
			return []*manifest.ResourceSetInputProvider{rsip}, nil
		}
		return nil, nil
	}

	docs, _, err := renderProviders(rs, resolver, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 1, "expected 1 doc (1 inline × 1 static = 1), got %d:\n%+v", len(docs), docs)
	md, _ := docs[0].Document["metadata"].(map[string]any)
	{
		got, _ := md["name"].(string)
		assert.ErrorIf(t, got != "prod-alpha", "expected name=prod-alpha, got %q", got)
	}
}

// TestRender_PermuteMultiInlineCartesian covers the Cartesian
// expansion across provider rows: 2 RSET-inline inputs × 1 Static
// RSIP = 2 permutations, each combining the inline value with the
// shared RSIP value.
func TestRender_PermuteMultiInlineCartesian(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name:          "rset",
		Namespace:     "default",
		InputStrategy: &fluxopv1.InputStrategySpec{Name: fluxopv1.InputStrategyPermute},
		Inputs: []fluxopv1.ResourceSetInput{
			{"env": manifesttest.JSON("prod")},
			{"env": manifesttest.JSON("stage")},
		},
		InputsFrom: []fluxopv1.InputProviderReference{{
			Kind: manifest.KindResourceSetInputProvider, Name: "rsip",
		}},
		ResourcesTemplate: manifesttest.YAML(
			manifesttest.ConfigMap(
				"default",
				"<< index inputs \"rset\" \"env\" >>-<< index inputs \"rsip\" \"tenant\" >>",
				nil,
			),
		),
	}
	resolver := func(_ fluxopv1.InputProviderReference, _ manifest.NamedResource) ([]*manifest.ResourceSetInputProvider, error) {
		return []*manifest.ResourceSetInputProvider{{
			Name: "rsip", Namespace: "default",
			Type:          fluxopv1.InputProviderStatic,
			DefaultValues: fluxopv1.ResourceSetInput{"tenant": manifesttest.JSON("alpha")},
		}}, nil
	}
	docs, _, err := renderProviders(rs, resolver, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 2, "expected 2 perm docs (2 inline × 1 rsip), got %d:\n%+v", len(docs), docs)
	gotNames := map[string]struct{}{}
	for _, d := range docs {
		md, _ := d.Document["metadata"].(map[string]any)
		name, _ := md["name"].(string)
		gotNames[name] = struct{}{}
	}
	assert.Diff(t, gotNames, map[string]struct{}{"prod-alpha": {}, "stage-alpha": {}})
}

// TestRender_PermuteSkipsEmptyProviderByDefault matches upstream:
// when a provider exports zero input sets, the default (includeEmpty=
// false) silently drops it from the product. Only the non-empty
// provider's inputs survive — and their scoping is preserved.
func TestRender_PermuteSkipsEmptyProviderByDefault(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name:          "rset",
		Namespace:     "default",
		InputStrategy: &fluxopv1.InputStrategySpec{Name: fluxopv1.InputStrategyPermute},
		Inputs:        []fluxopv1.ResourceSetInput{{"env": manifesttest.JSON("prod")}},
		InputsFrom: []fluxopv1.InputProviderReference{{
			Kind: manifest.KindResourceSetInputProvider, Name: "dyn",
		}},
		ResourcesTemplate: manifesttest.YAML(
			manifesttest.ConfigMap("default", "<< index inputs \"rset\" \"env\" >>", nil),
		),
	}
	resolver := func(_ fluxopv1.InputProviderReference, _ manifest.NamedResource) ([]*manifest.ResourceSetInputProvider, error) {
		// Dynamic provider (GitHubBranch etc.) — flate can't fetch
		// remote APIs offline, so it exports zero input sets.
		return []*manifest.ResourceSetInputProvider{{
			Name: "dyn", Namespace: "default",
			Type: fluxopv1.InputProviderGitHubBranch,
		}}, nil
	}
	docs, _, err := renderProviders(rs, resolver, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.ErrorIf(
		t,
		len(docs) != 1,
		"expected 1 doc (dyn provider dropped, 1 inline remains); got %d:\n%+v",
		len(docs),
		docs,
	)
}

// TestRender_PermuteIncludeEmptyProvidersCollapses verifies the
// IncludeEmptyProviders=true branch: the empty provider participates
// in the Cartesian product and collapses it to zero results, matching
// upstream's "permutes to empty when includeEmptyProviders is true"
// test in combine_test.go.
func TestRender_PermuteIncludeEmptyProvidersCollapses(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "rset", Namespace: "default",
		InputStrategy: &fluxopv1.InputStrategySpec{
			Name:                  fluxopv1.InputStrategyPermute,
			IncludeEmptyProviders: true,
		},
		Inputs: []fluxopv1.ResourceSetInput{{"env": manifesttest.JSON("prod")}},
		InputsFrom: []fluxopv1.InputProviderReference{{
			Kind: manifest.KindResourceSetInputProvider, Name: "dyn",
		}},
		ResourcesTemplate: manifesttest.YAML(manifesttest.ConfigMap("default", "x", nil)),
	}
	resolver := func(_ fluxopv1.InputProviderReference, _ manifest.NamedResource) ([]*manifest.ResourceSetInputProvider, error) {
		return []*manifest.ResourceSetInputProvider{{
			Name: "dyn", Namespace: "default",
			Type: fluxopv1.InputProviderGitHubBranch,
		}}, nil
	}
	docs, _, err := renderProviders(rs, resolver, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.ErrorIf(
		t,
		len(docs) != 0,
		"expected 0 docs (Cartesian product with an empty provider), got %d:\n%+v",
		len(docs),
		docs,
	)
}

// TestRender_PermuteMaxPermutationsRejected guards the 10000-cap that
// matches upstream's permuter.go. flate must fail loud rather than
// burn host RAM on a pathological combination set. With 10001 inline
// inputs, even the single-RSET-provider case crosses the threshold.
func TestRender_PermuteMaxPermutationsRejected(t *testing.T) {
	t.Parallel()
	inputs := make([]fluxopv1.ResourceSetInput, 10001)
	for i := range inputs {
		inputs[i] = fluxopv1.ResourceSetInput{"i": manifesttest.JSON("x")}
	}
	rs := &manifest.ResourceSet{
		Name: "rset", Namespace: "default",
		InputStrategy:     &fluxopv1.InputStrategySpec{Name: fluxopv1.InputStrategyPermute},
		Inputs:            inputs,
		ResourcesTemplate: manifesttest.YAML(manifesttest.ConfigMap("default", "x", nil)),
	}
	_, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err == nil, "%s", "expected Render to reject the >10000-permutation case")
	assert.ErrorIf(
		t,
		!strings.Contains(err.Error(), "permutations"),
		"error should mention permutations; got %v",
		err,
	)
}

// TestRender_InputsExpandTemplates locks the core ResourceSet semantics:
// one template + N inputs → N rendered objects, each substituting
// inputs.X with the per-input value.
func TestRender_InputsExpandTemplates(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "apps", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"tenant": manifesttest.JSON("frontend")},
			{"tenant": manifesttest.JSON("backend")},
		},
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("<< inputs.tenant >>", "<< inputs.tenant >>-cm", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 2, "expected 2 docs, got %d", len(docs))
	names := map[string]string{}
	for _, doc := range docs {
		md := doc.Document["metadata"].(map[string]any)
		names[md["name"].(string)] = md["namespace"].(string)
	}
	assert.Diff(t, names, map[string]string{"frontend-cm": "frontend", "backend-cm": "backend"})
}

// TestRender_Deduplication asserts that shared resources (e.g. a single
// OCIRepository referenced by all tenants) emit exactly once even when
// templated inside a per-input matrix.
func TestRender_Deduplication(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "apps", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"tenant": manifesttest.JSON("a")},
			{"tenant": manifesttest.JSON("b")},
		},
		Resources: []*apix.JSON{
			// Shared — same name regardless of input.
			manifesttest.JSON(manifesttest.ConfigMap("flux-system", "shared", nil)),
			// Per-tenant.
			manifesttest.JSON(manifesttest.ConfigMap("flux-system", "<< inputs.tenant >>", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.ErrorIf(t, len(docs) != 3, "expected 3 unique docs (1 shared + 2 per-tenant), got %d", len(docs))
}

// TestRender_NoInputsRendersOnce covers d2-fleet's policies.yaml shape:
// spec.inputs absent, just a fixed set of resources. The renderer must
// still emit them (with a nil input set).
func TestRender_NoInputsRendersOnce(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "policies", Namespace: "flux-system",
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("flux-system", "flux-allowlist", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 1, "expected 1 doc, got %d", len(docs))
}

func TestRender_PreservesNamespaces(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "tenant-x",
		Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("a")}},
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("", "<< inputs.name >>", nil)),
			manifesttest.JSON(&appsv1.Deployment{Name: "<< inputs.name >>"}),
			manifesttest.JSON(&rbacv1.ClusterRole{Name: "<< inputs.name >>"}),
			manifesttest.JSON(&corev1.Namespace{Name: "<< inputs.name >>", Namespace: "authored"}),
			manifesttest.JSON(manifesttest.ConfigMap("authored", "explicit", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.NoError(t, err)
	assert.FatalIf(t, len(docs) != 5, "documents = %d", len(docs))
	for i, want := range []string{"", "", "", "authored", "authored"} {
		metadata := manifest.DocMetadata(docs[i].Document)
		ns := metadata.Namespace
		assert.ErrorIf(t, ns != want, "document %d namespace = %q, want %q", i, ns, want)
	}
}

// TestRender_CommonMetadata stamps labels + annotations on every
// emitted object.
func TestRender_UnstampedCommonMetadata(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		CommonMetadata: &fluxopv1.CommonMetadata{
			Labels:      map[string]string{"team": "platform"},
			Annotations: map[string]string{"owner": "x"},
		},
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("flux-system", "x", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	md := docs[0].Document["metadata"].(map[string]any)
	assert.FatalIf(
		t,
		md["labels"] != nil || md["annotations"] != nil,
		"%s",
		"raw ResourceSet render contains controller stamps",
	)
	rs.EmissionPolicy().Stamp(docs)
	labels, _ := md["labels"].(map[string]any)
	assert.ErrorIf(t, labels["team"] != "platform", "commonMetadata.labels not merged: %v", labels)
	ann, _ := md["annotations"].(map[string]any)
	assert.ErrorIf(t, ann["owner"] != "x", "commonMetadata.annotations not merged: %v", ann)
}

func TestRender_UnstampedOwnerLabels(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "apps", Namespace: "tenant-a",
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("", "x", nil)),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	md := docs[0].Document["metadata"].(map[string]any)
	assert.FatalIf(
		t,
		md["labels"] != nil || md["annotations"] != nil,
		"%s",
		"raw ResourceSet render contains controller stamps",
	)
	rs.EmissionPolicy().Stamp(docs)
	labels, _ := md["labels"].(map[string]any)
	assert.ErrorIf(t, labels[fluxopv1.OwnerLabelResourceSetName] != "apps", "owner name label missing: %v", labels)
	assert.ErrorIf(
		t,
		labels[fluxopv1.OwnerLabelResourceSetNamespace] != "tenant-a",
		"owner namespace label missing: %v",
		labels,
	)
}

// TestRender_SprigFunctions exercises a few stdlib + slugify funcs to
// confirm the template engine plumbs them through.
func TestRender_SprigFunctions(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"tenant": manifesttest.JSON("Team One")},
		},
		Resources: []*apix.JSON{
			manifesttest.JSON(
				manifesttest.ConfigMap(
					"flux-system",
					"<< inputs.tenant | slugify >>",
					map[string]string{"upper": "<< inputs.tenant | upper >>"},
				),
			),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	md := docs[0].Document["metadata"].(map[string]any)
	if md["name"] != "team-one" {
		t.Errorf("slugify failed: %v", md["name"])
	}
	data := docs[0].Document["data"].(map[string]any)
	if data["upper"] != "TEAM ONE" {
		t.Errorf("sprig upper failed: %v", data["upper"])
	}
}

// TestRender_DisabledReconcileAnnotationSkips covers the conditional-
// exclusion pattern documented for ResourceSet: a resource with
// `fluxcd.controlplane.io/reconcile: disabled` is dropped.
func TestRender_DisabledReconcileAnnotationSkips(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"tenant": manifesttest.JSON("a")},
			{"tenant": manifesttest.JSON("b")},
		},
		Resources: []*apix.JSON{
			manifesttest.JSON(
				&corev1.ConfigMap{
					Name:      "<< inputs.tenant >>",
					Namespace: "flux-system",
					Annotations: map[string]string{
						"fluxcd.controlplane.io/reconcile": "<< if eq inputs.tenant \"a\" >>enabled<< else >>disabled<< end >>",
					},
				},
			),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 1, "expected 1 doc (disabled filtered), got %d", len(docs))
	md := docs[0].Document["metadata"].(map[string]any)
	if md["name"] != "a" {
		t.Errorf("wrong tenant kept: %v", md["name"])
	}
	rs.Resources = []*apix.JSON{
		manifesttest.JSON(
			&corev1.ConfigMap{
				Name:        "same",
				Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": "disabled"},
			},
		),
		manifesttest.JSON(manifesttest.ConfigMap("", "same", map[string]string{"value": "enabled"})),
	}
	docs, _, err = renderProviders(rs, nil, nil)
	assert.NoError(t, err)
	assert.Equal(t, len(docs), 1)
	assert.Diff(t, docs[0].Document["data"], map[string]any{"value": "enabled"})
	for _, value := range []string{"Disabled", "false", "enabled"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			candidate := &manifest.ResourceSet{
				Name: "exact",
				ResourcesTemplate: manifesttest.YAML(
					&corev1.ConfigMap{
						Name:        "exact",
						Annotations: map[string]string{"fluxcd.controlplane.io/reconcile": value},
					},
				),
			}
			docs, _, err := renderProviders(candidate, nil, nil)
			assert.NoError(t, err)
			assert.Equal(t, len(docs), 1)
		})
	}
}

func TestRender_InputsProviderBuiltinField(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "apps", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{{"tenant": manifesttest.JSON("a")}},
		Resources: []*apix.JSON{
			manifesttest.JSON(
				manifesttest.ConfigMap(
					"flux-system",
					"x",
					map[string]string{
						"providerAPIVersion": "<< inputs.provider.apiVersion >>",
						"providerKind":       "<< inputs.provider.kind >>",
						"providerName":       "<< inputs.provider.name >>",
						"providerNamespace":  "<< inputs.provider.namespace >>",
					},
				),
			),
		},
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	data := docs[0].Document["data"].(map[string]any)
	if data["providerAPIVersion"] != fluxopv1.GroupVersion.String() {
		t.Errorf("inputs.provider.apiVersion=%v want %s", data["providerAPIVersion"], fluxopv1.GroupVersion.String())
	}
	if data["providerKind"] != "ResourceSet" {
		t.Errorf("inputs.provider.kind=%v want ResourceSet", data["providerKind"])
	}
	if data["providerName"] != "apps" {
		t.Errorf("inputs.provider.name=%v want apps", data["providerName"])
	}
	if data["providerNamespace"] != "flux-system" {
		t.Errorf("inputs.provider.namespace=%v want flux-system", data["providerNamespace"])
	}
}

// TestRender_MissingKeyErrors locks the upstream Option("missingkey=error")
// behavior — a template referencing an undefined input must fail with a
// useful error rather than silently rendering "<no value>". Templates
// that work in flate must also work in real flux-operator and vice versa.
func TestRender_MissingKeyErrors(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{{"tenant": manifesttest.JSON("a")}},
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("flux-system", "<< inputs.nonexistent >>", nil)),
		},
	}
	_, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err == nil, "%s", "expected error for undefined input key, got nil")
}

func TestRender_UsesResourceSetInputProviderStatusExportedInputs(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "apps", Namespace: "flux-system",
		InputsFrom: []fluxopv1.InputProviderReference{{
			Kind: manifest.KindResourceSetInputProvider, Name: "branches",
		}},
		Resources: []*apix.JSON{
			manifesttest.JSON(
				manifesttest.ConfigMap(
					"flux-system",
					"<< inputs.name >>",
					map[string]string{"id": "<< inputs.id >>"},
				),
			),
		},
	}
	rsip := &manifest.ResourceSetInputProvider{
		Name: "branches", Namespace: "flux-system",
		Type: fluxopv1.InputProviderGitHubBranch,
		Status: fluxopv1.ResourceSetInputProviderStatus{
			ExportedInputs: []fluxopv1.ResourceSetInput{{
				"name": manifesttest.JSON("feature-a"),
				"id":   manifesttest.JSON("status-id"),
			}},
		},
	}

	docs, _, err := renderProviders(
		rs,
		func(fluxopv1.InputProviderReference, manifest.NamedResource) ([]*manifest.ResourceSetInputProvider, error) {
			return []*manifest.ResourceSetInputProvider{rsip}, nil
		},
		nil,
	)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	assert.FatalIf(t, len(docs) != 1, "expected one status-exported doc, got %d", len(docs))
	if docs[0].Document["metadata"].(map[string]any)["name"] != "feature-a" {
		t.Fatalf("status exported name not used: %+v", docs[0])
	}
	if docs[0].Document["data"].(map[string]any)["id"] != "status-id" {
		t.Fatalf("status exported id should be preserved: %+v", docs[0])
	}
}

func TestResourceSetInputProvider_StatusExportedInputsOverrideDerivedID(t *testing.T) {
	t.Parallel()
	rsip := &manifest.ResourceSetInputProvider{
		Name: "static", Namespace: "flux-system",
		Type:          fluxopv1.InputProviderStatic,
		DefaultValues: fluxopv1.ResourceSetInput{"id": manifesttest.JSON("default-id")},
		Status: fluxopv1.ResourceSetInputProviderStatus{
			ExportedInputs: []fluxopv1.ResourceSetInput{{
				"id": manifesttest.JSON("exported-id"),
			}},
		},
	}

	plan, err := rsip.InputPlan()
	inputs := plan.Inputs
	assert.FatalIf(t, err != nil, "InputPlan: %v", err)
	assert.FatalIf(
		t,
		len(inputs) != 1 || inputs[0]["id"] != "exported-id",
		"status exported id should win, got %+v",
		inputs,
	)
}

// TestRender_MalformedTemplateErrors surfaces a parse error rather than
// silently swallowing the broken template.
func TestRender_MalformedTemplateErrors(t *testing.T) {
	t.Parallel()
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{{"name": manifesttest.JSON("a")}},
		Resources: []*apix.JSON{
			manifesttest.JSON(manifesttest.ConfigMap("", "<< inputs.name ", nil)), // unterminated template
		},
	}
	_, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err == nil, "%s", "expected parse error for malformed template, got nil")
}

// TestRender_ToYamlNindent covers the canonical upstream pattern
// `<< value | toYaml | nindent N >>` for embedding nested structs as
// child YAML. Pins both that toYaml is registered as the silent variant
// (no error wrapping needed) and that the resulting indentation lines
// up with the surrounding YAML.
func TestRender_ToYamlNindent(t *testing.T) {
	t.Parallel()
	repo := manifesttest.Document(&sourcev1.OCIRepository{Name: "app", Namespace: "flux-system"})
	assert.NoError(
		t,
		unstructured.SetNestedField(repo, "<< inputs.layerSelector | toYaml | nindent 4 >>", "spec", "layerSelector"),
	)
	rs := &manifest.ResourceSet{
		Name: "test", Namespace: "flux-system",
		Inputs: []fluxopv1.ResourceSetInput{
			{"layerSelector": manifesttest.JSON(sourcev1.OCILayerSelector{MediaType: "x", Operation: "copy"})},
		},
		ResourcesTemplate: manifesttest.YAML(repo),
	}
	docs, _, err := renderProviders(rs, nil, nil)
	assert.FatalIf(t, err != nil, "Render: %v", err)
	spec := docs[0].Document["spec"].(map[string]any)
	sel := spec["layerSelector"].(map[string]any)
	assert.ErrorIf(
		t,
		sel["mediaType"] != "x" || sel["operation"] != "copy",
		"toYaml|nindent did not produce nested map: %v",
		sel,
	)
}
