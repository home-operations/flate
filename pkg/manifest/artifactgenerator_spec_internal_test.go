package manifest

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	jsonv2 "encoding/json/v2"

	sourcewatcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"
	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
)

type fingerprintSpecification struct {
	CommonMetadata struct {
		Labels      map[string]string `json:"labels"`
		Annotations map[string]string `json:"annotations"`
	} `json:"commonMetadata"`
	Sources            []fingerprintSource                `json:"sources"`
	PathPattern        string                             `json:"pathPattern"`
	Artifacts          []fingerprintOutput                `json:"artifacts"`
	ManagedNamespaces  *sourcewatcherv1.ManagedNamespaces `json:"managedNamespaces,omitempty"`
	ServiceAccountName string                             `json:"serviceAccountName,omitempty"`
}

type fingerprintSource struct {
	Alias     string `json:"alias"`
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Kind      string `json:"kind"`
}

type fingerprintOutput struct {
	Name           string                 `json:"name"`
	Namespace      string                 `json:"namespace"`
	InputsFrom     string                 `json:"inputsFrom"`
	Revision       string                 `json:"revision"`
	OriginRevision string                 `json:"originRevision"`
	Copy           []fingerprintOperation `json:"copy"`
}

type fingerprintOperation struct {
	From     string   `json:"from"`
	To       string   `json:"to"`
	Strategy string   `json:"strategy"`
	Exclude  []string `json:"exclude"`
	Optional bool     `json:"optional"`
}

func TestArtifactGeneratorSpec_JSON(t *testing.T) {
	t.Parallel()
	policy := &sourcewatcherv1.ManagedNamespaces{
		AllowedNames: []string{"true"}, Prune: true,
		Metadata: &sourcewatcherv1.ManagedNamespacesMetadata{
			FromSource: &sourcewatcherv1.NamespaceMetadataFromSource{
				Path: "@repo/<metadata>.yaml", AllowedLabels: map[string]string{"app": "true"},
			},
			From: []sourcewatcherv1.NamespaceMetadataFrom{{
				Namespace: "*", Strategy: sourcewatcherv1.MergeStrategy,
				Annotations: map[string]string{"note": "three"}, Labels: map[string]string{"app": "four"},
			}},
		},
	}
	metadata := generatorFields(t, &sourcewatcherv1.ArtifactGeneratorSpec{
		CommonMetadata: &sourcewatcherv1.CommonMetadata{
			Labels: map[string]string{"b": "<tag>", "a": "one"}, Annotations: map[string]string{"note": "two"},
		},
		PathPattern: "@repo/<path>", ServiceAccountName: "offline", ManagedNamespaces: policy,
	}, "commonMetadata")
	metadata["commonMetadata"] = nil
	op := sourcewatcherv1.CopyOperation{
		From: "@repo/file", To: "@artifact/file", Strategy: sourcewatcherv1.OverwriteStrategy,
		Exclude: []string{"ignored"}, Optional: true,
	}
	output := sourcewatcherv1.OutputArtifact{
		Name: "app", Namespace: "apps", InputsFrom: "@artifact/file", Revision: "@repo", OriginRevision: "@repo",
		Copy: []sourcewatcherv1.CopyOperation{op},
	}
	upper := generatorFields(t, &sourcewatcherv1.ArtifactGeneratorSpec{
		PathPattern: "@repo/{app}",
		Sources: []sourcewatcherv1.SourceReference{
			{Alias: "repo", Kind: KindGitRepository, Name: "repo", Namespace: "apps"},
		},
		OutputArtifacts: []sourcewatcherv1.OutputArtifact{output},
	}, "pathPattern alias kind name namespace artifacts inputsFrom revision originRevision copy from to strategy exclude optional")
	output.Name, output.Namespace, output.InputsFrom = "app-{app}", "{app}", "@repo/settings/{app}.yaml"
	copies := generatorFields(t, &sourcewatcherv1.ArtifactGeneratorSpec{
		PathPattern: "@repo/{app}", OutputArtifacts: []sourcewatcherv1.OutputArtifact{output},
	}, "")
	artifact := copies["artifacts"].([]any)[0].(map[string]any)
	artifact["copy"] = []any{nil, artifact["copy"].([]any)[0], map[string]any{"exclude": []any{}}}
	for _, tc := range []struct {
		name string
		spec map[string]any
	}{
		{"absent", nil},
		{"empty", map[string]any{"sources": []any{}, "artifacts": []any{}}},
		{"null", map[string]any{"sources": nil, "artifacts": nil, "pathPattern": nil, "commonMetadata": nil, "managedNamespaces": nil, "serviceAccountName": ""}},
		{"incomplete", map[string]any{"sources": []any{nil, map[string]any{}, map[string]any{"kind": KindGitRepository, "name": "repo"}}}},
		{"namespaces", map[string]any{"sources": []any{map[string]any{"namespace": ""}, map[string]any{"namespace": nil}, map[string]any{"namespace": "apps"}}}},
		{"metadata", map[string]any{"commonMetadata": map[string]any{"labels": map[string]string{"app": "test"}, "annotations": map[string]any{"null": nil}}}},
		{"metadata_object_then_null", metadata},
		{"managed_empty", map[string]any{"managedNamespaces": map[string]any{"metadata": map[string]any{}}}},
		{"metadata_empty_object_then_null", map[string]any{
			"CommonMetadata": map[string]any{}, "commonMetadata": nil,
		}},
		{"metadata_partial_then_null", map[string]any{
			"CommonMetadata": map[string]any{"annotations": map[string]any{"bad": 1}, "labels": map[string]string{"keep": "one"}},
			"commonMetadata": nil,
		}},
		{"copies", copies},
		{"mixed_case_fields", upper},
		{"mixed_case_exclude_type", map[string]any{"artifacts": []any{map[string]any{"copy": []any{map[string]any{"Exclude": 1}}}}}},
		{"namespace_type", map[string]any{"sources": []any{map[string]any{"namespace": 1}}}},
		{"source_type", map[string]any{"sources": []any{"invalid"}}},
		{"sources_type", map[string]any{"sources": "invalid"}},
		{"artifact_type", map[string]any{"artifacts": []any{1}}},
		{"artifacts_type", map[string]any{"artifacts": "invalid"}},
		{"pattern_type", map[string]any{"pathPattern": []any{}}},
		{"metadata_type", map[string]any{"commonMetadata": []any{}}},
		{"copy_type", map[string]any{"artifacts": []any{map[string]any{"copy": []any{false}}}}},
		{"exclude_type", map[string]any{"artifacts": []any{map[string]any{"copy": []any{map[string]any{"exclude": []any{1}}}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data, err := json.Marshal(tc.spec)
			assert.NoError(t, err)
			var prior fingerprintSpecification
			priorErr := json.Unmarshal(data, &prior)
			doc := manifesttest.Document(&sourcewatcherv1.ArtifactGenerator{Name: "generator"})
			doc["spec"] = tc.spec
			parsed, err := parseRawObject(doc)
			assert.NoError(t, err)
			raw := &RawObject{Spec: tc.spec}
			before, directBefore := Fingerprint(parsed), Fingerprint(raw)
			got, err := parsed.ArtifactGeneratorSpec()
			direct, directErr := raw.ArtifactGeneratorSpec()
			assert.Equal(t, err == nil, priorErr == nil)
			assert.Equal(t, directErr == nil, err == nil)
			assert.Diff(t, direct.ArtifactGeneratorSpec, got.ArtifactGeneratorSpec)
			assert.Diff(t, direct.sourceNamespaces, got.sourceNamespaces)
			assert.Diff(t, direct.emptyStrategies, got.emptyStrategies)
			assert.Equal(t, Fingerprint(got), Fingerprint(prior))
			gotBytes, err := json.Marshal(got)
			assert.NoError(t, err)
			priorBytes, err := json.Marshal(prior)
			assert.NoError(t, err)
			assert.Diff(t, gotBytes, priorBytes)
			switch tc.name {
			case "absent", "null":
				assert.Equal(t, got.CommonMetadata == nil, true)
			case "metadata_object_then_null":
				assert.Equal(t, Fingerprint(got), SHA256Hex(priorBytes))
				assert.Equal(t, bytes.Contains(gotBytes, []byte(`\u003ctag\u003e`)), true)
				assert.Equal(t, got.CommonMetadata != nil, true)

				var want, encoded bytes.Buffer
				baseEncoder := json.NewEncoder(&want)
				baseEncoder.SetEscapeHTML(false)
				assert.NoError(t, baseEncoder.Encode(prior))
				encoder := json.NewEncoder(&encoded)
				encoder.SetEscapeHTML(false)
				assert.NoError(t, encoder.Encode(got))
				assert.Diff(t, encoded.Bytes(), want.Bytes())
				streamed, streamErr := jsonv2.Marshal(got, json.DefaultOptionsV1(), jsontext.EscapeForHTML(false))
				assert.NoError(t, streamErr)
				assert.Diff(t, streamed, bytes.TrimSuffix(want.Bytes(), []byte("\n")))
			case "metadata_empty_object_then_null", "metadata_partial_then_null":
				assert.Equal(t, got.CommonMetadata != nil, true)
			}
			if priorErr != nil {
				wantType, wantOK := errors.AsType[*json.UnmarshalTypeError](priorErr)
				gotType, gotOK := errors.AsType[*json.UnmarshalTypeError](directErr)
				assert.FatalIf(t, !wantOK || !gotOK, "want a JSON type error, got %v and %v", wantType, gotType)
				assert.Equal(t, gotType.Field, wantType.Field)
				assert.Equal(t, gotType.Value, wantType.Value)
				assert.Equal(t, gotType.Offset, wantType.Offset)
				return
			}
			got.sourceNamespaces = make([]bool, len(got.Sources))
			for i := range got.Sources {
				fields, _ := tc.spec["sources"].([]any)[i].(map[string]any)
				_, present := fields[namespaceKey]
				assert.Equal(t, direct.SourceNamespaceSet(i), present)
				got.sourceNamespaces[i] = !present
			}
			assert.Equal(t, Fingerprint(got), Fingerprint(prior))
			mutateGeneratorSpec(&got)
			mutateGeneratorSpec(&direct)
			again, err := parsed.ArtifactGeneratorSpec()
			assert.NoError(t, err)
			original, err := raw.ArtifactGeneratorSpec()
			assert.NoError(t, err)
			assert.Diff(t, again.ArtifactGeneratorSpec, original.ArtifactGeneratorSpec)
			assert.Equal(t, Fingerprint(parsed), before)
			assert.Equal(t, Fingerprint(raw), directBefore)
		})
	}
}

func generatorFields(t *testing.T, spec *sourcewatcherv1.ArtifactGeneratorSpec, uppercase string) map[string]any {
	t.Helper()
	wire := string(manifesttest.JSON(spec).Raw)
	for key := range strings.FieldsSeq(uppercase) {
		wire = strings.ReplaceAll(wire, strconv.Quote(key)+":", strconv.Quote(strings.ToUpper(key[:1])+key[1:])+":")
	}
	var fields map[string]any
	assert.NoError(t, json.Unmarshal([]byte(wire), &fields))
	return fields
}

func mutateGeneratorSpec(spec *ArtifactGeneratorSpec) {
	if spec.CommonMetadata != nil && spec.CommonMetadata.Labels != nil {
		spec.CommonMetadata.Labels["app"] = "changed"
	}
	if spec.CommonMetadata != nil && spec.CommonMetadata.Annotations != nil {
		spec.CommonMetadata.Annotations["null"] = "changed"
	}
	if len(spec.OutputArtifacts) > 0 && len(spec.OutputArtifacts[0].Copy) > 1 {
		spec.OutputArtifacts[0].Copy[1].Exclude[0] = "changed"
	}
	if len(spec.OutputArtifacts) != 0 {
		spec.OutputArtifacts[0].Name = "changed"
	}
}

func TestArtifactGeneratorSpec_SourceContainers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		spec map[string]any
	}{
		{"typed_list", map[string]any{"sources": []map[string]any{{"name": "repo"}}}},
		{"uppercase_list", map[string]any{"Sources": []any{map[string]any{"name": "repo"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := &RawObject{Spec: tc.spec}
			raw.Kind, raw.APIVersion = KindArtifactGenerator, SourceExtensionsDomain+"/v1beta1"
			_, err := raw.ArtifactGeneratorSpec()
			assert.ErrorIf(t, err == nil, "noncanonical sources container decoded without an error")
			assert.Equal(t, raw.ReferenceCapacity().References, 0)
			assert.Equal(t, len(slices.Collect(References(raw, ReferenceRelations))), 0)
		})
	}
}

func TestArtifactGeneratorSpec_DeclarationPositions(t *testing.T) {
	t.Parallel()
	raw := &RawObject{
		APIVersion: sourcewatcherv1.GroupVersion.String(),
		Kind:       sourcewatcherv1.ArtifactGeneratorKind,
		Namespace:  "apps",
		Spec: generatorFields(t, &sourcewatcherv1.ArtifactGeneratorSpec{
			Sources: []sourcewatcherv1.SourceReference{{Alias: "repo", Kind: KindGitRepository, Name: "repo"}},
			OutputArtifacts: []sourcewatcherv1.OutputArtifact{{
				Name: "literal", InputsFrom: "@repo/config/stage/../values*.yaml",
				Copy: []sourcewatcherv1.CopyOperation{{From: "@repo/payload/one/**"}},
			}},
		}, ""),
	}
	sources := raw.Spec["sources"].([]any)
	sources[0].(map[string]any)["namespace"] = nil
	raw.Spec["sources"] = append([]any{map[string]any{}}, sources...)
	output := raw.Spec["artifacts"].([]any)[0].(map[string]any)
	output["copy"].([]any)[0].(map[string]any)["exclude"] = 1
	before := Fingerprint(raw)
	refs := slices.Collect(References(raw, ReferenceRelations))
	assert.Equal(t, len(refs), 2)
	assert.Equal(t, refs[0].Position, 0)
	assert.Equal(t, refs[0].Name, "")
	assert.Equal(t, refs[1].Position, 1)
	assert.Equal(
		t,
		refs[1].NamedResource,
		NamedResource{Group: SourceDomain, Kind: KindGitRepository, Namespace: "apps", Name: "repo"},
	)
	assert.Equal(t, refs[1].BindsSource(), true)
	assert.Diff(t, refs[0].Files, []string(nil))
	assert.Diff(t, refs[1].Files, []string{"config/values*.yaml", "payload/one"})
	assert.Equal(t, refs[1].Subtree, true)
	assert.Equal(t, refs[1].NamespaceDefault, true)
	targets := ProducerTargets(raw)
	assert.Equal(t, len(targets), 1)
	assert.Equal(t, targets[0].Name, "literal")
	decoded, err := raw.ArtifactGeneratorSpec()
	assert.Equal(t, len(decoded.Sources), len(refs))
	assert.Equal(t, decoded.Sources[refs[1].Position].Alias, "repo")
	assert.Equal(t, decoded.SourceNamespaceSet(refs[1].Position), true)
	assert.Equal(t, decoded.Sources[refs[0].Position].Alias, "")
	assert.ErrorIf(t, err == nil, "malformed copy metadata decoded without an error")
	catalog := CatalogObject(raw, raw.Named())
	encoded, err := EncodeCatalog(catalog)
	assert.NoError(t, err)
	restored, err := DecodeCatalog(encoded)
	assert.NoError(t, err)
	for _, obj := range []BaseManifest{catalog, restored} {
		assert.Equal(t, len(slices.Collect(References(obj, ReferenceRelations))), 0)
		assert.Diff(t, ProducerTargets(obj), targets)
	}
	for ref := range References(raw, ReferenceRelations) {
		ref.NamedResource.Name = "mutated"
		assert.Equal(t, ref.Name, "mutated")
	}
	after := slices.Collect(References(raw, ReferenceRelations))
	if diff := cmp.Diff(refs, after, cmp.AllowUnexported(Reference{})); diff != "" {
		t.Errorf("borrowed references changed (-want +got):\n%s", diff)
	}
	assert.Equal(t, Fingerprint(raw), before)
}

func TestArtifactGeneratorSpec_CatalogPartialError(t *testing.T) {
	t.Parallel()
	artifact := []any{map[string]any{
		"Name": "bundle", "Namespace": "delivery", "Copy": []any{map[string]any{"From": "@repo/base"}},
	}}
	partial := []any{map[string]any{
		"name": false, "copy": []any{map[string]any{"to": "@artifact/base"}},
	}}
	for _, tc := range []struct {
		name    string
		full    map[string]any
		catalog map[string]any
	}{
		{
			name:    "empty_managed_namespaces",
			full:    map[string]any{"ManagedNamespaces": map[string]any{}, "pathPattern": true},
			catalog: map[string]any{"artifacts": nil, "managedNamespaces": map[string]any{}, "pathPattern": true},
		},
		{
			name: "populated_managed_namespaces",
			full: map[string]any{
				"MANAGEDNAMESPACES": map[string]any{"allowedNames": []any{"apps"}, "prune": true},
				"pathPattern":       true,
			},
			catalog: map[string]any{"artifacts": nil, "managedNamespaces": map[string]any{}, "pathPattern": true},
		},
		{
			name:    "earlier_error",
			full:    map[string]any{"commonMetadata": true, "pathPattern": true},
			catalog: map[string]any{"artifacts": nil, "pathPattern": true},
		},
		{
			name: "earlier_field",
			full: map[string]any{
				"commonMetadata": map[string]any{"labels": map[string]any{"team": "apps"}},
				"pathPattern":    true,
			},
			catalog: map[string]any{"artifacts": nil, "pathPattern": true},
		},
		{
			name: "omitted_error_precedes_colliding_artifacts",
			full: map[string]any{
				"Artifacts": artifact, "CommonMetadata": true,
				"ManagedNamespaces": map[string]any{"prune": 1},
				"PathPattern":       "@repo/{app}", "artifacts": partial, "pathPattern": true,
			},
			catalog: map[string]any{
				"Artifacts": artifact, "PathPattern": "@repo/{app}", "artifacts": partial,
				"managedNamespaces": map[string]any{}, "pathPattern": true,
			},
		},
		{
			name: "retained_error_precedes_omitted_error",
			full: map[string]any{
				"ARTIFACTS": partial, "CommonMetadata": true,
				"Artifacts": artifact, "pathPattern": true,
			},
			catalog: map[string]any{"ARTIFACTS": partial, "Artifacts": artifact, "pathPattern": true},
		},
		{
			name: "marker_precedes_error",
			full: map[string]any{
				"ManagedNamespaces": map[string]any{"prune": "invalid"},
				"PathPattern":       "@repo/{app}", "pathPattern": 1,
			},
			catalog: map[string]any{
				"PathPattern": "@repo/{app}", "artifacts": nil, "managedNamespaces": map[string]any{}, "pathPattern": 1,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw := (&RawObject{
				APIVersion: SourceExtensionsDomain + "/v1beta1", Kind: KindArtifactGenerator,
				Namespace: "apps", Name: "generator", Spec: tc.full,
			}).initArtifactGeneratorSpec()
			catalog := CatalogObject(raw, raw.Named()).(*RawObject)
			assert.Diff(t, catalog.Spec, tc.catalog)
			encoded, err := EncodeCatalog(catalog)
			assert.NoError(t, err)
			restoredObject, err := DecodeCatalog(encoded)
			assert.NoError(t, err)
			restored := restoredObject.(*RawObject)
			for _, object := range []*RawObject{raw, catalog, restored} {
				fields := tc.catalog
				if object == raw {
					fields = tc.full
				}
				wire, err := json.Marshal(fields)
				assert.NoError(t, err)
				var prior fingerprintSpecification
				priorErr := json.Unmarshal(wire, &prior)
				var want artifactGeneratorDecodeView
				wantErr := json.Unmarshal(wire, &want)
				got, gotErr := object.ArtifactGeneratorSpec()
				assert.Equal(t, Fingerprint(got), Fingerprint(prior))
				priorType, priorOK := errors.AsType[*json.UnmarshalTypeError](priorErr)
				_, wantOK := errors.AsType[*json.UnmarshalTypeError](wantErr)
				gotType, gotOK := errors.AsType[*json.UnmarshalTypeError](gotErr)
				assert.FatalIf(
					t,
					!wantOK || !gotOK || !priorOK,
					"want JSON type errors, got %v, %v and %v",
					priorErr,
					wantErr,
					gotErr,
				)
				assert.Equal(t, gotErr.Error(), "decode spec: "+wantErr.Error())
				assert.Equal(t, gotType.Field, priorType.Field)
				assert.Equal(t, gotType.Value, priorType.Value)
				assert.Equal(t, gotType.Offset, priorType.Offset)
			}
			assert.Diff(t, ProducerTargets(catalog), ProducerTargets(raw))
			assert.Diff(t, ProducerTargets(restored), ProducerTargets(raw))
		})
	}
}

func TestArtifactGeneratorSpec_MixedCaseDeclarations(t *testing.T) {
	t.Parallel()
	wantPolicy := &sourcewatcherv1.ManagedNamespaces{
		AllowedNames: []string{"true"},
		Prune:        true,
		Metadata: &sourcewatcherv1.ManagedNamespacesMetadata{
			FromSource: &sourcewatcherv1.NamespaceMetadataFromSource{
				Path:               "@repo/metadata/{app}.yaml",
				AllowedLabels:      map[string]string{"app": "true"},
				AllowedAnnotations: map[string]string{"owner": "true"},
			},
			From: []sourcewatcherv1.NamespaceMetadataFrom{
				{Namespace: "*", Strategy: sourcewatcherv1.MergeStrategy, Labels: map[string]string{"app": "one"}},
				{
					Namespace:   "delivery",
					Strategy:    sourcewatcherv1.OverrideStrategy,
					Annotations: map[string]string{"owner": "two"},
				},
			},
		},
	}
	generator := &sourcewatcherv1.ArtifactGenerator{
		Name:      "generator",
		Namespace: "apps",
		Spec: sourcewatcherv1.ArtifactGeneratorSpec{
			Sources: []sourcewatcherv1.SourceReference{
				{Alias: "repo", Kind: KindGitRepository, Name: "repo", Namespace: "input"},
			},
			PathPattern:        "@repo/clusters/{app}",
			ServiceAccountName: "offline",
			ManagedNamespaces:  wantPolicy,
			OutputArtifacts: []sourcewatcherv1.OutputArtifact{
				{Name: "literal", Copy: []sourcewatcherv1.CopyOperation{{From: "@repo/common/file"}}},
				{Name: "bundle-{app}", Namespace: "delivery"},
				{Name: "route", Namespace: "delivery-{app}"},
			},
		},
	}
	doc := manifesttest.Document(generator)
	fields := generatorFields(
		t,
		&generator.Spec,
		"alias kind name namespace pathPattern artifacts copy from serviceAccountName managedNamespaces allowedNames prune metadata fromSource path allowedLabels allowedAnnotations strategy labels annotations",
	)
	// The case variants merge by position. The explicit null and empty strategy retain their wire presence.
	fields["PATHPATTERN"], fields["pathPattern"] = "@wrong/{app}", nil
	fields["artifacts"] = []any{
		map[string]any{"copy": []any{map[string]any{"to": "@artifact/common/file"}, map[string]any{"strategy": ""}}},
		map[string]any{"originRevision": "@repo"},
		map[string]any{},
	}
	doc["spec"] = fields
	parsed, err := parseRawObject(doc)
	assert.NoError(t, err)
	assert.Equal(t, parsed.WithNamespace("other").(*RawObject).generator == parsed.generator, true)
	refs := slices.Collect(References(parsed, ReferenceRelations))
	assert.Equal(t, len(refs), 1)
	assert.Equal(t, parsed.ReferenceCapacity().References, len(refs))
	assert.Equal(
		t,
		refs[0].NamedResource,
		NamedResource{Group: SourceDomain, Kind: KindGitRepository, Namespace: "input", Name: "repo"},
	)
	assert.Equal(t, refs[0].NamespaceDefault, false)
	assert.Diff(t, refs[0].Files, []string{"clusters", "common/file", "metadata"})
	spec, err := parsed.ArtifactGeneratorSpec()
	assert.NoError(t, err)
	assert.Equal(t, spec.ServiceAccountName, "offline")
	assert.Equal(t, spec.SourceNamespaceSet(0), false)
	assert.Equal(t, spec.PathPattern, "@repo/clusters/{app}")
	assert.Equal(t, spec.OutputArtifacts[0].Copy[0].From, "@repo/common/file")
	assert.Equal(t, spec.OutputArtifacts[0].Copy[0].To, "@artifact/common/file")
	policy := spec.ManagedNamespaces
	assert.FatalIf(
		t,
		policy == nil || policy.Metadata == nil || policy.Metadata.FromSource == nil,
		"missing namespace policy",
	)
	assert.Diff(t, policy, wantPolicy)
	pristine, err := parsed.ArtifactGeneratorSpec()
	assert.NoError(t, err)
	before := Fingerprint(pristine)
	policy.Prune = false
	policy.AllowedNames[0] = "false"
	policy.Metadata.FromSource.Path = "@artifact/other"
	policy.Metadata.FromSource.AllowedLabels["app"] = "false"
	policy.Metadata.FromSource.AllowedAnnotations["owner"] = "false"
	policy.Metadata.From[0].Labels["app"] = "changed"
	policy.Metadata.From[1].Annotations["owner"] = "changed"
	policy.Metadata.From[1].Namespace = "*"
	assert.Equal(t, Fingerprint(spec) == before, false)
	again, err := parsed.ArtifactGeneratorSpec()
	assert.NoError(t, err)
	assert.Diff(t, again.ArtifactGeneratorSpec, pristine.ArtifactGeneratorSpec)
	assert.Equal(t, Fingerprint(again), before)

	target := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "delivery", Name: "bundle-prod"}
	literal := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: "literal"}
	fixed := NamedResource{Kind: "Namespace", Name: "delivery"}
	dynamic := NamedResource{Kind: "Namespace", Name: "delivery-prod"}
	want := []ProducerTarget{
		{NamedResource: literal}, {NamedResource: target}, {NamedResource: fixed}, {NamedResource: dynamic},
	}
	catalog := CatalogObject(parsed, parsed.Named())
	assert.Diff(t, catalog.(*RawObject).Spec, map[string]any{
		"Artifacts": parsed.Spec["Artifacts"], "artifacts": parsed.Spec["artifacts"],
		"PATHPATTERN": parsed.Spec["PATHPATTERN"], "PathPattern": parsed.Spec["PathPattern"], "pathPattern": nil,
		"managedNamespaces": map[string]any{},
	})
	data, err := EncodeCatalog(catalog)
	assert.NoError(t, err)
	decoded, err := DecodeCatalog(data)
	assert.NoError(t, err)
	againData, err := EncodeCatalog(decoded)
	assert.NoError(t, err)
	assert.Diff(t, againData, data)
	for _, obj := range []BaseManifest{parsed, catalog, decoded} {
		assert.Equal(t, obj.(*RawObject).generator != nil, true)
		assert.Equal(t, ProducerNeedsCandidates(obj), true)
		assert.Diff(t, ProducerTargets(obj, target, dynamic), want)
	}
	assert.Equal(t, catalog.ReferenceCapacity().References, 0)
	assert.Equal(t, decoded.ReferenceCapacity().References, 0)
	compact, err := decoded.(*RawObject).ArtifactGeneratorSpec()
	assert.NoError(t, err)
	assert.Diff(t, compact.ManagedNamespaces, &sourcewatcherv1.ManagedNamespaces{})
	assert.Equal(t, compact.PathPattern, pristine.PathPattern)
	assert.Diff(t, compact.OutputArtifacts, pristine.OutputArtifacts)
	live, err := catalog.(*RawObject).ArtifactGeneratorSpec()
	assert.NoError(t, err)
	assert.Diff(t, live.ArtifactGeneratorSpec, compact.ArtifactGeneratorSpec)
	for _, snapshot := range []*ArtifactGeneratorSpec{&pristine, &live, &compact} {
		assert.Equal(t, len(snapshot.OutputArtifacts[0].Copy), 2)
		assert.Equal(t, snapshot.EmptyCopyStrategy(0, 0), false)
		assert.Equal(t, snapshot.EmptyCopyStrategy(0, 1), true)
	}
}
