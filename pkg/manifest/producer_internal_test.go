package manifest

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/home-operations/flate/internal/core/artifactsyntax"
	"github.com/home-operations/flate/internal/testutil/assert"
)

func secret(ns, name string, keys ...string) ProducerTarget {
	return ProducerTarget{
		Kind: KindSecret, Namespace: ns, Name: name,
		Keys: KeySet{Names: keys, Complete: true},
	}
}

func TestProducerTargets(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		raw  *RawObject
		want []ProducerTarget
	}{
		{
			name: "ExternalSecret explicit target.name",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "app-creds",
				Spec: map[string]any{"target": map[string]any{"name": "app-values"}},
			},
			want: []ProducerTarget{{Kind: KindSecret, Namespace: "default", Name: "app-values"}},
		},
		{
			name: "ExternalSecret no target falls back to own name",
			raw: &RawObject{
				Kind:       "ExternalSecret",
				APIVersion: "external-secrets.io/v1",
				Namespace:  "staging",
				Name:       "my-secret",
				Spec:       map[string]any{},
			},
			want: []ProducerTarget{{Kind: KindSecret, Namespace: "staging", Name: "my-secret"}},
		},
		{
			name: "ExternalSecret template.data declares the output keys",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "app-creds",
				Spec: map[string]any{"target": map[string]any{"template": map[string]any{
					"data": map[string]any{"PASSWORD": "{{ .pw }}", "USERNAME": "{{ .user }}"},
				}}},
			},
			want: []ProducerTarget{secret("default", "app-creds", "PASSWORD", "USERNAME")},
		},
		{
			name: "ExternalSecret without template declares data[].secretKey",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "app-creds",
				Spec: map[string]any{"data": []any{
					map[string]any{"secretKey": "TOKEN"},
					map[string]any{"secretKey": "API_KEY"},
				}},
			},
			want: []ProducerTarget{secret("default", "app-creds", "API_KEY", "TOKEN")},
		},
		{
			name: "ExternalSecret dataFrom-only declares nothing",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "app-creds",
				Spec: map[string]any{"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "vault/app"}}}},
			},
			want: []ProducerTarget{{Kind: KindSecret, Namespace: "default", Name: "app-creds"}},
		},
		{
			name: "ExternalSecret mixed dataFrom leaves coverage incomplete",
			raw: &RawObject{
				Kind:       "ExternalSecret",
				APIVersion: "external-secrets.io/v1",
				Namespace:  "default",
				Name:       "mixed",
				Spec: map[string]any{
					"data":     []any{map[string]any{"secretKey": "TOKEN"}},
					"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "remote"}}},
				},
			},
			want: []ProducerTarget{
				{Kind: KindSecret, Namespace: "default", Name: "mixed", Keys: KeySet{Names: []string{"TOKEN"}}},
			},
		},
		{
			name: "ExternalSecret template output remains complete with dataFrom",
			raw: &RawObject{
				Kind:       "ExternalSecret",
				APIVersion: "external-secrets.io/v1",
				Namespace:  "default",
				Name:       "template",
				Spec: map[string]any{
					"target": map[string]any{
						"template": map[string]any{"data": map[string]any{"OUTPUT": "{{ .value }}"}},
					},
					"data":     []any{map[string]any{"secretKey": "TOKEN"}},
					"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "remote"}}},
				},
			},
			want: []ProducerTarget{secret("default", "template", "OUTPUT")},
		},
		{
			name: "ExternalSecret Replace discards explicit and remote input keys",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{
					"target": map[string]any{"template": map[string]any{
						"mergePolicy": "Replace",
						"data":        map[string]any{"OUTPUT": "{{ .value }}"},
					}},
					"data":     []any{map[string]any{"secretKey": "TOKEN"}},
					"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "remote"}}},
				},
			},
			want: []ProducerTarget{secret("default", "template", "OUTPUT")},
		},
		{
			name: "ExternalSecret Merge combines sorted unique template and input keys",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{
					"target": map[string]any{"template": map[string]any{
						"mergePolicy": "Merge",
						"data":        map[string]any{"OUTPUT": "{{ .value }}", "SHARED": "template"},
					}},
					"data": []any{
						map[string]any{"secretKey": "TOKEN"},
						map[string]any{"secretKey": "SHARED"},
						map[string]any{"secretKey": "API_KEY"},
						map[string]any{"secretKey": "TOKEN"},
					},
				},
			},
			want: []ProducerTarget{secret("default", "template", "API_KEY", "OUTPUT", "SHARED", "TOKEN")},
		},
		{
			name: "ExternalSecret Merge preserves names with reversed input order",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{
					"target": map[string]any{"template": map[string]any{
						"mergePolicy": "Merge",
						"data":        map[string]any{"OUTPUT": "{{ .value }}", "SHARED": "template"},
					}},
					"data": []any{
						map[string]any{"secretKey": "TOKEN"},
						map[string]any{"secretKey": "API_KEY"},
						map[string]any{"secretKey": "SHARED"},
						map[string]any{"secretKey": "TOKEN"},
					},
				},
			},
			want: []ProducerTarget{secret("default", "template", "API_KEY", "OUTPUT", "SHARED", "TOKEN")},
		},
		{
			name: "ExternalSecret Merge with remote inputs leaves coverage incomplete",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{
					"target": map[string]any{"template": map[string]any{
						"mergePolicy": "Merge",
						"data":        map[string]any{"OUTPUT": "{{ .value }}"},
					}},
					"data":     []any{map[string]any{"secretKey": "TOKEN"}},
					"dataFrom": []any{map[string]any{"extract": map[string]any{"key": "remote"}}},
				},
			},
			want: []ProducerTarget{{
				Kind: KindSecret, Namespace: "default", Name: "template",
				Keys: KeySet{Names: []string{"OUTPUT", "TOKEN"}},
			}},
		},
		{
			name: "ExternalSecret imported templates leave template coverage incomplete",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{"target": map[string]any{"template": map[string]any{
					"data":         map[string]any{"OUTPUT": "{{ .value }}"},
					"templateFrom": []any{map[string]any{"literal": "IMPORTED: {{ .value }}"}},
				}}},
			},
			want: []ProducerTarget{{
				Kind: KindSecret, Namespace: "default", Name: "template",
				Keys: KeySet{Names: []string{"OUTPUT"}},
			}},
		},
		{
			name: "ExternalSecret imported templates leave explicit input coverage incomplete",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{
					"target": map[string]any{"template": map[string]any{
						"templateFrom": []any{map[string]any{"literal": "IMPORTED: {{ .value }}"}},
					}},
					"data": []any{map[string]any{"secretKey": "TOKEN"}},
				},
			},
			want: []ProducerTarget{{
				Kind: KindSecret, Namespace: "default", Name: "template",
				Keys: KeySet{Names: []string{"TOKEN"}},
			}},
		},
		{
			name: "ExternalSecret empty templateFrom keeps template coverage complete",
			raw: &RawObject{
				Kind: "ExternalSecret", APIVersion: "external-secrets.io/v1", Namespace: "default", Name: "template",
				Spec: map[string]any{"target": map[string]any{"template": map[string]any{
					"data":         map[string]any{"OUTPUT": "{{ .value }}"},
					"templateFrom": []any{},
				}}},
			},
			want: []ProducerTarget{secret("default", "template", "OUTPUT")},
		},
		{
			name: "SealedSecret template.metadata.name + encryptedData keys",
			raw: &RawObject{
				Kind: "SealedSecret", APIVersion: "bitnami.com/v1alpha1", Namespace: "prod", Name: "sealed",
				Spec: map[string]any{
					"template":      map[string]any{"metadata": map[string]any{"name": "sealed-db"}},
					"encryptedData": map[string]any{"password": "AgB...", "username": "AgC..."},
				},
			},
			want: []ProducerTarget{secret("prod", "sealed-db", "password", "username")},
		},
		{
			name: "SealedSecret no template falls back to own name, no keys",
			raw: &RawObject{
				Kind:       "SealedSecret",
				APIVersion: "bitnami.com/v1alpha1",
				Namespace:  "prod",
				Name:       "sealed-db",
				Spec:       map[string]any{},
			},
			want: []ProducerTarget{secret("prod", "sealed-db")},
		},
		{
			name: "ObjectBucketClaim produces a Secret and a ConfigMap named after the claim",
			raw: &RawObject{
				Kind:       "ObjectBucketClaim",
				APIVersion: "objectbucket.io/v1alpha1",
				Namespace:  "default",
				Name:       "netbox-obc",
			},
			want: []ProducerTarget{
				{Kind: KindSecret, Namespace: "default", Name: "netbox-obc"},
				{Kind: KindConfigMap, Namespace: "default", Name: "netbox-obc"},
			},
		},
		{
			name: "non-producer kind",
			raw:  &RawObject{Kind: "Certificate", Namespace: "default", Name: "tls"},
			want: nil,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			{
				before := *c.raw
				before.Spec = DeepCopyMap(c.raw.Spec)
				got := ProducerTargets(c.raw)
				assert.ErrorIf(t, !reflect.DeepEqual(got, c.want), "targets = %#v, want %#v", got, c.want)
				assert.Diff(t, c.raw.Spec, before.Spec)
			}
		})
	}
}

func TestProducerTargets_ForeignAPIGroup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ kind, group string }{
		{"ExternalSecret", "external-secrets.io"},
		{"SealedSecret", "bitnami.com"},
		{"ObjectBucketClaim", "objectbucket.io"},
		{"ArtifactGenerator", watcherv1.GroupVersion.Group},
	} {
		for _, group := range []string{"example.com/v1", tc.group + ".example.com/v1", "", "v1"} {
			t.Run(tc.kind+"/"+group, func(t *testing.T) {
				t.Parallel()
				raw := &RawObject{
					Kind:       tc.kind,
					APIVersion: group,
					Name:       "producer",
					Namespace:  "apps",
					Spec:       map[string]any{"artifacts": []any{map[string]any{"name": "output"}}},
				}
				{
					got := ProducerTargets(raw)
					assert.ErrorIf(t, len(got) != 0, "foreign producer targets = %v, want none", got)
				}
			})
		}
	}
}

func TestProducerTargets_TypedManifests(t *testing.T) {
	t.Parallel()

	for _, obj := range []BaseManifest{&Kustomization{}, &HelmRelease{}, &HelmRepository{}, &HelmChartSource{}, &GitRepository{}, &OCIRepository{}, &ExternalArtifact{}, &Bucket{}, &ResourceSet{}, &ResourceSetInputProvider{}, &ConfigMap{}, &Secret{}} {
		{
			got := ProducerTargets(obj)
			assert.FatalIf(t, got != nil, "%T contributes cluster-only targets: %v", obj, got)
		}
	}
}

func TestProducerTargets_ArtifactGenerator(t *testing.T) {
	t.Parallel()
	ea := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: "api-prod"}
	for _, tc := range []struct {
		name, pattern, template, candidate string
		want                               bool
	}{
		{"literal", "", "api-prod", "", true},
		{"dynamic", "@repo/apps/{app}/{env}", "{app}-{env}", "api-prod", true},
		{"no_candidates", "@repo/{app}", "{app}", "", false},
		{"literal_mismatch", "@repo/{app}", "app-{app}", "api-prod", false},
		{"empty_capture", "@repo/{app}", "api-{app}", "api-", false},
		{"repeated", "@repo/{app}", "{app}-{app}", "api-api", true},
		{"alternate_split", "@repo/{app}", "{app}-{app}", "api-v2-api-v2", true},
		{"unequal_repeated", "@repo/{app}", "{app}-{app}", "api-web", false},
		{"adjacent", "@repo/{app}/{env}", "{app}{env}-{app}", "apiprod-api", true},
		{"adjacent_repeated", "@repo/{app}", "{app}{app}", "apiapi", true},
		{"search_budget", "@repo/{a}/{b}/{c}/{d}/{e}/{f}/{g}/{h}/{i}/{j}", "{a}{b}{c}{d}{e}{f}{g}{h}{i}{j}{a}", strings.Repeat("a", 62) + "b", false},
		{"search_budget_late_match", "@repo/{a}/{b}/{c}", "{a}{b}{c}{a}", strings.Repeat("a", 12) + "bcc" + strings.Repeat("a", 12) + "b", false},
		{"undeclared", "@repo/{app}", "{env}", "prod", false},
		{"duplicate_pattern", "@repo/{app}/{app}", "{app}", "api", false},
		{"missing_pattern_close", "@repo/{app", "{app}", "api", false},
		{"missing_pattern_open", "@repo/app}", "{app}", "api", false},
		{"missing_alias", "apps/{app}", "{app}", "api", false},
		{"empty_alias", "@/{app}", "{app}", "api", false},
		{"invalid_capture", "@repo/{app-name}", "{app-name}", "api", false},
		{"digit_capture", "@repo/{1app}", "{1app}", "api", false},
		{"invalid_label_key", "@repo/{_app}", "{_app}", "api", false},
		{"missing_name_close", "@repo/{app}", "{app", "api", false},
		{"missing_name_open", "@repo/{app}", "app}", "api", false},
		{"empty_name_capture", "@repo/{app}", "{}", "api", false},
		{"invalid_candidate", "@repo/{app}", "{app}", "API", false},
		{"invalid_capture_value", "@repo/{app}", "x{app}x", "x-api-x", false},
		{"empty_name", "", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ea := ea
			raw := &RawObject{
				APIVersion: watcherv1.GroupVersion.String(),
				Kind:       watcherv1.ArtifactGeneratorKind,
				Namespace:  "apps",
				Name:       "generator",
				Spec: map[string]any{
					"pathPattern": tc.pattern,
					"artifacts":   []any{map[string]any{"name": tc.template}},
				},
			}
			var candidates []NamedResource
			if tc.candidate != "" {
				ea.Name = tc.candidate
				candidates = []NamedResource{ea}
			}
			got := ProducerTargets(raw, candidates...)
			var want []ProducerTarget
			if tc.want {
				ea.Name = tc.template
				if tc.candidate != "" {
					ea.Name = tc.candidate
				}
				want = []ProducerTarget{{NamedResource: ea}}
			}
			assert.FatalIf(t, !reflect.DeepEqual(got, want), "targets = %#v, want %#v", got, want)
		})
	}
}

func TestArtifactMatch_Budget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, template, candidate string
		budget                    int
		want                      bool
	}{
		{"exhausted", "{a}{b}{c}{d}{e}{f}{g}{h}{i}{j}{a}", strings.Repeat("a", 62) + "b", artifactMatchBudget, false},
		{"zero", "{a}", "a", 0, false},
		{"terminal_exhausted", "", "", 0, false},
		{"terminal_sufficient", "", "", 1, true},
		{"capture_attempt_exhausted", "{a}", "a", 1, false},
		{"acceptance_exhausted", "{a}", "a", 2, false},
		{"sufficient", "{a}", "a", 3, true},
		{"last_capture", "{a}", "a-b", 3, true},
		{"following_literal", "{a}-{b}", "abc-end", 8, true},
		{"repeated_sufficient", "{a}-{a}", "a-a", 5, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testArtifactMatchBudgetCase(t, &tc)
		},
		)
	}
}

func TestProducerTargets_ArtifactCandidates(t *testing.T) {
	t.Parallel()
	t.Run("selector scope", func(t *testing.T) {
		t.Parallel()
		raw := &RawObject{
			APIVersion: SourceExtensionsDomain + "/v1beta1", Kind: KindArtifactGenerator, Namespace: "generator",
			Spec: map[string]any{
				"pathPattern": "@repo/{team}",
				"artifacts":   []any{map[string]any{"name": "api-{team}", "namespace": "prod-{team}"}},
			},
		}
		byNamespace := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "prod-one"}
		byName := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "*", Name: "api-one"}
		otherNamespace, otherName := byNamespace, byName
		otherNamespace.Namespace, otherName.Name = "dev-one", "web"
		assert.Diff(t, ProducerTargets(raw, byName, otherName, byNamespace, otherNamespace),
			[]ProducerTarget{{NamedResource: byName}, {NamedResource: byNamespace}})
	})
	t.Run("identity_pair", func(t *testing.T) {
		t.Parallel()
		raw := &RawObject{
			APIVersion: SourceExtensionsDomain + "/v1beta1", Kind: KindArtifactGenerator, Namespace: "generator",
			Spec: map[string]any{
				"pathPattern": "@repo/{left}/{right}",
				"artifacts": []any{
					map[string]any{"name": "fixed", "namespace": "elsewhere"},
					map[string]any{"name": "defaulted"},
					map[string]any{"name": "literal", "namespace": "{left}"},
					map[string]any{"name": "{left}-{left}", "namespace": "{left}{right}"},
				},
			},
		}
		fixed := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "elsewhere", Name: "fixed"}
		defaulted := NamedResource{
			Group:     SourceDomain,
			Kind:      KindExternalArtifact,
			Namespace: "generator",
			Name:      "defaulted",
		}
		literalName := NamedResource{
			Group:     SourceDomain,
			Kind:      KindExternalArtifact,
			Namespace: "abcd",
			Name:      "literal",
		}
		both := literalName
		both.Name = "ab-ab"
		inconsistent := both
		inconsistent.Name = "bc-bc"
		assert.Equal(t, ProducerNeedsCandidates(raw), true)
		assert.Diff(t, ProducerTargets(raw), []ProducerTarget{{NamedResource: fixed}, {NamedResource: defaulted}})
		assert.Diff(
			t,
			ProducerTargets(raw, literalName, both, inconsistent),
			[]ProducerTarget{
				{NamedResource: both},
				{NamedResource: literalName},
				{NamedResource: fixed},
				{NamedResource: defaulted},
			},
		)
		spec, err := raw.ArtifactGeneratorSpec()
		assert.NoError(t, err)
		resolved, err := spec.ResolveOutput(
			&spec.OutputArtifacts[3], "generator",
			map[string]string{"left": "ab", "right": "cd"},
			nil,
		)
		assert.NoError(t, err)
		assert.Equal(t, resolved.Artifact, both)
	})
	t.Run("managed namespace identities", func(t *testing.T) {
		t.Parallel()
		raw := &RawObject{
			APIVersion: SourceExtensionsDomain + "/v1beta1", Kind: KindArtifactGenerator, Namespace: "generator",
			Spec: map[string]any{
				"pathPattern":       "@repo/{tenant}/{app}",
				"managedNamespaces": map[string]any{},
				"artifacts": []any{
					map[string]any{"name": "a-{app}", "namespace": "fixed"},
					map[string]any{"name": "b-{app}", "namespace": "fixed"},
					map[string]any{"name": "{app}-{tenant}", "namespace": "{tenant}"},
					map[string]any{"name": "implicit"},
					map[string]any{"name": "own", "namespace": "generator"},
				},
			},
		}
		fixed := NamedResource{Kind: "Namespace", Name: "fixed"}
		dynamic := NamedResource{Kind: "Namespace", Name: "tenant-a"}
		own := NamedResource{Kind: "Namespace", Name: "generator"}
		namespaced := NamedResource{Kind: "Namespace", Namespace: "generator", Name: "tenant-a"}
		artifact := NamedResource{
			Group:     SourceDomain,
			Kind:      KindExternalArtifact,
			Namespace: "tenant-a",
			Name:      "api-tenant-a",
		}
		mismatch := artifact
		mismatch.Name = "api-tenant-b"
		want := []ProducerTarget{
			{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "generator", Name: "implicit"},
			{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "generator", Name: "own"},
			{NamedResource: fixed},
		}
		assert.Diff(t, ProducerTargets(raw), want)
		want = slices.Insert(want, 2, ProducerTarget{NamedResource: artifact})
		want = append(want, ProducerTarget{NamedResource: dynamic})
		assert.Diff(t, ProducerTargets(raw, own, namespaced, dynamic, dynamic, artifact, mismatch), want)
		spec, err := raw.ArtifactGeneratorSpec()
		assert.NoError(t, err)
		captures := map[string]string{"tenant": "tenant-a", "app": "api"}
		resolved, err := spec.ResolveOutput(&spec.OutputArtifacts[2], raw.Namespace, captures, captures)
		assert.NoError(t, err)
		assert.Equal(t, resolved.Artifact, artifact)
		assert.Equal(t, resolved.Namespace, dynamic)
		captures["tenant"] = raw.Namespace
		resolved, err = spec.ResolveOutput(&spec.OutputArtifacts[2], raw.Namespace, captures, captures)
		assert.NoError(t, err)
		assert.Equal(t, resolved.Namespace, NamedResource{})
	})
	t.Run("invalid identity template", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ field, template, diagnostic string }{
			{"name", "api}", "missing opening brace"},
			{"namespace", "{tenant", "missing closing brace"},
			{"name", "api-{}", "empty capture variable"},
			{"namespace", "{tenant.bad}", "must be a valid capture name"},
			{"namespace", "{missing}", "is not defined by pathPattern"},
		} {
			t.Run(tc.template, func(t *testing.T) {
				t.Parallel()
				fields := map[string]any{"name": "api", "namespace": "{tenant}"}
				fields[tc.field] = tc.template
				generator := &RawObject{
					Kind: KindArtifactGenerator, APIVersion: SourceExtensionsDomain + "/v1beta1",
					Spec: map[string]any{"pathPattern": "@repo/{tenant}", "artifacts": []any{fields}},
				}
				target := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "team", Name: "api"}
				assert.Equal(t, len(ProducerTargets(generator, target)), 0)
				spec, err := generator.ArtifactGeneratorSpec()
				assert.NoError(t, err)
				_, err = spec.ResolveOutput(&spec.OutputArtifacts[0], "apps", map[string]string{"tenant": "team"}, nil)
				assert.FatalIf(
					t,
					err == nil || !strings.Contains(err.Error(), tc.diagnostic),
					"template error = %v",
					err,
				)
			})
		}
	})
	ea := NamedResource{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: "api-prod"}
	raw := &RawObject{
		APIVersion: watcherv1.GroupVersion.String(),
		Kind:       watcherv1.ArtifactGeneratorKind,
		Namespace:  "apps",
		Name:       "generator",
		Spec: map[string]any{
			"pathPattern": "@repo/{app}",
			"artifacts": []any{
				map[string]any{"name": "z"},
				map[string]any{"name": "{app}"},
				map[string]any{"name": "api-prod"},
				map[string]any{"name": "z"},
				nil,
				map[string]any{"name": 1},
			},
		},
	}
	want := []ProducerTarget{
		{NamedResource: ea},
		{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: "z"},
	}
	{
		got := ProducerTargets(raw, ea, ea)
		assert.FatalIf(t, !reflect.DeepEqual(got, want), "targets = %v, want %v", got, want)
	}
	raw.Spec["artifacts"] = []any{map[string]any{"name": "{app}"}}
	for _, tc := range []struct {
		name string
		edit func(*NamedResource)
	}{
		{"group", func(id *NamedResource) { id.Group = "foreign.example" }},
		{"kind", func(id *NamedResource) { id.Kind = KindGitRepository }},
		{"namespace", func(id *NamedResource) { id.Namespace = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id := ea
			tc.edit(&id)
			{
				got := ProducerTargets(raw, id)
				assert.FatalIf(t, len(got) != 0, "foreign candidate: %v", got)
			}
		})
	}
	for _, spec := range []map[string]any{nil, {}, {"artifacts": "wrong"}, {"artifacts": []any{"wrong", nil}}} {
		cloned := *raw
		cloned.Spec = spec
		{
			got := ProducerTargets(&cloned, ea)
			assert.FatalIf(t, len(got) != 0, "invalid spec: %v", got)
		}
	}
}

//nolint:paralleltest // testing.AllocsPerRun measures process-wide allocation counters for no-op producer targets.
//nolint:paralleltest // testing.AllocsPerRun measures process-wide allocation counters for no-op producer targets.
func TestProducerTargets_NoOpAllocations(t *testing.T) {
	for _, obj := range []BaseManifest{&Kustomization{}, &RawObject{Kind: "Unrelated"}} {
		{
			got := testing.AllocsPerRun(10, func() { ProducerTargets(obj) })
			assert.FatalIf(t, got != 0, "%T: %v allocations", obj, got)
		}
	}
}

func TestProducerTargets_CandidateRequirement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		obj  BaseManifest
		want bool
	}{
		{name: "nil"},
		{name: "typed", obj: &Kustomization{}},
		{name: "fixed", obj: &RawObject{APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Spec: map[string]any{"artifacts": []any{map[string]any{"name": "literal"}}}}},
		{name: "malformed_copy", obj: &RawObject{APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Spec: map[string]any{"artifacts": []any{map[string]any{"name": "app-{app}", "copy": "invalid"}}}}, want: true},
		{name: "dynamic", obj: &RawObject{APIVersion: watcherv1.GroupVersion.String(), Kind: watcherv1.ArtifactGeneratorKind, Spec: map[string]any{"artifacts": []any{map[string]any{"name": "app-{app}"}}}}, want: true},
		{name: "foreign", obj: &RawObject{APIVersion: "example.com/v1", Kind: watcherv1.ArtifactGeneratorKind, Spec: map[string]any{"artifacts": []any{map[string]any{"name": "app-{app}"}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			{
				got := ProducerNeedsCandidates(tc.obj)
				assert.FatalIf(t, got != tc.want, "candidate requirement = %t, want %t", got, tc.want)
			}
		})
	}
}

func BenchmarkProducerTargets_ArtifactGenerator(b *testing.B) {
	for _, tc := range []struct{ name, template, candidate string }{
		{"NoCandidates", "{app}", ""},
		{"Literal", "api", ""},
		{"Repeated", "{app}-{app}", "api-v2-api-v2"},
		{"Adjacent", "{app}{env}-{app}", "apiprod-api"},
		{"Adversarial", "{app}{env}{app}{env}{app}", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab"},
		{"Incompatible", "app-{app}", "api"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			raw, err := parseRawObject(
				manifesttest.Document(
					&watcherv1.ArtifactGenerator{
						Name:      "generator",
						Namespace: "apps",
						Spec: watcherv1.ArtifactGeneratorSpec{
							OutputArtifacts: []watcherv1.OutputArtifact{{Name: tc.template}},
							PathPattern:     "@repo/{app}/{env}",
						},
					},
				),
			)
			if err != nil {
				b.Fatal(err)
			}
			var candidates []NamedResource
			if tc.candidate != "" {
				candidates = []NamedResource{
					{Group: SourceDomain, Kind: KindExternalArtifact, Namespace: "apps", Name: tc.candidate},
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				ProducerTargets(raw, candidates...)
			}
		})
	}
}

func testArtifactMatchBudgetCase(t *testing.T, testCaseInput *struct {
	name      string
	template  string
	candidate string
	budget    int
	want      bool
},
) {
	t.Helper()

	captures := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	tokens, _, err := artifactsyntax.Tokens(testCaseInput.template, captures, nil, false)
	assert.FatalIf(t, err != nil, "%v", err)
	bound := make([]string, len(captures))
	budget := testCaseInput.budget
	if got := artifactMatch(tokens, testCaseInput.candidate, bound, &budget); got != testCaseInput.want {
		t.Errorf("match = %t, want %t", got, testCaseInput.want)
	}
	assert.ErrorIf(t, budget != 0, "remaining budget = %d, want zero", budget)
	if !testCaseInput.want {
		for _, value := range bound {
			assert.FatalIf(t, value != "", "rejected match retained bindings: %v", bound)
		}
	}
}
