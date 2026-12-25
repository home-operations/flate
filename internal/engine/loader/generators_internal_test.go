package loader

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestMaterializeGeneratorData_ActualKeySet(t *testing.T) {
	t.Parallel()
	const cipher = "ENC[AES256_GCM,data:fixture,iv:x,tag:y,type:str]"
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		for _, tc := range []struct {
			name    string
			pairs   []types.Pair
			keys    []string
			key     string
			value   manifest.DataValue
			invalid bool
		}{
			{name: "empty"},
			{
				name: "unordered duplicate keys",
				pairs: []types.Pair{
					{Key: "z", Value: "first"}, {Key: "a", Value: "alpha"}, {Key: "z", Value: "last"},
				},
				keys: []string{"a", "z"}, key: "z", value: manifest.DataValue{Value: "last", Found: true},
			},
			{
				name: "cipher valued", pairs: []types.Pair{{Key: "TOKEN", Value: cipher}},
				keys: []string{"TOKEN"}, key: "TOKEN", value: manifest.DataValue{Found: true, Encrypted: true},
			},
			{name: "parse failure", pairs: []types.Pair{{Key: "VALUE", Value: "plain"}}, invalid: true},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				r := generatorRecord{isConfigMap: kind == manifest.KindConfigMap, namespace: "apps"}
				if !tc.invalid {
					r.args.Name = "input"
				}
				generated, err := materializeGeneratorData(&r, tc.pairs)
				if tc.invalid {
					assert.FatalIf(t, err == nil, "invalid generated identity was accepted")
					assert.Equal(t, err.Error(), kind+" missing metadata.name")
					assert.Equal(t, generated.child.Obj == nil, true)
					assert.Diff(t, generated.keys, manifest.KeySet{})
					return
				}
				assert.NoError(t, err)
				assert.Equal(t, generated.child.Obj.Named().Kind, kind)
				assert.Diff(t, generated.keys, manifest.KeySet{Names: tc.keys, Complete: true})
				data, ok := generated.child.Obj.(manifest.Data)
				assert.FatalIf(t, !ok, "generated object has no data")
				assert.Equal(t, data.HasKeys(), len(tc.keys) != 0)
				if tc.key != "" {
					value, valueErr := data.Value(tc.key)
					assert.NoError(t, valueErr)
					assert.Equal(t, value, tc.value)
				}
			})
		}
	}
}

type generatorDataCase struct {
	name, kind, namespace, value, want                     string
	input                                                  types.KvPairSources
	unreadable, existing, symlink, external, escape, probe bool
}

func TestFinalizeIndex_GeneratorData(t *testing.T) {
	t.Parallel()
	const encrypted = "ENC[AES256_GCM,data:fixture,iv:x,tag:y,type:str]"
	fromFile := types.KvPairSources{FileSources: []string{"VALUE=../input.txt"}}
	fromEnv := types.KvPairSources{EnvSources: []string{"../input.txt"}}
	document := map[string]map[string]string{"sops": {"mac": "ENC[fixture]"}}
	jsonDocument, err := json.MarshalIndent(document, "", "  ")
	assert.NoError(t, err)
	embedded := manifesttest.YAML(map[string]string{"enabled": encrypted})
	for _, tc := range []generatorDataCase{
		{name: "unreached_probe", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=fixture"}}, external: true, probe: true},
		{name: "outside_flux_graph", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=fixture"}}, want: "fixture", external: true},
		{name: "missing_file", kind: manifest.KindConfigMap, input: types.KvPairSources{FileSources: []string{"VALUE=missing.txt"}}},
		{name: "outside_root", kind: manifest.KindConfigMap, input: types.KvPairSources{FileSources: []string{"VALUE=../../../outside.txt"}}},
		{name: "resource_outside_root", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=outside"}}, escape: true},
		{name: "symlink_escape", kind: manifest.KindConfigMap, input: types.KvPairSources{FileSources: []string{"VALUE=escape.txt"}}, symlink: true},
		{name: "implicit document", kind: manifest.KindConfigMap, input: fromFile, value: "fixture", want: "fixture"},
		{name: "normalized environment", kind: manifest.KindConfigMap, input: types.KvPairSources{EnvSource: "../input.txt"}, value: "VALUE=fixture", want: "fixture"},
		{name: "inside_root", kind: manifest.KindConfigMap, input: fromFile, value: "fixture", want: "fixture"},
		{name: "outer_namespace", kind: manifest.KindConfigMap, namespace: "outer", input: types.KvPairSources{LiteralSources: []string{"VALUE=fixture"}}, want: "fixture"},
		{name: "real_object_wins", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=generated"}}, existing: true, want: "real"},
		{name: "sops_configmap_unreadable", kind: manifest.KindConfigMap, input: fromEnv, value: "VALUE=" + encrypted, unreadable: true},
		{name: "sops_projected_namespace", kind: manifest.KindSecret, namespace: "outer", input: fromEnv, value: "VALUE=" + encrypted, unreadable: true},
		{name: "sops_secret_unreadable", kind: manifest.KindSecret, input: fromEnv, value: "VALUE=" + encrypted, unreadable: true},
		{name: "sops_secret_preserved", kind: manifest.KindSecret, input: fromFile, value: encrypted, unreadable: true},
		{name: "yaml document", kind: manifest.KindSecret, input: fromFile, value: manifesttest.YAML(document), unreadable: true},
		{name: "json document", kind: manifest.KindSecret, input: fromFile, value: string(jsonDocument), unreadable: true},
		{name: "dotenv document", kind: manifest.KindSecret, input: fromFile, value: "sops_mac=ENC[fixture]", unreadable: true},
		{name: "shortest ini document", kind: manifest.KindSecret, input: fromFile, value: "[sops]", unreadable: true},
		{name: "configmap document", kind: manifest.KindConfigMap, input: fromFile, value: "sops_mac=ENC[fixture]", want: "sops_mac=ENC[fixture]"},
		{name: "disabled document", kind: manifest.KindSecret, input: fromFile, value: "sops_mac=ENC[fixture]", unreadable: true},
		{name: "cleartext_preserved", kind: manifest.KindSecret, input: fromFile, value: "fixture", want: "fixture"},
		{name: "ciphertext literal", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=" + encrypted}}, unreadable: true},
		{name: "ciphertext file", kind: manifest.KindSecret, input: fromFile, value: encrypted, unreadable: true},
		{name: "literal prefix", kind: manifest.KindConfigMap, input: fromEnv, value: "VALUE=documentation: " + encrypted, want: "documentation: " + encrypted},
		{name: "embedded yaml", kind: manifest.KindSecret, input: fromFile, value: embedded, want: embedded},
		{name: "partial framing", kind: manifest.KindConfigMap, input: types.KvPairSources{LiteralSources: []string{"VALUE=ENC[AES256_GCM,data:fixture]"}}, want: "ENC[AES256_GCM,data:fixture]"},
		{name: "encoded-looking plaintext", kind: manifest.KindConfigMap, input: fromFile, value: base64.StdEncoding.EncodeToString([]byte(encrypted)), want: base64.StdEncoding.EncodeToString([]byte(encrypted))},
		{name: "encoded-looking secret", kind: manifest.KindSecret, input: fromFile, value: base64.StdEncoding.EncodeToString([]byte(encrypted)), want: base64.StdEncoding.EncodeToString([]byte(encrypted))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.checkIndex(t, encrypted)
		})
	}
}

func (tc *generatorDataCase) writeGenerators(
	t *testing.T,
	root string,
	pkg *types.Kustomization,
	generators ...types.GeneratorArgs,
) {
	t.Helper()
	for i := range generators {
		if tc.kind == manifest.KindSecret {
			pkg.SecretGenerator = append(pkg.SecretGenerator, types.SecretArgs{GeneratorArgs: generators[i]})
		} else {
			pkg.ConfigMapGenerator = append(pkg.ConfigMapGenerator, types.ConfigMapArgs{GeneratorArgs: generators[i]})
		}
	}
	testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.YAML(pkg))
}

func (tc *generatorDataCase) checkIndex(t *testing.T, encrypted string) {
	t.Helper()
	parent := t.TempDir()
	root := filepath.Join(parent, "repo")
	dir := filepath.Join(root, "apps", "a")
	testutil.WriteFile(t, parent, "outside.txt", "OUTSIDE")
	testutil.WriteFile(t, root, "apps/input.txt", tc.value)
	input := types.GeneratorArgs{Name: "input", Namespace: "inner", KvPairSources: tc.input}
	sibling := types.GeneratorArgs{Name: "sibling", Namespace: "inner", LiteralSources: []string{"VALUE=sibling"}}
	if tc.escape {
		tc.writeGenerators(t, filepath.Join(parent, "outside"), &types.Kustomization{}, input)
		tc.writeGenerators(t, dir, &types.Kustomization{Resources: []string{"../../../outside"}}, sibling)
	} else {
		input.LiteralSources = append(slices.Clone(input.LiteralSources), "CLEAR=readable")
		if tc.unreadable {
			input.LiteralSources = append(input.LiteralSources, "ZULU="+encrypted, "ALPHA="+encrypted)
		}
		tc.writeGenerators(t, dir, &types.Kustomization{Namespace: tc.namespace}, input, sibling)
	}
	if tc.symlink {
		if err := os.Symlink(
			filepath.Join(parent, "outside.txt"),
			filepath.Join(root, "apps", "a", "escape.txt"),
		); err != nil {
			t.Fatal(err)
		}
	}
	st := store.New()
	ks := &manifest.Kustomization{Name: "owner", Namespace: "flux-system", Path: "./apps/a"}
	if tc.name == "implicit document" {
		ks.Path = "./apps"
	}
	if tc.external {
		ks.SourceRef.Kind, ks.SourceRef.Name, ks.SourceRef.Namespace = manifest.KindGitRepository, "external", "flux-system"
		st.AddObject(&manifest.GitRepository{Name: "external", Namespace: "flux-system"})
	}
	st.AddObject(ks)
	id := manifest.NamedResource{Kind: tc.kind, Namespace: cmp.Or(tc.namespace, "inner"), Name: "input"}
	if tc.existing {
		st.AddObject(
			&manifest.ConfigMap{Name: id.Name, Namespace: id.Namespace, Data: map[string]any{"VALUE": "real"}},
		)
	}
	l := loaderFixture(st, nil)
	l.documents = readerForTest(root)
	admitForTest(st, root)
	l.mountSources()
	if tc.probe {
		testutil.WriteManifests(
			t,
			root,
			"apps/a/release.yaml",
			&helmv2.HelmRelease{Name: "excluded", Spec: helmv2.HelmReleaseSpec{Suspend: true}},
		)
		testutil.WriteFile(
			t,
			root,
			"apps/a/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{
					Resources: []string{"release.yaml"},
					ConfigMapGenerator: []types.ConfigMapArgs{
						{Name: "input", Namespace: "inner", LiteralSources: []string{"VALUE=fixture"}},
					},
				},
			),
		)
		l.documents.read(filepath.Join(root, "apps", "a"))
	} else if _, err := l.Load(t.Context(), filepath.Join(root, "apps", "a"), manifest.NamedResource{}, nil); err != nil {
		t.Fatal(err)
	}
	assert.NoError(t, l.FinalizeIndex(t.Context(), root, true))
	tc.checkProductions(t, l, ks, id)
}

func (tc *generatorDataCase) checkData(t *testing.T, obj manifest.Data) {
	t.Helper()
	want := tc.want
	if tc.unreadable {
		want = strings.TrimPrefix(tc.value, "VALUE=")
		if want == "" {
			want = "ENC[AES256_GCM,data:fixture,iv:x,tag:y,type:str]"
		}
	}
	if tc.kind == manifest.KindSecret {
		want = base64.StdEncoding.EncodeToString([]byte(want))
	}
	var got, clearValue any
	switch o := obj.(type) {
	case *manifest.ConfigMap:
		got, clearValue = o.Data["VALUE"], o.Data["CLEAR"]
	case *manifest.Secret:
		got, clearValue = o.Data["VALUE"], o.Data["CLEAR"]
	}
	if !tc.existing {
		wantClear := "readable"
		if tc.kind == manifest.KindSecret {
			wantClear = base64.StdEncoding.EncodeToString([]byte(wantClear))
		}
		assert.FatalIf(t, clearValue != wantClear,
			"CLEAR=%v, want %q", clearValue, wantClear)
	}
	if got != want {
		t.Fatalf("VALUE=%v, want %q", got, want)
	}
}

func (tc *generatorDataCase) checkProductions(
	t *testing.T,
	l *Loader,
	ks *manifest.Kustomization,
	id manifest.NamedResource,
) {
	t.Helper()
	st := l.Store
	if tc.probe {
		assert.FatalIf(t, st.GetObject(id) != nil, "%s", "unreached generator was materialized")

		if _, indexed := l.Index.Lookup(testutil.HelmReleaseID("", "excluded")); indexed {
			t.Fatal("unreached generator scope indexed its application")
		}
		return
	}
	obj := values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(id).Data
	assert.FatalIf(
		t,
		!tc.existing && st.GetObject(id) != nil,
		"%s",
		"generator lookup entered canonical inventory",
	)

	if tc.want == "" && !tc.unreadable {
		assert.FatalIf(t, obj != nil,
			"failed generator materialized: %+v", obj)
	} else {
		tc.checkData(t, obj)
	}
	if obj != nil && !tc.existing {
		want := []string{"CLEAR", "VALUE"}
		if tc.unreadable {
			want = []string{"ALPHA", "CLEAR", "VALUE", "ZULU"}
		}
		references := l.Index.Records[id].ReferenceData
		assert.Equal(t, len(references), 1)
		assert.Diff(t, references[0].Keys, manifest.KeySet{Names: want, Complete: true})
	}
	if tc.unreadable {
		var reads store.ReadSet
		reads.Init(st, ks.Named(), nil)
		reads.GetObject(reads.ID())
		defer reads.Close()
		input := values.NewStoreProvider(&reads, reads.ID()).Lookup(id)
		assert.FatalIf(
			t,
			input.Data == nil,
			"%s",
			"captured generator data missing",
		)

		if got := st.Warnings(); len(got) != 0 {
			t.Fatalf("unaccepted lookup published warnings: %+v", got)
		}
		result := values.Resolve(
			&values.ResolveRequest{
				Reference: manifest.Reference{NamedResource: id, Use: "substituteFrom"},
				Facts:     input,
			},
		)
		assert.NoError(t, result.Err())
		result.ReportWarnings(&reads)
		reads.Accept(store.AssessmentReconciled)
		assert.Diff(t, st.Warnings(), []manifest.Warning{
			{
				Category: manifest.WarnUnresolvedSubstitution,
				Message:  "substituteFrom " + id.String() + " has unreadable variables: ALPHA, VALUE, ZULU; supply a readable document",
				Count:    1,
			},
		})
		value, err := obj.Value("VALUE")
		assert.NoError(t, err)
		assert.Equal(t, value, manifest.DataValue{Found: true, Encrypted: true})
	}
	var owners []manifest.NamedResource
	if !tc.external && !tc.escape {
		owners = []manifest.NamedResource{ks.Named()}
	}
	var got []manifest.NamedResource
	for valueIndex := range l.Index.Records[id].Productions {
		production := l.Index.Records[id].Productions[valueIndex]
		if production.Owner != (manifest.NamedResource{}) {
			got = append(got, production.Owner)
		}
	}
	slices.SortFunc(got, manifest.NamedResource.Compare)
	got = slices.Compact(got)
	assert.FatalIf(t, !slices.Equal(got, owners),
		"Production owners = %v, want %v", got, owners)
	id.Name = "sibling"
	assert.FatalIf(
		t,
		values.NewStoreProvider(st, manifest.NamedResource{}).Lookup(id).Data == nil,
		"%s",
		"failed generator stopped its sibling",
	)
}
