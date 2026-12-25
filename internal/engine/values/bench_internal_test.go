package values

import (
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/pkg/manifest"
)

// bigPlatformValuesYAML builds a large nested values document resembling a
// platform-wide values ConfigMap that many HelmReleases reference via a
// single whole-doc valuesFrom. Deep maps + lists, ~tens of KB, so the
// per-HR DeepCopyMap of the cached parse is a measurable cost.
func bigPlatformValuesYAML() string {
	const apps, variables, hosts = 30, 8, 3
	values := map[string]any{"global": map[string]string{"domain": "example.com", "registry": "ghcr.io"}}
	limits := func(cpu, memory int) map[string]string {
		return map[string]string{"cpu": fmt.Sprintf("%dm", cpu), "memory": fmt.Sprintf("%dMi", memory)}
	}
	for app := range apps {
		env := make([]corev1.EnvVar, variables)
		for i := range env {
			env[i] = corev1.EnvVar{Name: fmt.Sprintf("VAR_%d", i), Value: fmt.Sprintf("value-%d-%d", app, i)}
		}
		ingress := make([]map[string]any, hosts)
		for i := range ingress {
			ingress[i] = map[string]any{"host": fmt.Sprintf("app%d-%d.example.com", app, i), "paths": []string{"/"}}
		}
		values[fmt.Sprintf("app%d", app)] = map[string]any{
			"image": map[string]string{
				"repository": fmt.Sprintf("ghcr.io/org/app%d", app),
				"tag":        fmt.Sprintf("v1.%d.0", app),
				"pullPolicy": string(corev1.PullIfNotPresent),
			},
			"resources": map[string]any{"requests": limits(app*10, app*32), "limits": limits(app*20, app*64)},
			"env":       env,
			"ingress":   map[string]any{"enabled": true, "hosts": ingress},
		}
	}
	return manifesttest.YAML(values)
}

// BenchmarkExpandValueReferences_SharedLargeCM is the gate for the
// copy-on-collision optimization: N HelmReleases each reference ONE shared
// large platform-values ConfigMap (whole-doc, no TargetPath), reusing a
// single *Cache. After the first iteration the parse is cached, so each
// subsequent iteration measures the per-HR cost the optimization targets —
// today a full manifest.DeepCopyMap of the cached tree.
func BenchmarkExpandValueReferences_SharedLargeCM(b *testing.B) {
	cm := &manifest.ConfigMap{
		Name: "platform-values", Namespace: "default",
		Data: map[string]any{"values.yaml": bigPlatformValuesYAML()},
	}
	provider := &sliceProvider{ConfigMaps: []*manifest.ConfigMap{cm}}
	ref := manifest.ValuesReference{Kind: "ConfigMap", Name: "platform-values"}
	cache := &Cache{} // shared across all HRs, as in production (one per helm.Client)
	var inputs [1]Result

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		hr := &manifest.HelmRelease{
			Name: "app", Namespace: "default",
			ValuesFrom: []manifest.ValuesReference{ref},
			Values:     map[string]any{"replicaCount": 2},
		}
		if err := ExpandValueReferences(hr, resolveInputsForTest(hr, provider, nil, inputs[:]...), cache); err != nil {
			b.Fatalf("ExpandValueReferences: %v", err)
		}
	}
}

// BenchmarkExpandValueReferences_ManyFromRefs measures ExpandValueReferences
// against an HR with 10 valuesFrom ConfigMap refs — each carrying a
// multi-key YAML document — backed by a sliceProvider. The merge
// chain dominates here; the lookupValueRef path runs once per ref.
func BenchmarkExpandValueReferences_ManyFromRefs(b *testing.B) {
	const n = 10
	cms := make([]*manifest.ConfigMap, 0, n)
	refs := make([]manifest.ValuesReference, 0, n)
	for i := range n {
		name := fmt.Sprintf("values-%d", i)
		// Each CM contributes a small map; ExpandValueReferences merges
		// them all into the final hr.Values.
		data := manifesttest.YAML(map[string]any{
			fmt.Sprintf("layer-%d", i): map[string]string{"k": fmt.Sprintf("v-%d", i)},
			"shared":                   map[string]int{fmt.Sprintf("nested-%d", i): i},
			"counts":                   map[string]int{"total": i},
		})
		cms = append(cms, &manifest.ConfigMap{
			Name: name, Namespace: "default",
			Data: map[string]any{"values.yaml": data},
		})
		refs = append(refs, manifest.ValuesReference{Kind: "ConfigMap", Name: name})
	}
	provider := &sliceProvider{ConfigMaps: cms}
	// Shared Cache across iterations: same valuesFrom refs hit the
	// content-keyed memo and skip yaml.Unmarshal — matches the production
	// pattern where M HRs sharing a platform-wide values CM parse
	// exactly once.
	cache := &Cache{}
	var inputs [n]Result

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		// Fresh HR per iteration — ExpandValueReferences writes hr.Values
		// in place; the merge result accumulates across runs otherwise.
		hr := &manifest.HelmRelease{
			Name: "demo", Namespace: "default",
			ValuesFrom: refs,
			Values:     map[string]any{"image": map[string]any{"repository": "nginx"}},
		}
		if err := ExpandValueReferences(hr, resolveInputsForTest(hr, provider, nil, inputs[:]...), cache); err != nil {
			b.Fatalf("ExpandValueReferences: %v", err)
		}
	}
}

func BenchmarkExpandValueReferences_TargetPaths(b *testing.B) {
	for _, count := range []int{1, 5} {
		b.Run(fmt.Sprintf("targets=%d", count), func(b *testing.B) {
			cm := &manifest.ConfigMap{
				Name:      "platform",
				Namespace: "default",
				Data:      map[string]any{"values.yaml": bigPlatformValuesYAML()},
			}
			inject := &manifest.ConfigMap{
				Name:      "inject",
				Namespace: "default",
				Data:      map[string]any{"value": "replacement"},
			}
			provider := &sliceProvider{ConfigMaps: []*manifest.ConfigMap{cm, inject}}
			refs := make([]manifest.ValuesReference, 0, 1+count)
			refs = append(refs, manifest.ValuesReference{Kind: "ConfigMap", Name: cm.Name})
			for i := range count {
				refs = append(
					refs,
					manifest.ValuesReference{
						Kind:       "ConfigMap",
						Name:       inject.Name,
						ValuesKey:  "value",
						TargetPath: fmt.Sprintf("app%d.image.tag", i),
					},
				)
			}
			cache := &Cache{}
			inputs := make([]Result, 1+count)
			b.ReportAllocs()
			for b.Loop() {
				hr := &manifest.HelmRelease{Name: "app", Namespace: "default", ValuesFrom: refs}
				if err := ExpandValueReferences(
					hr,
					resolveInputsForTest(hr, provider, nil, inputs...),
					cache,
				); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkExpandValueReferences_ManyKeyCM is the gate for the single-key
// valuesFrom lookup. An HR references ONE key of a ConfigMap whose data bag
// carries many keys (the shared-settings / shared-secret shape). The values
// Cache memoizes the yaml.Unmarshal of the referenced key after the first
// iteration, but it is keyed on the *extracted* string, so the bag access in
// lookupValueRef runs every iteration: the old path normalized (and, for a
// Secret, base64-decoded) all 30 keys to return one; the single-key path reads
// only the referenced key. The per-iteration delta is that wasted full-bag
// decode.
func BenchmarkExpandValueReferences_ManyKeyCM(b *testing.B) {
	data := make(map[string]any, 30)
	data["values.yaml"] = manifesttest.YAML(map[string]int{"replicaCount": 3})
	for i := range 29 {
		data[fmt.Sprintf("sibling-%d.yaml", i)] = fmt.Sprintf("key%d: value-%d\n", i, i)
	}
	cm := &manifest.ConfigMap{Name: "shared", Namespace: "default", Data: data}
	provider := &sliceProvider{ConfigMaps: []*manifest.ConfigMap{cm}}
	ref := manifest.ValuesReference{Kind: "ConfigMap", Name: "shared", ValuesKey: "values.yaml"}
	cache := &Cache{}
	var inputs [1]Result

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		hr := &manifest.HelmRelease{
			Name: "app", Namespace: "default",
			ValuesFrom: []manifest.ValuesReference{ref},
		}
		if err := ExpandValueReferences(hr, resolveInputsForTest(hr, provider, nil, inputs[:]...), cache); err != nil {
			b.Fatalf("ExpandValueReferences: %v", err)
		}
	}
}

// BenchmarkExpandPostBuildSubstituteReference_SharedCM measures the
// per-KS cost of the kustomize substitute path against a large shared
// cluster-settings ConfigMap (50 flat vars) — the bjw-s/onedr0p pattern
// where one CM is referenced by substituteFrom across many KSes. Unlike
// the helm valuesFrom path, this does NO yaml.Unmarshal: lookupResourceData
// -> decodeBag is a cheap map[string]any -> map[string]string conversion,
// and the per-KS \n-strip + varname-regex validation run regardless of any
// lookup cache. Quantifies whether memoizing the lookup would pay for the
// threading complexity.
func BenchmarkExpandPostBuildSubstituteReference_SharedCM(b *testing.B) {
	const keys = 50
	data := make(map[string]any, keys)
	for i := range keys {
		data[fmt.Sprintf("VAR_%d", i)] = fmt.Sprintf("value-%d", i)
	}
	cm := &manifest.ConfigMap{Name: "cluster-settings", Namespace: "flux-system", Data: data}
	provider := &sliceProvider{ConfigMaps: []*manifest.ConfigMap{cm}}

	missing := testPermissions(nil)
	var inputs [1]Result
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		// Fresh KS per iteration mirrors a distinct KS reconcile sharing
		// the same substituteFrom CM.
		postBuild := kustomizev1.PostBuild{
			SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "ConfigMap", Name: "cluster-settings"}},
		}
		ks := &manifest.Kustomization{Name: "app", Namespace: "flux-system"}
		ks.PostBuild = &postBuild
		if err := ExpandPostBuildSubstituteReference(
			ks,
			resolveInputsForTest(ks, provider, missing, inputs[:]...),
		); err != nil {
			b.Fatalf("ExpandPostBuildSubstituteReference: %v", err)
		}
	}
}

func BenchmarkExpandPostBuildSubstituteReference_ParseSharedCM(b *testing.B) {
	app := manifesttest.KustomizationFrom("flux-system", "app", "", manifesttest.GitSource("", "apps"))
	app.Spec.PostBuild = manifesttest.SubstituteFrom("ConfigMap", "cluster-settings")
	body, err := yaml.JSONToYAML([]byte(manifesttest.MergePatch(app)))
	if err != nil {
		b.Fatal(err)
	}
	input := string(body)
	data := make(map[string]any, 50)
	for i := range 50 {
		data[fmt.Sprintf("VAR_%d", i)] = fmt.Sprintf("value-%d", i)
	}
	provider := &sliceProvider{
		ConfigMaps: []*manifest.ConfigMap{{Name: "cluster-settings", Namespace: "flux-system", Data: data}},
	}
	missing := testPermissions(nil)
	var inputs [1]Result
	b.ReportAllocs()
	for b.Loop() {
		docs, err := manifest.DecodeDocs(strings.NewReader(input), manifest.IncidentalDocuments)
		if err != nil {
			b.Fatal(err)
		}
		parsed, err := manifest.ParseDoc(docs[0].Document, manifest.ParseDocOptions{DefaultNamespace: ""})
		obj := parsed.Object
		if err != nil {
			b.Fatal(err)
		}
		ks := obj.(*manifest.Kustomization)
		if err := ExpandPostBuildSubstituteReference(
			ks,
			resolveInputsForTest(ks, provider, missing, inputs[:]...),
		); err != nil {
			b.Fatal(err)
		}
		if len(ks.PostBuild.Substitute) != len(data) || ks.PostBuild.Substitute["VAR_49"] != "value-49" {
			b.Fatal("shared ConfigMap substitutions were not expanded")
		}
	}
}

func BenchmarkStoreProvider_Lookup(b *testing.B) {
	for _, count := range []int{1, 4, 16, 32} {
		b.Run(fmt.Sprintf("inputs=%d", count), func(b *testing.B) {
			st := store.New()
			objects := make([]*manifest.ConfigMap, count)
			ids := make([]manifest.NamedResource, count)
			for i := range objects {
				objects[i] = &manifest.ConfigMap{Name: fmt.Sprintf("values-%02d", i), Namespace: "apps"}
				ids[i] = objects[i].Named()
				st.AddObject(objects[i])
			}
			var reads store.ReadSet
			reads.Init(st, manifest.NamedResource{}, nil)
			defer reads.Close()
			provider := NewStoreProvider(&reads, reads.ID())
			for _, id := range ids {
				provider.Lookup(id)
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				if provider.Lookup(ids[i]).Data != objects[i] {
					b.Fatal("lookup returned another input")
				}
				i++
				if i == count {
					i = 0
				}
			}
		})
	}
}
