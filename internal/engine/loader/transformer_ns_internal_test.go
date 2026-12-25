package loader

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/core/kustpath"
	"github.com/home-operations/flate/internal/engine/kustomize/kustomizeinput"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func namespaceTransformer() *builtins.NamespaceTransformerPlugin {
	return &builtins.NamespaceTransformerPlugin{Namespace: ".invalid", FieldSpecs: []types.FieldSpec{
		{Path: "metadata/name", Kind: "Namespace", CreateIfNotPresent: true},
		{
			Path:               "spec/targetNamespace",
			Group:              kustomizev1.GroupVersion.Group,
			Kind:               kustomizev1.KustomizationKind,
			CreateIfNotPresent: true,
		},
	}}
}

// writeFlatopsOverlay lays down the flatops namespace-overlay shape: an
// overlay kustomization.yaml that pulls in a transformers/ subtree whose
// `namespace:` directive feeds the shared NamespaceTransformer.
func writeFlatopsOverlay(t *testing.T, root, ns string) {
	t.Helper()
	testutil.WriteFile(
		t,
		root,
		"apps/"+ns+"/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Resources:    []string{"./namespace.yaml", "./" + ns + "/ks.yaml"},
				Transformers: []string{"./transformers"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/"+ns+"/transformers/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: ns, Resources: []string{"../../../transformers"}}),
	)
	testutil.WriteFile(t, root, "transformers/kustomization.yaml", manifesttest.Resources("./transformer.yaml"))
	testutil.WriteFile(
		t,
		root,
		"transformers/transformer.yaml",
		manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
	)
}

func leafKS(name, path string) *manifest.Kustomization {
	return &manifest.Kustomization{Name: name, Path: path}
}

func TestAdmit_SelfProducedTransformerIdentity(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFlatopsOverlay(t, root, "apps")
	testutil.WriteManifests(t, root, "apps/apps/namespace.yaml", &corev1.Namespace{Name: "apps"})
	const definition = "apps/apps/apps/ks.yaml"
	testutil.WriteManifests(t, root, definition, manifesttest.Kustomization("", "child", "./leaf"))
	testutil.WriteFile(t, root, "leaf/kustomization.yaml", manifesttest.Resources())

	s := store.New()
	parent := &manifest.Kustomization{Name: "parent", Namespace: "flux-system", Path: "./apps/apps"}
	child := leafKS("child", "./leaf")
	s.AddObject(parent)
	l := loaderFixture(s, nil)
	l.SourceRoot = root
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "apps", "apps"))
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))

	for _, tc := range []struct {
		name, namespace string
		want            bool
	}{
		{"transformed", "apps", true},
		{"empty", "", false},
		{"parent fallback", "flux-system", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testAdmitSelfProducedTransformerIdentityCase(
				t,
				&testAdmitSelfProducedTransformerIdentityCaseInputs{s: &s, child: &child, l: &l, tc: &tc},
			)
		},
		)
	}
	t.Run("namespace prediction declines Component-only proof", func(t *testing.T) {
		t.Parallel()
		testAdmitSelfProducedTransformerIdentityNamespacePredictionDeclinesComponentOnlyProof(t)
	},
	)
}

func TestStampTransformerTargetNamespaces_NamespaceTransformer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, authored string
		target         bool
		value          any
		namespaces     []string
		mounted        bool
	}{
		{name: "flatops lifecycle", authored: "flux-system", namespaces: []string{"gpu-operator"}},
		{name: "authored null target", authored: "flux-system", target: true, namespaces: []string{"gpu-operator"}},
		{name: "authored empty target", authored: "flux-system", target: true, value: "", namespaces: []string{"gpu-operator"}},
		{name: "same identity", authored: "gpu-operator", namespaces: []string{"gpu-operator"}},
		{name: "mounted replacement", namespaces: []string{"red", "blue", ""}, mounted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testStampTransformerTargetNamespacesNamespaceTransformerCase(
				t,
				&tc,
			)
		},
		)
	}
}

func TestStampTransformerTargetNamespaces_PlainNamespaceUntouched(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	// A plain `namespace:` directive with NO NamespaceTransformer — the
	// existing metadata.namespace inheritance owns this; we must not
	// stamp targetNamespace.
	testutil.WriteFile(
		t,
		root,
		"apps/plain/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "media", Resources: []string{"./app/ks.yaml"}}),
	)

	s := store.New()
	ks := leafKS("plain", "./apps/plain/app/workload")
	s.AddObject(ks)
	sourceFiles := map[manifest.NamedResource]string{
		ks.Named(): "apps/plain/app/ks.yaml",
	}

	stampForTest(s, sourceFiles, root)

	got, _ := s.Get[*manifest.Kustomization](ks.Named())
	if got.TargetNamespace != "" {
		t.Errorf("TargetNamespace=%q want empty (no NamespaceTransformer)", got.TargetNamespace)
	}
}

func TestStampTransformerTargetNamespaces_TransformerDeclines(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(*builtins.NamespaceTransformerPlugin)
	}{
		{name: "other kind"},
		{"unset only", func(p *builtins.NamespaceTransformerPlugin) { p.UnsetOnly = true }},
		{"no creation", func(p *builtins.NamespaceTransformerPlugin) { p.FieldSpecs[1].CreateIfNotPresent = false }},
		{"foreign group", func(p *builtins.NamespaceTransformerPlugin) { p.FieldSpecs[1].Group = "example.com" }},
		{"foreign version", func(p *builtins.NamespaceTransformerPlugin) { p.FieldSpecs[1].Version = "v2" }},
		{"invalid subject mode", func(p *builtins.NamespaceTransformerPlugin) { p.SetRoleBindingSubjects = "invalid" }},
		{name: "malformed trailing document"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			writeFlatopsOverlay(t, root, "other")
			plugin := namespaceTransformer()
			if tc.edit != nil {
				tc.edit(plugin)
			}
			config := manifesttest.Builtin("apply-ns", plugin)
			if tc.name == "other kind" {
				config.SetKind("LabelTransformer")
			}
			transformer := manifesttest.YAML(config)
			if tc.name == "malformed trailing document" {
				transformer += "---\nbroken: [unclosed\n"
			}
			testutil.WriteFile(t, root, "transformers/transformer.yaml", transformer)
			s := store.New()
			ks := leafKS("other", "./apps/other/other/app")
			s.AddObject(ks)
			stampForTest(s, map[manifest.NamedResource]string{ks.Named(): "apps/other/other/ks.yaml"}, root)
			got, _ := s.Get[*manifest.Kustomization](ks.Named())
			if got.TargetNamespace != "" {
				t.Errorf("TargetNamespace=%q want empty (conditional or invalid transformer)", got.TargetNamespace)
			}
		})
	}
}

func TestStampTransformerTargetNamespaces_DeepestOverlayWins(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	// Outer overlay injects "outer"; an inner overlay nested under it
	// injects "inner". The KS lives under the inner overlay, so inner
	// (the deepest enclosing overlay) wins.
	testutil.WriteFile(
		t,
		root,
		"apps/outer/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Resources: []string{"./inner"}, Transformers: []string{"./transformers"}},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/outer/transformers/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "outer", Resources: []string{"../../../transformers"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/outer/inner/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Resources: []string{"./app/ks.yaml"}, Transformers: []string{"./transformers"}},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/outer/inner/transformers/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "inner", Resources: []string{"../../../../transformers"}}),
	)
	testutil.WriteFile(t, root, "transformers/kustomization.yaml", manifesttest.Resources("./transformer.yaml"))
	testutil.WriteFile(
		t,
		root,
		"transformers/transformer.yaml",
		manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
	)

	s := store.New()
	ks := leafKS("app", "./apps/outer/inner/app/workload")
	s.AddObject(ks)
	sourceFiles := map[manifest.NamedResource]string{
		ks.Named(): "apps/outer/inner/app/ks.yaml",
	}

	stampForTest(s, sourceFiles, root)

	got, _ := s.Get[*manifest.Kustomization](ks.Named())
	if got.TargetNamespace != "inner" {
		t.Errorf("TargetNamespace=%q want inner (deepest overlay)", got.TargetNamespace)
	}
}

func namespaceRule(field string) types.ReplacementField {
	return types.ReplacementField{
		Source: &types.SourceSelector{Kind: "Namespace", FieldPath: "metadata.name"},
		Targets: []*types.TargetSelector{{
			Select:     &types.Selector{Kind: kustomizev1.KustomizationKind, Group: kustomizev1.GroupVersion.Group},
			FieldPaths: []string{field},
			Options:    &types.FieldOptions{Create: true},
		}},
	}
}

// stampReplacementsKS is the shared harness for the replacements-pattern
// tests: store a leaf KS under overlayDir/app, run the stamp, return the
// resolved TargetNamespace.
func stampReplacementsKS(t *testing.T, root, overlayDir, overlayKustomization string) *manifest.Kustomization {
	t.Helper()
	testutil.WriteFile(t, root, overlayDir+"/kustomization.yaml", overlayKustomization)
	s := store.New()
	ks := leafKS("app", "./"+overlayDir+"/app/workload")
	s.AddObject(ks)
	sourceFiles := map[manifest.NamedResource]string{
		ks.Named(): overlayDir + "/app/ks.yaml",
	}
	stampForTest(s, sourceFiles, root)
	got, _ := s.Get[*manifest.Kustomization](ks.Named())
	return got
}

func TestStampTransformerTargetNamespaces_Replacements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, want string
		file       bool
		edit       func(*types.ReplacementField)
	}{
		{name: "inline", want: "storage"},
		{name: "file", file: true, want: "storage"},
		{name: "no namespace"},
		{name: "wrong field", edit: func(r *types.ReplacementField) { r.Targets[0].FieldPaths[0] = "spec.path" }},
		{name: "wrong source kind", edit: func(r *types.ReplacementField) { r.Source.Kind = manifest.KindConfigMap }},
		{name: "source group", edit: func(r *types.ReplacementField) { r.Source.Group = "example.com" }},
		{name: "source version", edit: func(r *types.ReplacementField) { r.Source.Version = "v2" }},
		{name: "source name", edit: func(r *types.ReplacementField) { r.Source.Name = "foreign" }},
		{name: "source namespace", edit: func(r *types.ReplacementField) { r.Source.Namespace = "foreign" }},
		{name: "source options", edit: func(r *types.ReplacementField) { r.Source.Options = &types.FieldOptions{Delimiter: "-", Index: 1} }},
		{name: "source field", edit: func(r *types.ReplacementField) { r.Source.FieldPath = "metadata.labels.namespace" }},
		{name: "source value", edit: func(r *types.ReplacementField) { r.SourceValue = new("foreign") }},
		{name: "target reject", edit: func(r *types.ReplacementField) { r.Targets[0].Reject = []*types.Selector{{Name: "app"}} }},
		{name: "target version", edit: func(r *types.ReplacementField) { r.Targets[0].Select.Version = "v2" }},
		{name: "target name", edit: func(r *types.ReplacementField) { r.Targets[0].Select.Name = "foreign" }},
		{name: "target namespace", edit: func(r *types.ReplacementField) { r.Targets[0].Select.Namespace = "foreign" }},
		{name: "target labels", edit: func(r *types.ReplacementField) { r.Targets[0].Select.LabelSelector = "app=foreign" }},
		{name: "target annotations", edit: func(r *types.ReplacementField) { r.Targets[0].Select.AnnotationSelector = "app=foreign" }},
		{name: "target no creation", edit: func(r *types.ReplacementField) { r.Targets[0].Options.Create = false }},
		{name: "target no options", edit: func(r *types.ReplacementField) { r.Targets[0].Options = nil }},
		{name: "target options", edit: func(r *types.ReplacementField) { r.Targets[0].Options.Delimiter = "-" }},
		{name: "no targets", edit: func(r *types.ReplacementField) { r.Targets = nil }},
		{name: "file and source", file: true, edit: func(r *types.ReplacementField) { r.Source = &types.SourceSelector{Kind: "Namespace"} }},
		{name: "file and targets", file: true, edit: func(r *types.ReplacementField) {
			r.Targets = []*types.TargetSelector{{Select: &types.Selector{Kind: kustomizev1.KustomizationKind}}}
		}},
		{name: "file and source value", file: true, edit: func(r *types.ReplacementField) { r.SourceValue = new("foreign") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			rule := namespaceRule("spec.targetNamespace")
			if tc.file {
				testutil.WriteFile(
					t,
					root,
					"components/replacements/ks.yaml",
					manifesttest.YAML([]types.ReplacementField{rule}),
				)
				rule = types.ReplacementField{Path: "../../components/replacements/ks.yaml"}
			}
			if tc.edit != nil {
				tc.edit(&rule)
			}
			config := types.Kustomization{
				Namespace:    "storage",
				Replacements: []types.ReplacementField{rule},
				Resources:    []string{"./app/ks.yaml"},
			}
			if tc.name == "no namespace" {
				config.Namespace = ""
			}
			overlay := manifesttest.YAML(config)
			got := stampReplacementsKS(t, root, "apps/storage", overlay)
			if got.TargetNamespace != tc.want {
				t.Fatalf("TargetNamespace=%q want %q", got.TargetNamespace, tc.want)
			}
		})
	}
}

// A malformed overlay kustomization.yaml (namespace must be a scalar, not a
// map) parses to ok=false and yields no stamp — best-effort, never a panic.
func TestStampTransformerTargetNamespaces_MalformedOverlayIgnored(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	got := stampReplacementsKS(
		t,
		root,
		"apps/storage",
		strings.Replace(
			manifesttest.YAML(types.Kustomization{Namespace: "unexpected", Resources: []string{"./app/ks.yaml"}}),
			"unexpected",
			"{unexpected: map}",
			1,
		),
	)
	if got.TargetNamespace != "" {
		t.Errorf("TargetNamespace=%q want empty (malformed overlay)", got.TargetNamespace)
	}
}

// A `replacements: {path:}` whose external file is malformed (a map where a
// list of rules is expected) yields no stamp rather than a panic.
func TestStampTransformerTargetNamespaces_MalformedReplacementsFileIgnored(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "components/replacements/ks.yaml", "this: is not a list\n")
	got := stampReplacementsKS(
		t,
		root,
		"apps/storage",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:    "storage",
				Replacements: []types.ReplacementField{{Path: "../../components/replacements/ks.yaml"}},
				Resources:    []string{"./app/ks.yaml"},
			},
		),
	)
	if got.TargetNamespace != "" {
		t.Errorf("TargetNamespace=%q want empty (malformed replacements file)", got.TargetNamespace)
	}
}

// A KS whose ancestor dirs carry no kustomization.yaml at all resolves to no
// injected namespace (the walk terminates cleanly at the repo root).
func TestStampTransformerTargetNamespaces_NoEnclosingOverlay(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	s := store.New()
	ks := leafKS("bare", "./apps/bare/app/workload")
	s.AddObject(ks)
	sourceFiles := map[manifest.NamedResource]string{ks.Named(): "apps/bare/app/ks.yaml"}
	stampForTest(s, sourceFiles, root)
	got, _ := s.Get[*manifest.Kustomization](ks.Named())
	if got.TargetNamespace != "" {
		t.Errorf("TargetNamespace=%q want empty (no enclosing overlay)", got.TargetNamespace)
	}
}

func TestResolve_TransformerRejections(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, base, ref string }{
		{"empty", "apps/x", ""},
		{"remote scheme", "apps/x", "https://example.com/repo//base?ref=v1"},
		{"absolute", "apps/x", "/etc/passwd"},
		{"escapes repo root", "apps/x", "../../../../../../etc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			{
				got, ok := kustpath.Resolve(tc.base, tc.ref, kustpath.Transformer)
				assert.ErrorIf(t, ok, "kustpath.Resolve(%q,%q)=(%q,true), want rejected", tc.base, tc.ref, got)
			}
			{
				got, ok := kustomizeinput.Local(".", tc.base, tc.ref)
				assert.ErrorIf(t, ok, "kustomizeinput.Local(%q,%q)=(%q,true), want rejected", tc.base, tc.ref, got)
			}
		})
	}
	{
		got, ok := kustpath.Resolve("apps/x", "../shared", kustpath.Transformer)
		assert.ErrorIf(
			t,
			!ok || got != "apps/shared",
			"kustpath.Resolve(apps/x,../shared)=(%q,%v), want (apps/shared,true)",
			got,
			ok,
		)
	}
	{
		got, ok := kustomizeinput.Local(".", "apps/x", "../shared")
		assert.ErrorIf(
			t,
			!ok || got != "apps/shared",
			"kustomizeinput.Local(apps/x,../shared)=(%q,%v), want (apps/shared,true)",
			got,
			ok,
		)
	}
}

func TestSubtreeHasNamespaceTransformer_DepthCapAndCycle(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	for _, depth := range []int{transformerScanMaxDepth, transformerScanMaxDepth + 1} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			t.Parallel()
			tempDirRoot := t.TempDir()
			for i := range depth {
				testutil.WriteFile(
					t,
					tempDirRoot,
					fmt.Sprintf("d%d/kustomization.yaml", i),
					manifesttest.Resources("../d"+strconv.Itoa(i+1)),
				)
			}
			testutil.WriteFile(
				t,
				tempDirRoot,
				fmt.Sprintf("d%d/kustomization.yaml", depth),
				manifesttest.Resources("transformer.yaml"),
			)
			testutil.WriteFile(
				t,
				tempDirRoot,
				fmt.Sprintf("d%d/transformer.yaml", depth),
				manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
			)
			got := new(
				readerForTest(tempDirRoot),
			).subtreeHasNamespaceTransformer(tempDirRoot, "d0", map[string]struct{}{}, nil)

			assert.FatalIf(t, got != (depth == transformerScanMaxDepth), "proof at depth %d = %t", depth, got)
		})
	}
	testutil.WriteFile(
		t,
		root,
		"component/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Components: []string{"nested"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"component/nested/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"transformer.yaml"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"component/nested/transformer.yaml",
		manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
	)

	assert.FatalIf(
		t,
		new(readerForTest(root)).subtreeHasNamespaceTransformer(root, "component", map[string]struct{}{}, nil),
		"%s",
		"Component edge supplied namespace proof",
	)

	// A reference cycle a → b → a must terminate (visited set) and return false.
	testutil.WriteFile(t, root, "cyc/a/kustomization.yaml", manifesttest.Resources("../b"))
	testutil.WriteFile(t, root, "cyc/b/kustomization.yaml", manifesttest.Resources("../a"))

	assert.ErrorIf(
		t,
		new(readerForTest(root)).subtreeHasNamespaceTransformer(root, "cyc/a", map[string]struct{}{}, nil),
		"%s",
		"want false on a reference cycle (must not loop)",
	)
}

// Deepest enclosing overlay wins for the replacements pattern too.
type testAdmitSelfProducedTransformerIdentityCaseInputs struct {
	s     **store.Store
	child **manifest.Kustomization
	l     **Loader
	tc    *struct {
		name      string
		namespace string
		want      bool
	}
}

func testAdmitSelfProducedTransformerIdentityCase(
	t *testing.T,
	testCaseInput *testAdmitSelfProducedTransformerIdentityCaseInputs,
) {
	t.Helper()
	const definition = "apps/apps/apps/ks.yaml"

	id := testutil.KustomizationID(testCaseInput.tc.namespace, (*testCaseInput.child).Name)
	if _, ok := (*testCaseInput.s).Get[*manifest.Kustomization](id); ok {
		t.Errorf("stored identity %s present=%t, want %t", id, ok, testCaseInput.tc.want)
	}
	record, ok := (*testCaseInput.l).Index.Records[id]
	if ok != testCaseInput.tc.want {
		t.Errorf("indexed identity %s present=%t, want %t", id, ok, testCaseInput.tc.want)
	}

	assert.ErrorIf(
		t,
		testCaseInput.tc.want && record.File != definition,
		"identity %s definition=%q, want %q",
		id,
		record.File,
		definition,
	)
}

func testAdmitSelfProducedTransformerIdentityNamespacePredictionDeclinesComponentOnlyProof(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Resources: []string{"ks.yaml"}, Transformers: []string{"proof"}}),
	)
	testutil.WriteManifests(t, root, "entry/ks.yaml", manifesttest.Kustomization("", "child", "./leaf"))
	testutil.WriteFile(
		t,
		root,
		"entry/proof/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "forbidden", Components: []string{"component"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"entry/proof/component/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"transformer.yaml"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"entry/proof/component/transformer.yaml",
		manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
	)
	testutil.WriteFile(t, root, "leaf/kustomization.yaml", manifesttest.Resources())
	st := store.New()
	st.AddObject(&manifest.Kustomization{Name: "parent", Namespace: "flux-system", Path: "./entry"})
	l := loaderFixture(st, nil)
	l.SourceRoot = root
	{
		_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "entry"))
		assert.NoError(t, err)
	}
	assert.NoError(t, l.Admit(t.Context(), root))
	{
		_, found := l.Index.Lookup(testutil.KustomizationID("forbidden", "child"))
		assert.FatalIf(t, found, "%s", "scope namespace prediction accepted a Component-only proof")
	}
	record, found := l.Index.Lookup(testutil.KustomizationID("", "child"))

	assert.FatalIf(
		t,
		!found || record.File != "entry/ks.yaml",
		"%s",
		"declined prediction lost the authored child evidence",
	)
}

func testStampTransformerTargetNamespacesNamespaceTransformerCase(
	t *testing.T,
	testCaseInput *struct {
		name       string
		authored   string
		target     bool
		value      any
		namespaces []string
		mounted    bool
	},
) {
	t.Helper()

	root, local := t.TempDir(), t.TempDir()
	st := store.New()
	source := &manifest.GitRepository{Name: "view"}
	st.AddObject(source)
	l := loaderFixture(st, nil)
	l.SourceRoot = root
	ref := manifesttest.GitSource("", "view")
	implicit := manifesttest.Document(
		manifesttest.KustomizationFrom(testCaseInput.authored, "gpu-operator", "./output", ref),
	)
	if testCaseInput.target {
		implicit["spec"].(map[string]any)["targetNamespace"] = testCaseInput.value
	}
	explicit := manifesttest.KustomizationFrom(testCaseInput.authored, "explicit", "./explicit", ref)
	explicit.Spec.TargetNamespace = "authored"
	doc := manifesttest.YAML(implicit) + "---\n" + manifesttest.YAML(explicit)

	check := func(ns string) {
		for _, name := range []string{"gpu-operator", "explicit"} {
			id := testutil.KustomizationID(ns, name)
			want := ns
			if name == "explicit" {
				want = "authored"
			}
			record, indexed := l.Index.Lookup(id)
			ks, ok := l.IndexedObject(id, record).Obj.(*manifest.Kustomization)

			assert.FatalIf(
				t,
				!indexed || !ok || ks.TargetNamespace != want,
				"%s declaration = %+v, want targetNamespace %q",
				id,
				ks,
				want,
			)

			projected, err := ks.RenderDocument()

			assert.NoError(t, err)

			target, _ := projected["spec"].(map[string]any)["targetNamespace"].(string)

			assert.FatalIf(t, target != want, "%s projected namespace = %v, %v", id, projected, err)

			for _, staleNS := range []string{testCaseInput.authored, "red", "blue"} {
				if staleNS == ns {
					continue
				}
				stale := testutil.KustomizationID(staleNS, name)
				_, indexed := l.Index.Lookup(stale)

				assert.FatalIf(t, st.GetObject(stale) != nil || indexed, "retained stale %s", stale)
			}
		}
	}
	testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletion(
		t,
		&testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletionState{
			testCaseInput: &testCaseInput,
			root:          &root,
			local:         &local,
			st:            &st,
			source:        &source,
			l:             &l,
			doc:           &doc,
			check:         &check,
		},
	)
}

type testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletionState struct {
	testCaseInput **struct {
		name       string
		authored   string
		target     bool
		value      any
		namespaces []string
		mounted    bool
	}
	root   *string
	local  *string
	st     **store.Store
	source **manifest.GitRepository
	l      **Loader
	doc    *string
	check  *func(ns string)
}

func testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletion(
	t *testing.T,
	scope *testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletionState,
) {
	t.Helper()
	for version, ns := range (*scope.testCaseInput).namespaces {
		if (*scope.testCaseInput).mounted {
			replaceTransformerMount(scope, version, ns)
		} else {
			(*scope.local) = (*scope.root)
			writeFlatopsOverlay(t, (*scope.root), ns)
			testutil.WriteFile(t, (*scope.root), "apps/gpu-operator/gpu-operator/ks.yaml", (*scope.doc))
			(*scope.st).SetArtifact(
				(*scope.source).Named(),
				&store.SourceArtifact{
					LocalRoot: (*scope.root),
					LocalPath: (*scope.local),
					FS:        os.DirFS((*scope.local)),
				},
			)
		}
		{
			_, err := (*scope.l).Load(
				t.Context(),
				filepath.Join((*scope.local), "apps", "gpu-operator"),
				manifest.NamedResource{},
				nil,
			)
			assert.NoError(t, err)
		}
		if (*scope.testCaseInput).mounted {
			removedNS := "red"
			if version == 0 {
				removedNS = ""
			}
			removed := testutil.KustomizationID(removedNS, "removed")
			_, indexed := (*scope.l).Index.Lookup(removed)
			if (*scope.st).GetObject(removed) != nil || indexed != (version == 0) {
				t.Fatalf(
					"removed declaration: store=%t index=%t version=%d",
					(*scope.st).GetObject(removed) != nil,
					indexed,
					version,
				)
			}
			if (len(retainedErrorsForTest((*scope.l))) != 0) != (version == 0) {
				t.Fatalf("decode errors after mount version %d: %v", version, retainedErrorsForTest((*scope.l)))
			}
		}
		assert.NoError(t, (*scope.l).Admit(t.Context(), (*scope.root)))
		(*scope.check)(ns)
	}
	{
		err := (*scope.l).FinalizeIndex(t.Context(), (*scope.root), true)
		assert.NoError(t, err)
	}
	(*scope.check)((*scope.testCaseInput).namespaces[len((*scope.testCaseInput).namespaces)-1])
	if (*scope.testCaseInput).mounted {
		(*scope.st).SetArtifact(
			(*scope.source).Named(),
			&store.SourceArtifact{Key: "removed", LocalRoot: (*scope.root), LocalPath: (*scope.local)},
		)
		assert.NoError(t, (*scope.l).Admit(t.Context(), (*scope.root)))
		for _, name := range []string{"gpu-operator", "explicit"} {
			id := testutil.KustomizationID("", name)
			_, indexed := (*scope.l).Index.Lookup(id)

			assert.FatalIf(t, (*scope.st).GetObject(id) != nil || indexed, "%s survived mount removal", id)
		}
	}
}
