package loader

import (
	"fmt"
	"io/fs"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/resmap"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes builtin plugin types only through this package.

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/go-git/go-git/v6/plumbing/transport"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFinalizeIndex_DuplicateDocumentKeys(t *testing.T) {
	t.Parallel()
	root := testutil.DuplicateKustomizationKeys(t)
	s := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./entry"}
	s.AddObject(owner)
	l := New(s)
	l.SourceRoot = root
	admitForTest(s, root)
	_, err := loadForTest(t.Context(), t, l, filepath.Join(root, "entry"))
	assert.NoError(t, err)
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	for _, file := range []string{"shared/kustomization.yaml", "shared/cm.yaml", "inputs/patch"} {
		assert.Diff(
			t,
			l.Index.Readers[file],
			[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
		)
		assert.ErrorIf(
			t,
			!slices.Contains(ownersForTest(l.Index, file), owner.Named()),
			"owner missing for %s",
			file,
		)
	}
	doc := l.documents.read(filepath.Join(root, "entry")).body
	assert.FatalIf(t, doc == nil, "%s", "duplicate keys discarded the typed document")
	assert.Equal(t, doc.Namespace, "two")
	doc = l.documents.read(filepath.Join(root, "shared")).body
	assert.FatalIf(t, doc == nil || len(doc.Patches) != 1, "%s", "nested duplicate keys discarded the typed patch")
	assert.Equal(t, doc.Patches[0].Path, "../inputs/patch")
	assert.ErrorIf(t, len(l.Index.Readers["inputs/ignored"]) != 0 ||
		slices.Contains(
			ownersForTest(l.Index, "inputs/ignored"),
			owner.Named(),
		), "%s", "discarded duplicate patch gained a reader or owner")
	doc = l.documents.read(filepath.Join(root, "alias")).body
	assert.FatalIf(t, doc == nil, "%s", "alias key discarded the typed document")
	assert.Equal(t, doc.Namespace, "one")
	doc = l.documents.read(filepath.Join(root, "merge")).body
	assert.FatalIf(t, doc == nil, "%s", "duplicate merge keys discarded a typed document")
	assert.Equal(t, doc.Namespace, "one")
	assert.Equal(t, doc.NamePrefix, "pre-")
}

func TestTraversal_ImplicitMountedBoundary(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	documents := documentReader{
		cache: map[string]document{},
		views: map[string]fs.FS{
			root: fstest.MapFS{
				"entry/local.yaml":        manifesttest.ManifestFile(manifesttest.ConfigMap("", "local", nil)),
				"entry/nested/decoy.yaml": {Data: []byte("decoy")},
			},
			filepath.Join(root, "entry", "nested"): fstest.MapFS{
				"private.yaml": manifesttest.ManifestFile(manifesttest.ConfigMap("", "private", nil)),
			},
		},
	}
	walk := traversal{documents: documents, visited: map[graphContext]struct{}{}}
	var visits []string
	walk.walk(t.Context(), graphVisit{root: root, dir: "entry"}, func(v graphVisit) bool {
		visits = append(visits, v.coordinate)
		return true
	})
	assert.Diff(t, visits, []string{"entry/local.yaml"})
}

func TestFinalizeIndex_ConfigurationBoundaries(t *testing.T) {
	t.Parallel()
	for _, mounted := range []bool{false, true} {
		name := "outside root"
		if mounted {
			name = "cross mount"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testFinalizeIndexConfigurationBoundariesCase(
				t,
				&mounted,
			)
		},
		)
	}
}

func TestFinalizeIndex_ConfigurationInvokingLoader(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"configs/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "wrappers", Resources: []string{"nested"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"configs/nested/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Resources: []string{"../plugin.yaml"}, Components: []string{"../component"}},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"configs/component/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{"plugin.yaml"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"configs/component/plugin.yaml",
		manifesttest.Builtin("nested", &builtins.SecretGeneratorPlugin{EnvSources: []string{"extra.env"}}),
	)
	testutil.WriteManifests(
		t,
		root,
		"configs/plugin.yaml",
		manifesttest.Builtin("generated", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"value.txt"}}),
	)
	s := store.New()
	for _, name := range []string{"a", "b"} {
		testutil.WriteFile(
			t,
			root,
			name+"/kustomization.yaml",
			manifesttest.YAML(
				types.Kustomization{Resources: []string{"../configs/plugin.yaml"}, Generators: []string{"../configs"}},
			),
		)
		testutil.WriteFile(t, root, name+"/value.txt", name)
		testutil.WriteFile(t, root, name+"/extra.env", "VALUE="+name)
		s.AddObject(&manifest.Kustomization{Name: name, Namespace: "apps", Path: "./" + name})
	}
	testutil.WriteFile(
		t,
		root,
		"combined/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Resources: []string{"../a", "../b", "dual.yaml"}, Generators: []string{"dual.yaml"}},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"combined/dual.yaml",
		manifesttest.Builtin("dual", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"dual.txt"}}),
	)
	testutil.WriteFile(t, root, "combined/dual.txt", "dual input")
	combined := &manifest.Kustomization{Name: "combined", Namespace: "apps", Path: "./combined"}
	s.AddObject(combined)
	testutil.WriteFile(t, root, "ordinary/kustomization.yaml", manifesttest.Resources("../configs/plugin.yaml"))
	s.AddObject(&manifest.Kustomization{Name: "ordinary", Namespace: "apps", Path: "./ordinary"})
	l := New(s)
	idx := rendererFixture(t, l, root)
	for _, name := range []string{"a", "b"} {
		assert.Diff(
			t,
			idx.Readers[name+"/value.txt"],
			[]manifest.FileReader{
				{Reader: testutil.KustomizationID("apps", name), Source: manifest.BootstrapSourceID},
				{Reader: combined.Named(), Source: manifest.BootstrapSourceID},
			},
		)
		assert.Diff(
			t,
			idx.Readers[name+"/extra.env"],
			[]manifest.FileReader{
				{Reader: testutil.KustomizationID("apps", name), Source: manifest.BootstrapSourceID},
				{Reader: combined.Named(), Source: manifest.BootstrapSourceID},
			},
		)
	}
	assert.Diff(
		t,
		idx.Readers["combined/dual.txt"],
		[]manifest.FileReader{{Reader: combined.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.FatalIf(t, len(idx.Readers["configs/value.txt"]) != 0 || len(idx.Readers["configs/nested/value.txt"]) != 0 ||
		len(idx.Readers["ordinary/value.txt"]) != 0 ||
		len(s.Warnings()) != 0,
		"configuration used its own loader or lost namespace-wrapper proof: %+v", s.Warnings())

	{
		_, exists := idx.Lookup(
			manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "generated", Namespace: "wrappers"},
		)
		assert.FatalIf(t, exists, "%s", "configuration content became a generated object")
	}
}

func TestFinalizeIndex_NestedConfigurationLoader(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		transformer resmap.Configurable
		warn        bool
	}{
		{"metadata", &builtins.NamespaceTransformerPlugin{Namespace: "apps"}, false},
		{"operand", &builtins.PatchTransformerPlugin{Path: "operand-patch"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testFinalizeIndexNestedConfigurationLoaderCase(
				t,
				&tc,
			)
		},
		)
	}
}

func TestLoader_InputRolesAndAdmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		patch    *types.Kustomization
		terminal string
	}{
		{"modern", &types.Kustomization{Patches: []types.Patch{{Path: "terminal.yaml"}}}, "apps/terminal.yaml"},
		//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
		{"strategic", &types.Kustomization{PatchesStrategicMerge: []types.PatchStrategicMerge{"terminal.yaml"}}, "apps/terminal.yaml"},
		{"modern outside", &types.Kustomization{Patches: []types.Patch{{Path: "../inputs/terminal.yaml"}}}, "inputs/terminal.yaml"},
		//nolint:staticcheck // Kustomize still accepts this input in existing repositories.
		{"strategic outside", &types.Kustomization{PatchesStrategicMerge: []types.PatchStrategicMerge{"../inputs/terminal.yaml"}}, "inputs/terminal.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testLoaderInputRolesAndAdmissionCase(t, &tc)
		},
		)
	}
}

func TestAdmit_FluxComponentInputContexts(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "effective"}),
	)
	testutil.WriteFile(
		t,
		root,
		"components/a/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion:   types.ComponentVersion,
				Kind:         types.ComponentKind,
				Resources:    []string{"secret.yaml"},
				Transformers: []string{"https://example.invalid/opaque"},
			},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"components/a/secret.yaml",
		manifesttest.WithSOPS(
			&corev1.Secret{
				Name:       "component",
				StringData: map[string]string{"KEY": "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]"},
			},
			map[string]any{"mac": "encrypted"},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"components/b/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion:         types.ComponentVersion,
				Kind:               types.ComponentKind,
				ConfigMapGenerator: []types.ConfigMapArgs{{Name: "b", FileSources: []string{"value.txt"}}},
			},
		),
	)
	testutil.WriteFile(t, root, "components/b/value.txt", "value")
	s := store.New()
	a := &manifest.Kustomization{Name: "a", Namespace: "apps", Path: "./apps"}
	a.Components = []string{"../components/a", "../components/a", "missing"}
	a.IgnoreMissingComponents = true
	b := &manifest.Kustomization{Name: "b", Namespace: "apps", Path: "./apps"}
	b.Components = []string{"../components/b"}
	s.AddObject(a)
	s.AddObject(b)
	required := &manifest.Kustomization{Name: "required", Namespace: "apps", Path: "./apps"}
	required.Components = []string{"missing"}
	s.AddObject(required)
	l := New(s)
	idx := rendererFixture(t, l, root)
	assert.Diff(
		t,
		idx.Readers["apps/kustomization.yaml"],
		[]manifest.FileReader{
			{Reader: a.Named(), Source: manifest.BootstrapSourceID},
			{Reader: b.Named(), Source: manifest.BootstrapSourceID},
			{Reader: required.Named(), Source: manifest.BootstrapSourceID},
		},
	)
	assert.Diff(
		t,
		idx.Readers["components/a/secret.yaml"],
		[]manifest.FileReader{{Reader: a.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.Diff(
		t,
		idx.Readers["components/b/value.txt"],
		[]manifest.FileReader{{Reader: b.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.Diff(
		t,
		idx.Readers["apps/missing"],
		[]manifest.FileReader{{Reader: required.Named(), Source: manifest.BootstrapSourceID}},
	)
	assert.FatalIf(
		t,
		len(l.documents.cache[filepath.Join(root, "apps")].body.Components) != 0,
		"%s",
		"injected components mutated the cached document or retained ignored input",
	)
	{
		componentRecord, indexed := idx.Lookup(secretID("effective", "component"))
		// SOPS removes encrypted keys, so the index proves namespace inheritance.
		assert.FatalIf(
			t,
			!indexed || componentRecord.Authored.Name != "component",
			"%s",
			"injected component lost its inherited namespace",
		)
	}
	warnings := s.Warnings()
	assert.FatalIf(t, len(warnings) != 1 || len(warnings[0].Detail) != 1 || warnings[0].Resource != a.Named() ||
		warnings[0].Category != manifest.WarnIncompleteInputCoverage, "component warnings crossed owners: %+v", warnings)
}

type configurationReadTrap struct{ calls int }

func (r *configurationReadTrap) RoundTrip(*http.Request) (*http.Response, error) {
	r.calls++
	return nil, transport.ErrRepositoryNotFound
}

func TestFinalizeIndex_FlatopsNamespaceWrappers(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "kubernetes/transformers/kustomization.yaml", manifesttest.Resources("namespace.yaml"))
	testutil.WriteFile(
		t,
		root,
		"kubernetes/transformers/namespace.yaml",
		manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer())),
	)
	s := store.New()
	owners := make([]manifest.NamedResource, 0, 28)
	for i := range 28 {
		name := fmt.Sprintf("ns-%02d", i)
		base := "kubernetes/apps/" + name
		testutil.WriteFile(
			t,
			root,
			base+"/kustomization.yaml",
			manifesttest.YAML(types.Kustomization{Transformers: []string{"transformers"}}),
		)
		testutil.WriteFile(
			t,
			root,
			base+"/transformers/kustomization.yaml",
			manifesttest.YAML(types.Kustomization{Namespace: name, Resources: []string{"../../../transformers"}}),
		)
		owner := &manifest.Kustomization{Name: name, Namespace: "flux-system", Path: "./" + base}
		s.AddObject(owner)
		owners = append(owners, owner.Named())
	}
	l := New(s)
	idx := rendererFixture(t, l, root)
	for _, file := range []string{"kubernetes/transformers/kustomization.yaml", "kubernetes/transformers/namespace.yaml"} {
		want := make([]manifest.FileReader, len(owners))
		for i, owner := range owners {
			want[i] = manifest.FileReader{Reader: owner, Source: manifest.BootstrapSourceID}
		}
		assert.Diff(t, idx.Readers[file], want)
	}
	for _, owner := range owners {
		assert.Diff(
			t,
			idx.Readers["kubernetes/apps/"+owner.Name+"/transformers/kustomization.yaml"],
			[]manifest.FileReader{{Reader: owner, Source: manifest.BootstrapSourceID}},
		)
	}
	assert.Equal(t, len(s.Warnings()), 0)
}

func testFinalizeIndexConfigurationBoundariesCase(
	t *testing.T,
	testCaseInput *bool,
) {
	t.Helper()

	parent := t.TempDir()
	root := filepath.Join(parent, "source")
	input := fstest.MapFS{
		"source/apps/kustomization.yaml": {
			Data: []byte(manifesttest.YAML(types.Kustomization{Generators: []string{"../../foreign/plugin.yaml"}})),
		},
		"foreign/plugin.yaml": manifesttest.ManifestFile(
			manifesttest.Builtin("foreign", &builtins.SecretGeneratorPlugin{FileSources: []string{"private.txt"}}),
		),
	}
	if *testCaseInput {
		root = parent
	}
	s := store.New()
	path := "./apps"
	if *testCaseInput {
		path = "./source/apps"
	}
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: path}
	s.AddObject(owner)
	s.SetArtifact(
		manifest.BootstrapSourceID,
		&store.SourceArtifact{Provider: store.ProviderInput, LocalPath: parent, LocalRoot: parent, FS: input},
	)
	if *testCaseInput {
		source := &manifest.GitRepository{Name: "foreign", Namespace: "apps"}
		s.AddObject(source)
		s.SetArtifact(
			source.Named(),
			&store.SourceArtifact{
				LocalPath: filepath.Join(parent, "foreign"),
				FS:        fstest.MapFS{"plugin.yaml": input["foreign/plugin.yaml"]},
			},
		)
	}
	l := New(s)
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	warnings := s.Warnings()
	assert.FatalIf(t, len(warnings) != 1 || warnings[0].Resource != owner.Named() ||
		warnings[0].Category != manifest.WarnIncompleteInputCoverage ||
		!slices.ContainsFunc(warnings[0].Detail, func(detail string) bool {
			return strings.Contains(detail, "configuration reference cannot be inspected locally")
		}), "missing source-boundary uncertainty: %+v", warnings)
	for _, file := range []string{"../foreign/plugin.yaml", "foreign/plugin.yaml", "source/apps/private.txt", "apps/private.txt"} {
		assert.ErrorIf(
			t,
			len(l.Index.Readers[file]) != 0,
			"foreign configuration gained attribution: %s",
			file,
		)
	}
	{
		id := (manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "foreign"})
		assert.FatalIf(t, len(
			l.Index.Records[id].Productions,
		) != 0 ||
			s.GetObject(id) != nil, "%s", "foreign configuration admitted a producer")
	}
}

func testFinalizeIndexNestedConfigurationLoaderCase(
	t *testing.T,
	testCaseInput *struct {
		name        string
		transformer resmap.Configurable
		warn        bool
	},
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Generators: []string{"../config"}}),
	)
	testutil.WriteFile(
		t,
		root,
		"config/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Resources: []string{"plugin.yaml"}, Transformers: []string{"nested.yaml"}},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"config/plugin.yaml",
		manifesttest.Builtin("generated", &builtins.ConfigMapGeneratorPlugin{FileSources: []string{"value.txt"}}),
	)
	testutil.WriteManifests(t, root, "config/nested.yaml", manifesttest.Builtin("nested", testCaseInput.transformer))
	testutil.WriteFile(t, root, "config/operand-patch", "[]\n")
	testutil.WriteFile(t, root, "apps/value.txt", "value")
	s := store.New()
	owner := &manifest.Kustomization{Name: "apps", Namespace: "apps", Path: "./apps"}
	s.AddObject(owner)
	idx := rendererFixture(t, New(s), root)
	assert.Diff(
		t,
		idx.Readers["apps/value.txt"],
		[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
	)
	if testCaseInput.warn {
		assert.Diff(
			t,
			idx.Readers["config/operand-patch"],
			[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
		)
		assert.FatalIf(t, len(s.Warnings()) != 1,
			"nested operand rewrite must warn: %+v", s.Warnings())
	} else if len(s.Warnings()) != 0 {
		t.Fatalf("metadata-only nested transformer warned: %+v", s.Warnings())
	}
	assert.FatalIf(
		t,
		len(idx.Readers["apps/operand-patch"]) != 0,
		"%s",
		"nested invocation retained the outer plugin loader",
	)
}

func testLoaderInputRolesAndAdmissionCase(t *testing.T, testCaseInput *struct {
	name     string
	patch    *types.Kustomization
	terminal string
},
) {
	t.Helper()

	root := t.TempDir()
	spec := testCaseInput.patch
	spec.Namespace = "projected"
	spec.Resources = []string{"dual.yaml"}
	spec.ConfigMapGenerator = []types.ConfigMapArgs{{Name: "data", FileSources: []string{"dual.yaml"}}}
	spec.Generators = []string{"configuration.yaml", "configuration"}
	testutil.WriteFile(
		t,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(spec),
	)
	testutil.WriteManifests(t, root, "apps/dual.yaml", manifesttest.Kustomization("authored", "dual", "./child"))
	testutil.WriteManifests(
		t,
		root,
		testCaseInput.terminal,
		manifesttest.Kustomization("authored", "terminal", "./hidden"),
	)
	producer2 := manifesttest.ExternalSecret("", "config", "hidden")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"secretKey": "KEY", "remoteRef": map[string]any{"key": "hidden"}}},
			"spec",
			"data",
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/configuration.yaml",
		manifesttest.Kustomization("authored", "hidden-config", "./hidden"),
		producer2,
	)
	testutil.WriteFile(
		t,
		root,
		"apps/configuration/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{Namespace: "configuration-only", Resources: []string{"flux.yaml", "external.yaml"}},
		),
	)
	testutil.WriteManifests(
		t,
		root,
		"apps/configuration/flux.yaml",
		manifesttest.Kustomization("authored", "directory-config", "./hidden"),
	)
	producer3 := manifesttest.ExternalSecret("", "directory-config", "directory-secret")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer3.Object,
			[]any{map[string]any{"secretKey": "KEY", "remoteRef": map[string]any{"key": "hidden"}}},
			"spec",
			"data",
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/configuration/external.yaml",
		manifesttest.YAML(producer3),
	)
	s := store.New()
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: "./apps"}
	s.AddObject(owner)
	l := New(s)
	l.SourceRoot = root
	admitForTest(s, root)
	{
		_, err := loadForTest(t.Context(), t, l, root)
		assert.NoError(t, err)
	}
	admitted := map[manifest.NamedResource]bool{}
	//nolint:gocritic // The iterator supplies filtered value snapshots through its callback.
	for id, record := range l.Index.Files() {
		admitted[id] = selection.Root(
			rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, record.Path),
		).Admitted
	}
	assert.Equal(t, l.terminalInput(filepath.Join(root, testCaseInput.terminal)), true)
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	for id, before := range admitted {
		record, _ := l.Index.Lookup(id)
		assert.Equal(
			t,
			selection.Root(rootAtForTest(l, l.IndexedObject(id, l.Index.Records[id]).Obj, record.Path)).Admitted,
			before,
		)
	}
	assert.Equal(t, l.terminalInput(filepath.Join(root, testCaseInput.terminal)), true)
	assert.FatalIf(
		t,
		candidateForTest(t, l, testutil.KustomizationID("projected", "dual")) == nil,
		"%s",
		"generator data role suppressed the declared resource",
	)
	for _, id := range []manifest.NamedResource{testutil.KustomizationID("authored", "terminal"), testutil.KustomizationID("projected", "terminal"), secretID("projected", "hidden"), secretID("authored", "hidden"), testutil.KustomizationID("authored", "hidden-config"), testutil.KustomizationID("projected", "hidden-config"), testutil.KustomizationID("authored", "directory-config"), testutil.KustomizationID("configuration-only", "directory-config"), testutil.KustomizationID("projected", "directory-config"), secretID("configuration-only", "directory-secret"), secretID("projected", "directory-secret")} {
		assert.FatalIf(
			t,
			s.GetObject(id) != nil || len(l.Index.Records[id].Productions) != 0,
			"terminal/configuration input was admitted, projected or registered as producer: %v",
			id,
		)
	}
	for _, file := range []string{"apps/dual.yaml", testCaseInput.terminal, "apps/configuration.yaml", "apps/configuration/flux.yaml", "apps/configuration/external.yaml"} {
		assert.Diff(
			t,
			l.Index.Readers[file],
			[]manifest.FileReader{{Reader: owner.Named(), Source: manifest.BootstrapSourceID}},
		)
	}
	terminal := testutil.KustomizationID("authored", "terminal")
	{
		_, ok := l.Index.Lookup(
			terminal,
		)
		assert.FatalIf(t, ok || l.candidates[terminal].Obj != nil ||
			len(
				l.documents.cache[filepath.Join(root, testCaseInput.terminal)].objects,
			) != 0, "%s", "terminal-only patch retained raw admission evidence")
	}
}
