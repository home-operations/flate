package loader

import (
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReplaceBuiltRecords_ChangedDeclarationEvidence(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"equal", "document", "warning payload", "warning subject", "warning count"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			root := testutil.WriteTree(t, map[string]string{
				"parent/kustomization.yaml": manifesttest.Resources("child.yaml"),
				"parent/child.yaml": manifesttest.YAML(
					manifesttest.Kustomization("apps", "child", "./authored"),
				),
			})
			st := store.New()
			admitForTest(st, root)
			owner := &manifest.Kustomization{Name: "parent", Namespace: "apps", Path: "./parent"}
			st.AddObject(owner)
			l := New(st)
			t.Cleanup(l.Close)
			l.SourceRoot = root
			packageRoot := filepath.Join(root, "parent")
			_, err := l.Load(t.Context(), packageRoot, manifest.NamedResource{}, nil)
			assert.NoError(t, err)
			docs := builtObjectsForTest(t, manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./built")))
			child := &docs[0]
			id := child.Obj.Named()
			child.Warnings = []manifest.Warning{{Resource: id, Category: manifest.WarnMissingCRD, Count: 1}}
			input := supportedBuiltInputForTest(l, &BuiltInput{
				Root: packageRoot, Owner: owner.Named(), Source: manifest.BootstrapSourceID,
			})
			defer input.Support.Close()
			publication, _, err := l.RegisterBuilt(t.Context(), input, docs)
			assert.NoError(t, err)
			assert.Equal(t, publication, BuiltRegistered)
			record, ok := l.Index.Lookup(id)
			assert.FatalIf(t, !ok || record.Authored != id, "built child must retain its authored candidate")
			st.AddObject(child.Obj, child.Doc)
			var reader store.ReadSet
			reader.Init(st, owner.Named(), nil)
			defer reader.Close()
			assert.Equal(t, reader.GetDeclaration(id), child.Obj)

			if change == "equal" {
				fresh := builtObjectsForTest(
					t,
					manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./built")),
				)
				fresh[0].Warnings = slices.Clone(child.Warnings)
				freshObject := fresh[0].Obj
				freshDocument := reflect.ValueOf(fresh[0].Doc).Pointer()
				replacement := supportedBuiltInputForTest(l, &input)
				status, inventory, registerErr := l.RegisterBuilt(t.Context(), replacement, fresh)
				assert.NoError(t, registerErr)
				assert.Equal(t, status, BuiltRegistered)
				assert.Equal(t, reader.Valid(), true)
				assert.Equal(t, reader.GetDeclaration(id), child.Obj)
				assert.Equal(t, fresh[0].Obj, freshObject)
				assert.Equal(t, reflect.ValueOf(fresh[0].Doc).Pointer(), freshDocument)
				published := l.PromotionDocuments(id)
				assert.FatalIf(t, len(inventory) != 1 || len(published) != 1, "equal child is missing")
				assert.Equal(t, inventory[0].Obj, child.Obj)
				assert.Equal(t, published[0].Obj, child.Obj)
				assert.Equal(t, reflect.ValueOf(inventory[0].Doc).Pointer(), freshDocument)
				assert.Equal(t, reflect.ValueOf(published[0].Doc).Pointer(), freshDocument)
				return
			}

			l.admitted[id] = child.Obj
			next := *child
			next.Doc, next.Warnings = maps.Clone(child.Doc), slices.Clone(child.Warnings)
			switch change {
			case "document":
				next.Doc["review"] = "updated"
			case "warning payload":
				next.Warnings[0].Message = "updated"
			case "warning subject":
				next.Warnings[0].Subject = manifest.DiagnosticFor(owner.Named(), owner)
			case "warning count":
				next.Warnings[0].Count++
			}
			replacement := supportedBuiltInputForTest(l, &input)
			inputs := l.selectBuiltInputs(root, "parent", &replacement, map[string]bool{})
			batch := &builtBatch{input: &replacement, builder: record.Builder}
			l.replaceBuiltRecords(batch, []store.Child{next}, &inputs, 1)
			assert.Equal(t, reader.Valid(), false)
			assert.Equal(t, st.GetDeclaration(id), nil)
			after, _ := l.Index.Lookup(id)
			assert.Equal(t, after.Declaration, child.Obj)
			assert.Equal(t, after.Builder, record.Builder)
			var currentReads store.ReadSet
			currentReads.Init(st, owner.Named(), nil)
			defer currentReads.Close()
			current, complete := l.BuiltChildren(packageRoot, owner.Named(), &currentReads)
			assert.FatalIf(t, !complete || len(current) != 1, "replacement is missing: %v", current)
			assert.Diff(t, current[0].Doc, next.Doc)
			assert.Diff(t, current[0].Warnings, next.Warnings)
		})
	}
}

func testRegisterBuiltStandaloneRootsInactivePackageBatch(t *testing.T) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "apps/kustomization.yaml", manifesttest.Resources())
	testutil.WriteManifests(t, root, "apps/disabled.yaml", manifesttest.Kustomization("apps", "disabled", "./target"))
	testutil.WriteFile(t, root, "target/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteManifests(t, root, "target/cm.yaml", manifesttest.ConfigMap("", "raw", nil))
	l := New(store.New())
	t.Cleanup(l.Close)
	l.SourceRoot = root
	_, err := l.Load(t.Context(), root, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	a := store.Child{Obj: &manifest.ConfigMap{Name: "injected", Namespace: "apps"}}
	b := store.Child{Obj: &manifest.ConfigMap{Name: "extra", Namespace: "apps"}, Ordinal: 1}
	docs := []store.Child{b, a}
	want := []store.Child{b, a}
	sameInventory := func(got, want []store.Child) bool {
		return reflect.DeepEqual(got, want) //nolint:govet // The fixture expects nil error fields.
	}
	input := supportedBuiltInputForTest(l, &BuiltInput{
		Root:   filepath.Join(root, "target"),
		Source: manifest.BootstrapSourceID,
		Owner:  testutil.KustomizationID("apps", "entry"),
	})
	defer l.Store.Retire(input.Support)
	publication, inventory, registrationErr := l.RegisterBuilt(t.Context(), input, docs)
	assert.NoError(t, registrationErr)
	assert.Equal(t, publication, BuiltInventory)
	assert.ErrorIf(
		t, !sameInventory(inventory, want), "inactive inventory = %v, want %v", inventory, want,
	)
	for i := range want {
		id := want[i].Obj.Named()
		_, indexed := l.Index.Lookup(id)
		assert.FatalIf(
			t,
			indexed || l.Store.GetObject(id) != nil,
			"inactive package published authoritative output for %v",
			id,
		)
	}

	// The same capture remains current when only the package's static eligibility changes.
	file := l.documents.read(input.Root).file
	scope := staticScope{loader: l}
	scope.SetEligibility(file, selection.RootEligible)
	publication, _, err = l.RegisterBuilt(t.Context(), input, []store.Child{b, a})
	assert.NoError(t, err)
	assert.Equal(t, publication, BuiltRegistered)
	batch := l.builtBatches[input.Owner]
	assert.FatalIf(t, batch == nil, "eligible package did not install a batch")

	scope.SetEligibility(file, selection.RootInactive)
	publication, inventory, err = l.RegisterBuilt(t.Context(), input, []store.Child{a, b})
	assert.NoError(t, err)
	assert.Equal(t, publication, BuiltRegistered)
	wantInventory := []store.Child{a, b}
	assert.ErrorIf(
		t, !sameInventory(inventory, wantInventory), "same-support inventory = %v, want %v", inventory, wantInventory,
	)
	assert.Equal(t, l.builtBatches[input.Owner], batch)
	assert.Equal(t, input.Support.Valid(), true)
	var reads store.ReadSet
	reads.Init(l.Store, input.Owner, nil)
	t.Cleanup(reads.Close)
	children, current := l.BuiltChildren(input.Root, input.Owner, &reads)
	assert.FatalIf(t, !current || len(children) != len(want), "installed batch lost current children: %v", children)
	for i := range want {
		assert.Equal(t, children[i].Obj, want[i].Obj)
		assert.Equal(t, children[i].Ordinal, want[i].Ordinal)
	}
}

func testRegisterBuiltStandaloneRootsCase(t *testing.T, testCaseInput *struct {
	name      string
	ownerPath string
	reader    bool
	scanned   bool
	eligible  bool
},
) {
	t.Helper()

	root := t.TempDir()
	testutil.WriteFile(t, root, "entry/kustomization.yaml", manifesttest.Resources("cm.yaml", "nested"))
	testutil.WriteManifests(t, root, "entry/cm.yaml", manifesttest.ConfigMap("", "outer", nil))
	nested := manifesttest.Resources()
	if testCaseInput.reader {
		nested = manifesttest.YAML(
			types.Kustomization{
				ConfigMapGenerator: []types.ConfigMapArgs{
					{Name: "read", FileSources: []string{"../kustomization.yaml"}},
				},
			},
		)
	}
	testutil.WriteFile(t, root, "entry/nested/kustomization.yaml", nested)
	st := store.New()
	admitForTest(st, root)
	owner := &manifest.Kustomization{Name: "owner", Namespace: "apps", Path: testCaseInput.ownerPath}
	st.AddObject(owner)
	l := New(st)
	l.SourceRoot = root
	entry := filepath.Join(root, "entry")
	if testCaseInput.scanned {
		entry = root
	}
	{
		_, err := l.Load(t.Context(), entry, manifest.NamedResource{}, nil)
		assert.NoError(t, err)
	}
	var want []string
	if testCaseInput.eligible {
		want = []string{"entry"}
	}
	{
		roots := standaloneRootsForTest(t, l, root)
		assert.FatalIf(t, !slices.Equal(roots, want), "standalone roots = %v, want %v", roots, want)
	}
	{
		err := l.FinalizeIndex(t.Context(), root, true)
		assert.NoError(t, err)
	}
	if testCaseInput.reader {
		if !slices.ContainsFunc(
			l.Index.Readers["entry/kustomization.yaml"],
			func(r manifest.FileReader) bool { return r.Reader == owner.Named() },
		) {
			t.Fatalf("nested generator lost its read edge: %v", l.Index.Readers)
		}
		const entryPath = "entry/"
		for prefix, owners := range l.Index.Claims {
			assert.FatalIf(
				t,
				strings.HasPrefix(entryPath, prefix) && slices.Contains(owners, owner.Named()),
				"nested reader acquired a parent claim: %s",
				prefix,
			)
		}
	}
}

func TestPreparedObject_SharedDirectoryProducerLifetimes(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "parent/kustomization.yaml", manifesttest.Resources("parent.yaml", "child.yaml"))
	parentYAML := manifesttest.YAML(manifesttest.Kustomization("apps", "parent", "./parent"))
	childYAML := manifesttest.YAML(manifesttest.Kustomization("apps", "child", "./workload"))
	testutil.WriteFile(t, root, "parent/parent.yaml", parentYAML)
	testutil.WriteFile(t, root, "parent/child.yaml", childYAML)
	st := store.New()
	admitForTest(st, root)
	native := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "parent", manifest.NamedResource{})
	st.AddObject(native)
	l := New(st)
	defer l.Close()
	l.SourceRoot = root
	configureSelection(t, l, selection.Request{})
	packageRoot := filepath.Join(root, "parent")
	_, err := l.Load(t.Context(), packageRoot, manifest.NamedResource{}, nil)
	assert.NoError(t, err)
	initial := builtObjectsForTest(t, parentYAML+"---\n"+childYAML)
	nativeInput := supportedBuiltInputForTest(l, &BuiltInput{
		Root: packageRoot, Owner: native.Named(), Source: manifest.BootstrapSourceID,
	})
	_, _, registrationErr := l.RegisterBuilt(t.Context(), nativeInput, initial)
	assert.NoError(t, registrationErr)
	parent, child := initial[0].Obj.Named(), initial[1].Obj.Named()
	current := builtObjectsForTest(t, parentYAML+"---\n"+childYAML)
	parentInput := supportedBuiltInputForTest(l, &BuiltInput{
		Root: packageRoot, Owner: parent, Source: manifest.BootstrapSourceID,
	})
	_, _, registrationErr2 := l.RegisterBuilt(t.Context(), parentInput, current)
	assert.NoError(t, registrationErr2)
	var reads store.ReadSet
	reads.Init(st, manifest.NamedResource{}, nil)
	defer st.Retire(&reads)
	retained, valid := l.PreparedObject(parent, &reads)
	assert.Equal(t, valid, true)
	assert.Equal(t, retained.Obj, initial[0].Obj)
	prepared, valid := l.BuiltChildren(packageRoot, parent, &reads)
	assert.Equal(t, valid, true)
	assert.Equal(t, len(prepared), 1)
	assert.Equal(t, prepared[0].Obj, current[1].Obj)
	replacement := supportedBuiltInputForTest(l, &BuiltInput{
		Root: packageRoot, Owner: parent, Source: manifest.BootstrapSourceID,
	})
	validationInput := testutil.KustomizationID("apps", "validation-input")
	replacement.Support.GetDeclaration(validationInput)
	_, _, registrationErr3 := l.RegisterBuilt(t.Context(), replacement, nil)
	assert.NoError(t, registrationErr3)
	assert.Equal(t, l.builtBatches[parent].input.Support, replacement.Support)
	record, _ := l.Index.Lookup(parent)
	assert.Equal(t, l.registeredRoot(parent, &record), packageRoot)
	_, known := l.Index.Lookup(child)
	assert.Equal(t, known, false)
	assert.Equal(t, nativeInput.Support.Valid(), true)
	l.scopes.roots = []string{"parent"}
	assert.NoError(t, l.captureNativeRoots(root))
	st.AddObject(&manifest.Kustomization{Name: validationInput.Name, Namespace: validationInput.Namespace})
	assert.Equal(t, replacement.Support.Valid(), false)
	l.SweepPreparations()
	assert.Equal(t, l.builtBatches[parent] == nil, true)
	assert.Equal(t, nativeInput.Support.Valid(), true)
	var survivingReads store.ReadSet
	survivingReads.Init(st, manifest.NamedResource{}, nil)
	defer st.Retire(&survivingReads)
	retained, valid = l.PreparedObject(parent, &survivingReads)
	assert.Equal(t, valid, true)
	assert.Equal(t, retained.Obj, initial[0].Obj)
	assert.Equal(t, l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots[0].Built, true)
	assert.NoError(t, l.captureNativeRoots(root))
	roots := l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots
	assert.FatalIf(t, len(roots) != 1, "native roots = %v", roots)
	assert.Equal(t, roots[0].Path, "parent")
	assert.Equal(t, roots[0].Built, true)
	st.DeleteObject(native.Named())
	l.SweepPreparations()
	assert.Equal(t, l.SourceFacts(manifest.BootstrapSourceID, nil).Context.Roots[0].Built, false)
	assert.Equal(t, roots[0].Built, true)
	l.Close()
	assert.Equal(t, len(l.builtBatches), 0)
	assert.Equal(t, l.registeredRoot(parent, &record), "")
}
