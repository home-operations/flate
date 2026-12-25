package loader

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestStampTransformerTargetNamespaces_ReplacementsDeepestOverlayWins(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"components/replacements/ks.yaml",
		manifesttest.YAML([]types.ReplacementField{namespaceRule("spec.targetNamespace")}),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/outer/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:    "outer",
				Replacements: []types.ReplacementField{{Path: "../../components/replacements/ks.yaml"}},
				Resources:    []string{"./inner"},
			},
		),
	)
	testutil.WriteFile(
		t,
		root,
		"apps/outer/inner/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				Namespace:    "inner",
				Replacements: []types.ReplacementField{{Path: "../../../components/replacements/ks.yaml"}},
				Resources:    []string{"./app/ks.yaml"},
			},
		),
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

func TestAdmit_UnloadedAncestorNamespace(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	writeFlatopsOverlay(t, root, "outside")
	testutil.WriteManifests(
		t,
		root,
		"apps/outside/selected/ks.yaml",
		manifesttest.Kustomization("apps", "selected", "./leaf"),
	)
	l := New(store.New())
	l.SourceRoot = root
	_, err := l.Load(t.Context(), filepath.Join(root, "apps", "outside", "selected"), manifest.NamedResource{}, nil)
	assert.NoError(t, err)

	assert.NoError(t, l.Admit(t.Context(), root))
	owners := l.Kustomizations()

	assert.FatalIf(t, len(owners) != 1 || owners[0].Obj.(*manifest.Kustomization).TargetNamespace != "" ||
		owners[0].Obj.(*manifest.Kustomization).Namespace != "apps", "unloaded ancestor injected namespace: %+v", owners)
}

func replaceTransformerMount(
	scope *testStampTransformerTargetNamespacesNamespaceTransformerCaseCompletionState,
	version int,
	ns string,
) {
	input := fstest.MapFS{
		"apps/gpu-operator/kustomization.yaml":   {Data: []byte(manifesttest.Resources("gpu-operator/ks.yaml"))},
		"apps/gpu-operator/gpu-operator/ks.yaml": {Data: []byte((*scope.doc))},
	}
	if version == 0 {
		input["apps/gpu-operator/kustomization.yaml"].Data = []byte(
			manifesttest.Resources("gpu-operator/ks.yaml", "removed.yaml", "bad.yaml"),
		)
		input["apps/gpu-operator/removed.yaml"] = manifesttest.ManifestFile(
			manifesttest.Kustomization("", "removed", "./output"),
		)
		input["apps/gpu-operator/bad.yaml"] = &fstest.MapFile{Data: []byte("metadata: [\n")}
	}
	if ns != "" {
		input["apps/gpu-operator/kustomization.yaml"].Data = append(
			input["apps/gpu-operator/kustomization.yaml"].Data,
			[]byte(manifesttest.YAML(types.Kustomization{Transformers: []string{"transformers"}}))...)
		input["apps/gpu-operator/transformers/kustomization.yaml"] = &fstest.MapFile{
			Data: []byte(
				manifesttest.YAML(types.Kustomization{Namespace: ns, Resources: []string{"../../../transformers"}}),
			),
		}
		input["transformers/kustomization.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.Resources("transformer.yaml")),
		}
		input["transformers/transformer.yaml"] = &fstest.MapFile{
			Data: []byte(manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer()))),
		}
	}
	(*scope.st).SetArtifact(
		(*scope.source).Named(),
		&store.SourceArtifact{
			Key:       fmt.Sprintf("view-%d", version),
			LocalRoot: (*scope.root),
			LocalPath: (*scope.local),
			FS:        input,
		},
	)
}

func TestDesiredAuthored_NamespacePredictionLifetime(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	var reads atomic.Int64
	files := fstest.MapFS{
		"apps/storage/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{Resources: []string{"app/ks.yaml"}, Transformers: []string{"transformers"}},
				),
			),
		},
		"apps/storage/transformers/kustomization.yaml": {
			Data: []byte(
				manifesttest.YAML(
					types.Kustomization{Namespace: "storage", Resources: []string{"../../../transformers"}},
				),
			),
		},
		"transformers/kustomization.yaml": {Data: []byte(manifesttest.Resources("transformer.yaml"))},
		"transformers/transformer.yaml": {
			Data: []byte(manifesttest.YAML(manifesttest.Builtin("apply-ns", namespaceTransformer()))),
		},
	}
	st := store.New()
	st.SetArtifact(manifest.BootstrapSourceID, &store.SourceArtifact{
		Provider:  store.ProviderInput,
		LocalPath: root,
		FS:        parsedReadFS{FS: files, reads: map[string]*atomic.Int64{"transformers/transformer.yaml": &reads}},
	})
	l := New(st)
	l.SourceRoot = root
	l.documents.compact = true
	l.mountSources()
	l.ensureScopes()
	l.documents.read(filepath.Join(root, "apps", "storage"))
	child := leafKS("child", "./leaf")
	fact := new(occurrenceFacts).compactOccurrence(child, manifest.TemplateProjection{})
	file := filepath.Join(root, "apps", "storage", "app", "ks.yaml")
	l.documents.cache[file] = document{objects: []parsedObject{{fact: &fact}}}
	l.Index.Records[child.Named()] = manifest.DiscoveryRecord{
		Path:     file,
		File:     "apps/storage/app/ks.yaml",
		Authored: child.Named(),
	}
	raw := []authoredRecord{{id: child.Named(), authored: child.Named(), path: file, file: "apps/storage/app/ks.yaml"}}
	prediction := map[string]nsResolution{}
	first := l.desiredAuthored(raw, root, prediction)
	effective := testutil.KustomizationID("storage", "child")
	assert.Equal(t, first.records[effective].Authored, child.Named())
	assert.Equal(t, reads.Load(), int64(1))
	second := l.desiredAuthored(raw, root, prediction)
	assert.Equal(t, second.records[effective].Authored, child.Named())
	assert.Equal(t, reads.Load(), int64(1))
	fresh := l.desiredAuthored(raw, root, map[string]nsResolution{})
	assert.Equal(t, fresh.records[effective].Authored, child.Named())
	assert.Equal(t, reads.Load(), int64(2))
	assert.Equal(t, child.TargetNamespace, "")
}
