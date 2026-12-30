package orchestrator

import (
	"path/filepath"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_EntrySelfTransformation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const url = "https://example.test/self-transform"
	testutil.WriteFile(
		t,
		root,
		"entry/kustomization.yaml",
		manifesttest.Resources("source.yaml", "application.yaml", "value.yaml", "vars.yaml"),
	)
	testutil.WriteFile(
		t,
		root,
		"entry/source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "self",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:    "https://example.test/self-transform",
					Ignore: new("/*\n!/entry\n"),
				},
			},
		),
	)
	sync := manifesttest.KustomizationFrom("apps", "sync", "./entry", manifesttest.GitSource("", "self"))
	sync.Spec.Interval.Duration = time.Hour
	sync.Spec.Patches = []fluxpatch.Patch{
		{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind},
			Patch:  manifesttest.JSONPatch("replace", "/spec/interval", "2h"),
		},
	}
	sync.Spec.PostBuild = &kustomizev1.PostBuild{
		Substitute:     map[string]string{"NAME": "accepted"},
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: "Secret", Name: "vars", Optional: false}},
	}
	testutil.WriteManifests(t, root, "entry/application.yaml", sync)
	testutil.WriteManifests(
		t,
		root,
		"entry/value.yaml",
		manifesttest.ConfigMap("apps", "${NAME:=raw}", map[string]string{"value": "accepted"}),
	)
	producer := manifesttest.ExternalSecret("apps", "vars", "vars")
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer.Object,
			[]any{map[string]any{"extract": map[string]any{"key": "vars"}}},
			"spec",
			"dataFrom",
		),
	)
	testutil.WriteFile(t, root, "entry/vars.yaml", manifesttest.YAML(producer))
	o, err := newTestOrchestrator(t, Tree{
		Path: filepath.Join(root, "entry"), RepoRoot: root, SelfURLs: []string{url},
	}, Config{CacheDir: t.TempDir(), Concurrency: 2})
	assert.NoError(t, err)
	assert.NoError(t, o.bootstrap(t.Context()))
	result, err := o.collectResult(t.Context(), o.run(t.Context()))
	t.Cleanup(result.Close)
	assert.NoError(t, err)
	owner := testutil.KustomizationID("apps", "sync")
	assert.Equal(t, o.entryBinding.Producer, owner)
	output := outputByParent(result.Manifests)
	assert.Equal(t, len(output), 1)
	var names []string
	for _, doc := range output[owner] {
		if manifest.DocKind(doc) == manifest.KindConfigMap {
			names = append(names, manifest.DocMetadata(doc).Name)
		}
	}
	assert.Diff(t, names, []string{"accepted"})
}
