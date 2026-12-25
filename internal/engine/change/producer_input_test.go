package change_test

import (
	"io/fs"
	"path/filepath"
	"slices"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	watcherv1 "github.com/fluxcd/source-watcher/api/v2/v1beta1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/baseline"
	"github.com/home-operations/flate/internal/engine/change"
	"github.com/home-operations/flate/internal/engine/discovery"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/admissiontest"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestFilter_ProducerInputChangeRoutes(t *testing.T) {
	t.Parallel()
	for _, route := range []string{"directory", "committed"} {
		t.Run(route, func(t *testing.T) {
			t.Parallel()
			testFilterProducerInputChangeRoutesCase(t, &route)
		},
		)
	}
}

func testFilterProducerInputChangeRoutesCase(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	write := func(root, ref string) {
		testutil.WriteFile(
			t,
			root,
			"entry/source.yaml",
			manifesttest.YAML(
				&sourcev1.GitRepository{
					Name:      "input",
					Namespace: "apps",
					Spec: sourcev1.GitRepositorySpec{
						URL:       "https://example.test/input.git",
						Reference: &sourcev1.GitRepositoryRef{Branch: ref},
					},
				},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"entry/generator.yaml",
			&watcherv1.ArtifactGenerator{
				Name:      "generator",
				Namespace: "apps",
				Spec: watcherv1.ArtifactGeneratorSpec{
					Sources: []watcherv1.SourceReference{
						{Alias: "repo", Kind: sourcev1.GitRepositoryKind, Name: "input"},
					},
					OutputArtifacts: []watcherv1.OutputArtifact{
						{
							Name: "generated",
							Copy: []watcherv1.CopyOperation{{From: "@repo/app/", To: "@artifact/app/"}},
						},
					},
				},
			},
		)
		testutil.WriteManifests(
			t,
			root,
			"entry/consumer.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"consumer",
				"./app",
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.ExternalArtifactKind, Name: "generated"},
			),
		)
		testutil.WriteManifests(
			t,
			root,
			"independent/unrelated.yaml",
			manifesttest.KustomizationFrom(
				"apps",
				"unrelated",
				"./unrelated",
				manifesttest.GitSource("", "independent"),
			),
		)
		testutil.WriteFile(
			t,
			root,
			"independent/source.yaml",
			manifesttest.YAML(
				manifesttest.GitRepository("apps", "independent", "https://example.test/independent.git"),
			),
		)
	}
	root := t.TempDir()
	write(root, "before")
	repo := testutil.GitInit(t, root)
	options := &git.CommitOptions{
		Author: &object.Signature{Name: "test", Email: "test@example.test", When: time.Unix(0, 0)},
	}
	base := testutil.GitCommitAll(t, repo, "before", options)
	write(root, "after")
	var inputs *baseline.Result
	var err error
	if (*testCaseInput) == "directory" {
		before := t.TempDir()
		write(before, "before")
		inputs, err = baseline.ResolvePaths(t.Context(), root, before)
	} else {
		testutil.GitCommitAll(t, repo, "after", options)
		inputs, err = baseline.AutoResolve(
			t.Context(),
			baseline.Config{
				Network: networktest.New(t),
				Path:    root,
				Base:    base.String(),
				Cache:   cachetest.New(t, "", sourcecache.New),
			},
		)
	}
	assert.NoError(t, err)
	changes := inputs.Changes
	if (*testCaseInput) == "directory" {
		changes, err = change.Detect(t.Context(), inputs.BaseInput, inputs.Source, change.DetectConfig{})
		assert.NoError(t, err)
	}
	assert.Diff(t, changes.Paths(), []string{"entry/source.yaml"})
	for _, file := range []string{"entry/generator.yaml", "entry/consumer.yaml", "independent/unrelated.yaml"} {
		before, err := fs.ReadFile(inputs.BaseInput.FS, file)
		assert.NoError(t, err)
		after, err := fs.ReadFile(inputs.Source.FS, file)
		assert.NoError(t, err)
		assert.Diff(t, string(after), string(before))
	}
	generator := manifest.NamedResource{
		Group:     watcherv1.GroupVersion.Group,
		Kind:      watcherv1.ArtifactGeneratorKind,
		Namespace: "apps",
		Name:      "generator",
	}
	input := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindGitRepository,
		Namespace: "apps",
		Name:      "input",
	}
	output := manifest.NamedResource{
		Group:     manifest.SourceDomain,
		Kind:      manifest.KindExternalArtifact,
		Namespace: "apps",
		Name:      "generated",
	}
	consumer := testutil.KustomizationID("apps", "consumer")
	for side, source := range []*store.SourceArtifact{inputs.BaseInput, inputs.Source} {
		st := store.New()
		st.AddObject(
			&manifest.Kustomization{Name: "independent-owner", Namespace: "apps", Path: "./independent"},
		)
		result, err := runDiscovery(
			t.Context(),
			discovery.Config{Input: source, Path: filepath.Join(source.LocalPath, "entry"), Store: st},
		)
		assert.NoError(t, err)
		record, ok := result.Index.Lookup(generator)
		assert.FatalIf(t, !ok || !slices.Contains(record.Refs, input) || st.GetObject(generator) == nil ||
			st.GetObject(
				consumer,
			) == nil, "side %d: missing real generator/input/consumer evidence: %+v", side, record)
		assert.Diff(
			t,
			st.Productions(output, result.Index),
			[]manifest.Production{
				{
					Owner:       generator,
					Declaration: generator,
					Authored:    generator,
					Source:      manifest.BootstrapSourceID,
					File:        "entry/generator.yaml",
				},
			},
		)
		ownership := result.Index.OwnersOfFile("entry/source.yaml")
		owners, ancestors := ownership.Owners, ownership.Ancestors
		assert.Equal(t, result.Binding, discovery.Binding{})
		assert.Diff(t, owners, []manifest.NamedResource(nil))
		assert.Diff(t, ancestors, []manifest.NamedResource(nil))
		filter := admissiontest.Decision(
			t,
			admissiontest.Config{Changes: changes, Index: result.Index, Inventory: st, Root: ""},
		)
		for _, id := range []manifest.NamedResource{input, generator, consumer} {
			assert.ErrorIf(
				t,
				!filter.Reconcile(id),
				"side %d: changed producer input did not select %s",
				side,
				id,
			)
		}
		assert.Equal(t, filter.Reconcile(testutil.KustomizationID("apps", "unrelated")), false)
	}
}
