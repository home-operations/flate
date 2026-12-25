package discovery

import (
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil/assert"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/object"

	"github.com/home-operations/flate/internal/engine/kustomize"
	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkRunParentGates(b *testing.B) {
	root := b.TempDir()
	testutil.WriteGeneratedValuesCluster(b, root)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Run(
			b.Context(),
			Config{Path: root, RepoRoot: root, Store: store.New()},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRun_FollowedChain(b *testing.B) {
	for _, repo := range []struct {
		name, url string
	}{
		{"unpinned", ""},
		{"non_matching_ref", "https://example.invalid/other.git"},
		{"pinned", "https://example.invalid/self.git"}, // The bootstrap ID makes this a working-tree alias.
		{"late_pin", "https://example.invalid/self.git"},
	} {
		b.Run(repo.name, func(b *testing.B) {
			benchmarkRunFollowedChain(b, &repo)
		})
	}
}

func BenchmarkRun_StandaloneSecretProducer(b *testing.B) {
	root := b.TempDir()
	testutil.WriteManifests(
		b,
		root,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "owner", "./apps", manifesttest.GitSource("", "flux-system")),
	)
	testutil.WriteFile(
		b,
		root,
		"apps/kustomization.yaml",
		manifesttest.YAML(types.Kustomization{Namespace: "secure", Resources: []string{"producer.yaml"}}),
	)
	producer2 := manifesttest.ExternalSecret("secure", "producer", "app-secret")
	assert.NoError(
		b,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"secretKey": "HOST", "remoteRef": map[string]any{"key": "fixture"}}},
			"spec",
			"data",
		),
	)
	testutil.WriteFile(b, root, "apps/producer.yaml", manifesttest.YAML(producer2))
	testutil.WriteManifests(
		b,
		root,
		"secret.yaml",
		&corev1.Secret{Name: "app-secret", Namespace: "secure", StringData: map[string]string{"HOST": "fixture-value"}},
	)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Run(
			b.Context(),
			Config{Path: root, RepoRoot: root, Store: store.New()},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRun_WideDirectory(b *testing.B) {
	root := b.TempDir()
	testutil.WriteManifests(
		b,
		root,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "wide", "./wide", manifesttest.GitSource("", "flux-system")),
	)
	const entries = 4000
	resources := make([]string, 0, entries)
	for i := range entries {
		file := fmt.Sprintf("cm-%d.yaml", i)
		resources = append(resources, file)
		testutil.WriteManifests(
			b,
			root,
			"wide/"+file,
			manifesttest.ConfigMap("default", "cm-"+strconv.Itoa(i), map[string]string{"value": "fixture"}),
		)
	}
	testutil.WriteFile(b, root, "wide/kustomization.yaml", manifesttest.Resources(resources...))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Run(
			b.Context(),
			Config{Path: filepath.Join(root, "flux"), RepoRoot: root, Store: store.New()},
		); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRun_BuiltPackage(b *testing.B) {
	for _, existing := range []bool{false, true} {
		b.Run(strconv.FormatBool(existing), func(b *testing.B) {
			benchmarkRunBuiltPackage(b, &existing)
		})
	}
}

func benchmarkRunFollowedChain(b *testing.B, repo *struct{ name, url string }) {
	b.Helper()
	root := b.TempDir()
	const depth, width = 8, 40
	sourceName, ref := "flux-system", &sourcev1.GitRepositoryRef{Branch: "main"}
	if repo.name == "late_pin" {
		sourceName, ref = "cluster", &sourcev1.GitRepositoryRef{Tag: "fixture"}
	}
	testutil.WriteManifests(
		b,
		root,
		"flux/ks.yaml",
		manifesttest.KustomizationFrom("flux-system", "top", "./level0", manifesttest.GitSource("", sourceName)),
	)
	for level := range depth {
		resources := make([]string, 0, width)
		for child := range width {
			name := fmt.Sprintf("ks%d-%d", level, child)
			resources = append(resources, name+".yaml")
			testutil.WriteManifests(
				b,
				root,
				fmt.Sprintf("level%d/%s.yaml", level, name),
				manifesttest.KustomizationFrom(
					"",
					name,
					"./level"+strconv.Itoa(level+1),
					manifesttest.GitSource("", sourceName),
				),
			)
		}
		testutil.WriteFile(b, root, fmt.Sprintf("level%d/kustomization.yaml", level),
			manifesttest.YAML(types.Kustomization{Resources: resources, Namespace: "flux-system"}))
	}
	testutil.WriteFile(b, root, fmt.Sprintf("level%d/kustomization.yaml", depth), manifesttest.Resources())
	cfg := Config{Path: filepath.Join(root, "flux"), RepoRoot: root}
	if repo.url != "" {
		source := manifesttest.GitRepository("flux-system", sourceName, repo.url)
		source.Spec.Reference = ref
		testutil.WriteManifests(b, root, "flux/repo.yaml", source)
		cfg.SelfURLs = []string{"https://example.invalid/self.git"}
	}
	if repo.name == "pinned" || repo.name == "late_pin" {
		r := testutil.GitInit(b, root)
		if err := r.Storer.SetReference(
			plumbing.NewSymbolicReference(plumbing.HEAD, plumbing.NewBranchReferenceName("main")),
		); err != nil {
			b.Fatal(err)
		}
		commit := testutil.GitCommitAll(
			b,
			r,
			"fixture",
			&git.CommitOptions{Author: &object.Signature{Name: "b", Email: "b@e", When: time.Unix(0, 0)}},
		)
		if repo.name == "late_pin" {
			if _, err := r.CreateTag("fixture", commit, nil); err != nil {
				b.Fatal(err)
			}
			testutil.GitCommitAll(b, r, "head", &git.CommitOptions{
				Author:            &object.Signature{Name: "b", Email: "b@e", When: time.Unix(1, 0)},
				AllowEmptyCommits: true,
			})
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		cfg.Store = store.New()
		if _, err := Run(b.Context(), cfg); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkRunBuiltPackage(b *testing.B, existing *bool) {
	b.Helper()
	root := b.TempDir()
	const count = 1000
	var docs strings.Builder
	for i := range count {
		fmt.Fprint(
			&docs,
			"---\n"+manifesttest.Manifests(
				manifesttest.ConfigMap("apps", "config-"+fmt.Sprintf("%04d", i), map[string]string{"value": "fixture"}),
			),
		)
	}
	input := fstest.MapFS{
		"package/kustomization.yaml": {Data: []byte(manifesttest.Resources("objects.yaml", "secret.yaml"))},
		"package/objects.yaml":       {Data: []byte(docs.String())},
		"package/secret.yaml": manifesttest.ManifestFile(
			&corev1.Secret{
				Name:       "credentials",
				Namespace:  "apps",
				StringData: map[string]string{"token": "authored"},
				Type:       "Opaque",
			},
		),
	}
	cacheOwner := cachetest.New(b, "", cache.New)
	trees := kustomize.NewTreeCache(cacheOwner, nil, task.NewBounded(2))
	cfg := Config{
		Input: &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: root, FS: input},
		Path:  root,
		Cache: cacheOwner,
		Trees: trees,
	}
	secret := &manifest.Secret{
		Name:       "credentials",
		Namespace:  "apps",
		StringData: map[string]any{"token": "preexisting"},
	}
	run := func() *Result {
		cfg.Store = store.New()
		if *existing {
			cfg.Store.AddObject(secret)
		}
		result, err := Run(b.Context(), cfg)
		if err != nil {
			b.Fatal(err)
		}
		return result
	}
	result := run()
	children := 0
	for _, record := range result.Index.Records { //nolint:gocritic // Map iteration preserves the value snapshot without an extra lookup.
		if record.Parent == result.Binding.Producer {
			children++
		}
	}
	if children != count+2 {
		b.Fatalf("prepared records=%d, want %d", children, count+2)
	}
	if (*existing) && cfg.Store.GetObject(secret.Named()) != secret {
		b.Fatal("preexisting secret replaced")
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
