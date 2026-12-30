package discovery_test

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/home-operations/flate/internal/engine/discovery"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDiscovery_FixtureEmptySourcePathOwnership(t *testing.T) {
	t.Parallel()
	var explicit *discovery.Result
	parent := testutil.KustomizationID("flux-system", "root")
	child := testutil.KustomizationID("apps", "child")
	source := manifesttest.GitSource(parent.Namespace, parent.Namespace)
	for _, path := range []string{"./", ""} {
		repo := t.TempDir()
		root := manifesttest.KustomizationFrom(parent.Namespace, parent.Name, path, source)
		root.Spec.TargetNamespace = child.Namespace
		leaf := manifesttest.KustomizationFrom(child.Namespace, child.Name, "./leaf", source)
		testutil.WriteFile(t, repo, "flux/root.yaml", manifesttest.YAML(root))
		testutil.WriteFile(t, repo, "kustomization.yml", manifesttest.Resources("cm.yaml", "child.yaml"))
		testutil.WriteFile(t, repo, "child.yaml", manifesttest.YAML(leaf))
		testutil.WriteFile(t, repo, "cm.yaml", manifesttest.YAML(manifesttest.ConfigMap("", parent.Name, nil)))
		testutil.WriteFile(t, repo, "leaf/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteFile(t, repo, "leaf/cm.yaml", manifesttest.YAML(manifesttest.ConfigMap("", child.Name, nil)))
		st := store.New()
		result, err := discovery.Run(t.Context(), discovery.Config{
			Path: filepath.Join(repo, "flux"), RepoRoot: repo, Store: st,
		})
		assert.NoError(t, err)
		record, _ := result.Index.Lookup(child)
		assert.FatalIf(
			t,
			st.GetObject(child) == nil || record.Parent != parent,
			"source-root child parent = %v, want %v",
			record.Parent,
			parent,
		)
		owners := result.Index.OwnersOfFile("cm.yaml").Owners
		assert.FatalIf(
			t,
			!slices.Equal(owners, []manifest.NamedResource{parent}),
			"source-root ConfigMap owners = %v, want [%v]",
			owners,
			parent,
		)
		if explicit == nil {
			explicit = result
			continue
		}
		for id, got := range result.Index.Files() {
			want, ok := explicit.Index.Lookup(id)
			assert.FatalIf(t, !ok, "unexpected discovered resource %s", id)
			assert.Equal(t, got.File, want.File)
			assert.Equal(t, got.Parent, want.Parent)
		}
	}
}

func TestDiscovery_FixturePinnedConsumerReplacement(t *testing.T) {
	t.Parallel()
	for _, variant := range []struct {
		name, survivor, path, source string
	}{
		{name: "removed"},
		{name: "replaced"},
		{name: "different-name", survivor: "b-survivor", path: "./apps/broken", source: "unknown"},
		{name: "different-path", survivor: "a-held", path: "./ok", source: "unknown"},
		{name: "different-source-ref", survivor: "a-held", path: "./apps/broken", source: "flux-system"},
	} {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()
			source := pinnedSource(bootstrapNamespace, "pinned")
			entry := manifesttest.KustomizationFrom(
				bootstrapNamespace,
				"a-entry",
				"./apps",
				manifesttest.GitSource("", bootstrapNamespace),
			)
			entry.Spec.Suspend = true
			pinned := manifesttest.KustomizationFrom(
				bootstrapNamespace,
				"z-pinned",
				"./apps",
				manifesttest.GitSource("", source.Name),
			)
			held := manifesttest.KustomizationFrom(
				bootstrapNamespace,
				"a-held",
				"./apps/broken",
				manifesttest.GitSource("", source.Name),
			)
			files := map[string]string{
				"flux/entry.yaml":                manifesttest.Manifests(entry, pinned),
				"sources/repo.yaml":              manifesttest.YAML(source),
				"apps/cm.yaml":                   manifesttest.YAML(manifesttest.ConfigMap("apps", "hello", nil)),
				"apps/kustomization.yaml":        manifesttest.Resources("cm.yaml", "broken/held.yaml"),
				"apps/broken/kustomization.yaml": manifesttest.Resources("held.yaml", "extra.yaml"),
				"apps/broken/extra.yaml":         manifesttest.YAML(manifesttest.ConfigMap("apps", "extra", nil)),
				"ok/kustomization.yaml":          manifesttest.Resources("cm.yaml"),
				"ok/cm.yaml":                     manifesttest.YAML(manifesttest.ConfigMap("apps", "ok", nil)),
			}
			delayedSources(files, "")
			var body string
			switch variant.name {
			case "removed":
				body = manifesttest.YAML(manifesttest.ConfigMap("apps", "restored", nil))
			case "replaced":
				body = manifesttest.YAML(
					manifesttest.KustomizationFrom(bootstrapNamespace, held.Name, "./ok", entry.Spec.SourceRef),
				)
			default:
				child := manifesttest.KustomizationFrom(
					bootstrapNamespace,
					variant.survivor,
					variant.path,
					manifesttest.GitSource("", variant.source),
				)
				child.Spec.Suspend = true
				body = manifesttest.YAML(child)
				held.Spec.SourceRef.Name = "unknown"
			}
			files["apps/broken/held.yaml"] = body
			root, _ := testutil.TaggedTree(t, sourceOrigin, sourceTag, files)
			testutil.WriteFile(t, root, "apps/broken/held.yaml", manifesttest.YAML(held))
			testutil.WriteFile(
				t,
				root,
				"apps/broken/extra.yaml",
				manifesttest.Truncated(manifesttest.ConfigMap("apps", "extra", nil)),
			)
			st := discoverHeld(t, root, "apps/broken")
			if variant.survivor == "" {
				return
			}
			id := testutil.KustomizationID("flux-system", variant.survivor)
			ks, ok := st.Get[*manifest.Kustomization](id)
			assert.FatalIf(
				t,
				!ok || ks.Path != variant.path || ks.SourceRef.Name != variant.source || ks.SourceRef.Namespace != "",
				"surviving consumer = %+v",
				ks,
			)
			if variant.survivor != "a-held" {
				id.Name = "a-held"
				assert.FatalIf(t, st.GetObject(id) != nil, "held consumer survived replacement")
			}
		})
	}
}
