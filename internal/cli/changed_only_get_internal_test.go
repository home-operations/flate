package cli

import (
	"path/filepath"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	gitconfig "github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/pkg/manifest"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestCollectSelected_ChangedOnly(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit bool
	}{
		{name: "sibling only"},
		{name: "release edited", edit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testCollectChangedCluster(t, tc.edit)
		})
	}
}

func testCollectChangedCluster(t *testing.T, edit bool) {
	t.Helper()
	base, head := t.TempDir(), t.TempDir()
	clusters := [...]string{"alpha", "omega"}
	for _, root := range []string{base, head} {
		testutil.WriteFile(t, root, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
		testutil.WriteFile(
			t,
			root,
			"charts/app/templates/cm.yaml",
			manifesttest.YAML(manifesttest.ConfigMap("workloads", "installed", map[string]string{"value": "rendered"})),
		)

		hr := testutil.HelmRelease("shared", "apps", "./charts/app", manifest.BootstrapSourceID)
		hr.Spec.Chart.Spec.Version = "0.1.0"
		hr.Spec.TargetNamespace = "workloads"
		hr.Spec.ReleaseName = "installed"
		const selfURL = "https://fixture.invalid/cluster-groups"
		repo := testutil.GitInit(t, root)
		_, err := repo.CreateRemote(&gitconfig.RemoteConfig{Name: "origin", URLs: []string{selfURL}})
		assert.NoError(t, err)
		for _, dir := range clusters {
			testutil.WriteFile(t, root, dir+"/kustomization.yaml", manifesttest.Resources("flux.yaml"))
			sharedKS := manifesttest.Kustomization("flux-system", "shared", "./"+dir+"/app")
			sharedKS.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"CLUSTER": "same"}}
			instance := &fluxopv1.FluxInstance{Name: "cluster", Namespace: sharedKS.Namespace}
			instance.Spec.Sync = &fluxopv1.Sync{
				Kind: sourcev1.GitRepositoryKind,
				Name: instance.Name,
				URL:  selfURL,
				Ref:  plumbing.Main.String(),
				Path: "./" + dir,
			}
			testutil.WriteFile(t, root, dir+"/flux.yaml", manifesttest.Manifests(instance, sharedKS))
			testutil.WriteFile(
				t,
				root,
				dir+"/app/kustomization.yaml",
				manifesttest.Resources("pod.yaml", "release.yaml"),
			)
			pod := &corev1.Pod{Name: sharedKS.Name, Namespace: "apps"}
			pod.Spec.Containers = []corev1.Container{{Name: "app", Image: "example.test/app:${CLUSTER}"}}
			testutil.WriteFile(t, root, dir+"/app/pod.yaml", manifesttest.Manifests(pod))
			release := hr
			if edit && root == head && dir == "alpha" {
				release = hr.DeepCopy()
				release.Spec.Interval.Duration *= 2
			}
			testutil.WriteFile(t, root, dir+"/app/release.yaml", manifesttest.Manifests(release))
		}
		testutil.WriteFile(
			t,
			root,
			"alpha/app/private.yaml",
			manifesttest.YAML(manifesttest.ConfigMap("apps", "private", map[string]string{"value": "original"})),
		)
		testutil.WriteFile(
			t,
			root,
			"alpha/app/kustomization.yaml",
			manifesttest.Resources("pod.yaml", "release.yaml", "private.yaml"),
		)
	}
	testutil.WriteFile(
		t,
		head,
		"alpha/app/private.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("apps", "private", map[string]string{"value": "changed"})),
	)
	testutil.WriteFile(
		t,
		base,
		"alpha/removed.yaml",
		manifesttest.Manifests(manifesttest.Kustomization("flux-system", "removed", "./alpha/removed")),
	)
	testutil.WriteFile(t, base, "alpha/kustomization.yaml", manifesttest.Resources("flux.yaml", "removed.yaml"))
	testutil.WriteFile(t, base, "alpha/removed/kustomization.yaml", manifesttest.Resources("cm.yaml"))
	testutil.WriteFile(t, base, "alpha/removed/cm.yaml", manifesttest.YAML(manifesttest.ConfigMap("", "removed", nil)))

	trees := make([]orchestrator.Tree, 0, 2*len(clusters))
	for _, cluster := range clusters {
		for _, rev := range []struct {
			root string
			side manifest.TreeSide
		}{{base, manifest.TreeBase}, {head, manifest.TreeHead}} {
			trees = append(
				trees,
				orchestrator.Tree{
					ID:       manifest.TreeID{Cluster: manifest.ClusterID(cluster), Side: rev.side},
					Path:     filepath.Join(rev.root, cluster),
					RepoRoot: rev.root,
				},
			)
		}
	}
	runs, err := renderTreesForTest(
		t.Context(),
		t,
		trees,
		orchestrator.Config{HeadOnly: true, Concurrency: 2, CacheDir: t.TempDir()},
	)
	assert.NoError(t, err)
	for _, scope := range []string{"", "apps"} {
		flags := commonFlags{namespace: scope}
		req := selectedRequest{roots: flags.roots("", renderKinds...)}
		inv := &selectedInvocation{}
		inv.collectRuns(&req, runs)
		assert.NoError(t, inv.err)
		ks, hr := collectSelected(inv, ksView()), collectSelected(inv, hrView())
		assert.Equal(t, len(ks.documents), 2)
		assert.Equal(t, len(hr.documents), 2)
		for i, cluster := range clusters {
			assert.Equal(t, ks.documents[i].Cluster, cluster)
			assert.Equal(t, hr.documents[i].Cluster, cluster)
			if scope != "" {
				assert.Diff(t, ks.documents[i].Documents, []map[string]any{})
				continue
			}
			docs := ks.documents[i].Documents
			assert.Equal(t, len(docs), 2)
			assert.Equal(t, docs[0][nameKey], any("cluster"))
			assert.Equal(t, docs[0][pathKey], any("./"+cluster))
			assert.Equal(t, docs[1][nameKey], any("shared"))
		}
		docs := hr.documents[0].Documents
		if edit {
			assert.FatalIf(t, len(docs) != 1, "expected edited release, got %v", docs)
			assert.Equal(t, docs[0][nameKey], any("shared"))
			assert.Equal(t, docs[0][namespaceKey], any("apps"))
			assert.Equal(t, docs[0][versionFlag], any("0.1.0"))
		} else {
			assert.Diff(t, docs, []map[string]any{})
		}
		assert.Diff(t, hr.documents[1].Documents, []map[string]any{})
	}
}
