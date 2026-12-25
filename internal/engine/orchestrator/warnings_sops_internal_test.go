package orchestrator

import (
	"crypto/ed25519"
	"encoding/pem"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1 "k8s.io/api/core/v1"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"sigs.k8s.io/kustomize/api/types"

	"golang.org/x/crypto/ssh"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_ProducerDeclaredSecretUnavailable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	apps := manifesttest.KustomizationFrom(
		"flux-system",
		"apps",
		"./apps",
		manifesttest.GitSource("flux-system", "flux-system"),
	)
	apps.Spec.PostBuild = manifesttest.SubstituteFrom("Secret", "cloudflared-secret")
	testutil.WriteFile(
		t,
		dir,
		"flux/apps.yaml",
		manifesttest.Manifests(
			manifesttest.GitRepository("flux-system", "flux-system", "https://example.test/cluster.git"),
			apps,
		),
	)
	testutil.WriteFile(
		t,
		dir,
		"apps/kustomization.yaml",
		manifesttest.YAML(
			types.Kustomization{
				APIVersion: types.KustomizationVersion,
				Kind:       types.KustomizationKind,
				Namespace:  "flux-system",
				Resources:  []string{"./externalsecret.yaml", "./cm.yaml"},
			},
		),
	)
	producer2 := manifesttest.ExternalSecret("", "cloudflared", "cloudflared-secret")
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer2.Object,
			map[string]string{"CLOUDFLARE_TUNNEL_ID": "{{ .id }}", "identity": "{{ .identity }}"},
			"spec",
			"target",
			"template",
			"data",
		),
	)
	assert.NoError(
		t,
		unstructured.SetNestedStringMap(
			producer2.Object,
			map[string]string{"kind": "ClusterSecretStore", "name": "onepassword"},
			"spec",
			"secretStoreRef",
		),
	)
	assert.NoError(
		t,
		unstructured.SetNestedSlice(
			producer2.Object,
			[]any{map[string]any{"extract": map[string]any{"key": "cloudflare"}}},
			"spec",
			"dataFrom",
		),
	)
	testutil.WriteFile(t, dir, "apps/externalsecret.yaml", manifesttest.YAML(producer2))
	testutil.WriteManifests(
		t,
		dir,
		"apps/cm.yaml",
		manifesttest.ConfigMap("", "tunnel", map[string]string{"target": "${CLOUDFLARE_TUNNEL_ID}.cfargotunnel.com"}),
	)

	renderedSingleton4, err := renderTreesForTest(
		t.Context(),
		t,
		[]Tree{
			{
				Path:     dir,
				SelfURLs: []string{"https://example.test/cluster.git"},
				ID:       manifest.TreeID{Cluster: ".", Side: manifest.TreeHead},
			},
		},
		Config{},
	)
	assert.FatalIf(t, len(renderedSingleton4) != 1,
		"missing render: %v", err)

	o := renderedSingleton4[0].Orchestrator
	res := renderedSingleton4[0].Result
	assert.FatalIf(t, err != nil,
		"Render: %v", err)

	repo := &manifest.GitRepository{Name: "ssh", Namespace: "flux-system"}
	repo.URL = "ssh://git@example.test/cluster"
	repo.SecretRef = &manifest.LocalObjectReference{Name: "cloudflared-secret"}
	var reads store.ReadSet
	reads.Init(o.store, repo.Named(), nil)
	_, err = o.src.Fetchers[manifest.KindGitRepository].Fetch(t.Context(), repo, &reads, &sourcecache.Policy{})
	if missing, ok := errors.AsType[*source.MissingSecretError](
		err,
	); !ok || missing.Detail != "is produced in the cluster with unknown data; supply a readable document" ||
		missing.Secret.Name != "cloudflared-secret" ||
		!reads.Valid() {
		t.Fatalf("producer-declared credential lost its current unavailable cause: %v", err)
	}

	want := ".cfargotunnel.com"
	var got string
	for _, docs := range outputByParent(res.Manifests) {
		for _, d := range docs {
			md, _ := d["metadata"].(map[string]any)
			data, _ := d["data"].(map[string]any)
			if d["kind"] == "ConfigMap" && md["name"] == "tunnel" {
				got, _ = data["target"].(string)
			}
		}
	}
	assert.ErrorIf(t, got != want,
		"tunnel ConfigMap data.target = %q, want %q", got, want)

	assert.Diff(t, res.Warnings, []manifest.Warning{{
		Category: manifest.WarnUnresolvedSubstitution,
		Message: `substituteFrom Secret "cloudflared-secret" could not be read offline; ` +
			"its variables are unavailable, so their ${VAR} references may remain unsubstituted " +
			"or resolve to defaults or empty values",
		Count: 1,
	}})
}

func TestRender_UnreadableSSHKnownHosts(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	_, key, err := ed25519.GenerateKey(nil)
	assert.NoError(t, err)
	block, err := ssh.MarshalPrivateKey(key, "fixture")
	assert.NoError(t, err)
	identity := pem.EncodeToMemory(block)
	var listenerConfig net.ListenConfig
	listener, err := listenerConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	var dials atomic.Int32
	var server sync.WaitGroup
	server.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			dials.Add(1)
			_ = conn.Close()
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		server.Wait()
		assert.Equal(t, dials.Load(), int32(0))
	})
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"source.yaml",
		manifesttest.YAML(
			&sourcev1.GitRepository{
				Name:      "remote",
				Namespace: "apps",
				Spec: sourcev1.GitRepositorySpec{
					URL:       "ssh://git@" + listener.Addr().String() + "/repo",
					SecretRef: &fluxmeta.LocalObjectReference{Name: "credentials"},
				},
			},
		),
	)
	credentials := manifesttest.WithSOPS(
		&corev1.Secret{Name: "credentials", Namespace: "apps", Data: map[string][]byte{"identity": identity}},
		map[string]any{"version": "3.9.0"},
	)
	credentials.Object["data"].(map[string]any)["known_hosts"] = "ENC[AES256_GCM,data:x,iv:y,tag:z,type:str]"
	testutil.WriteFile(t, root, "secret.yaml", manifesttest.YAML(credentials))
	rendered, err := renderTreesForTest(t.Context(), t,
		[]Tree{{Path: root, ID: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}}},
		Config{Concurrency: 2, CacheDir: t.TempDir(), AllowMissingKinds: []string{manifest.KindSecret}},
	)
	assert.NoError(t, err)
	assert.FatalIf(t, len(rendered) != 1, "rendered trees = %d, want one", len(rendered))
	var unavailable int
	for _, warning := range rendered[0].Result.Warnings {
		if warning.Category == manifest.WarnSourceCredentialsUnavailable {
			unavailable++
			assert.Equal(
				t,
				warning.Resource,
				(manifest.NamedResource{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "apps", Name: "remote"}),
			)
		}
	}
	assert.Equal(t, unavailable, 1)
}
