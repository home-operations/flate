package cli

import (
	"crypto/ed25519"
	"encoding/pem"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	fluxmeta "github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	gitlib "github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/object"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

func TestRun_SuppliedSSHSnapshotOnBothDiffSides(t *testing.T) {
	public, key, err := ed25519.GenerateKey(nil)
	assert.FatalIf(t, err != nil, "%s", err)

	block, err := ssh.MarshalPrivateKey(key, "fixture")
	assert.FatalIf(t, err != nil, "%s", err)

	identity := string(pem.EncodeToMemory(block))
	allowed, err := ssh.NewPublicKey(public)
	assert.FatalIf(t, err != nil, "%s", err)

	host, err := ssh.NewSignerFromKey(key)
	assert.NoError(t, err)
	tr := &testutil.GitSSH{Host: host, Allowed: allowed}
	address := testutil.LocalGitSSH(t, tr)
	// A long temporary path can fail Unix socket validation before the missing agent lookup.
	t.Chdir(t.TempDir())
	t.Setenv("SSH_AUTH_SOCK", "absent")
	remote := t.TempDir()
	tr.Roots = []string{remote}
	repository := testutil.GitInit(t, remote)
	author := &object.Signature{Name: "fixture", Email: "fixture@example.test", When: time.Unix(1, 0)}
	const clusterURL = "https://local.invalid/cluster"
	credentials := &corev1.Secret{Name: "ursa-major-ssh", Namespace: "flux-system"}
	credentials.StringData = map[string]string{"identity": "ENC[AES256_GCM,data:YWJj,iv:ZGVm,tag:Z2hp,type:str]"}
	encrypted := manifesttest.Document(credentials)
	encrypted["sops"] = map[string]any{"mac": "encrypted"}
	roots := make([]string, 0, 2)
	for _, value := range []string{"before", "after"} {
		for _, name := range []string{"one", "two"} {
			testutil.WriteFile(t, remote, name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteFile(
				t,
				remote,
				name+"/cm.yaml",
				manifesttest.Manifests(manifesttest.ConfigMap("apps", name, map[string]string{"value": value})),
			)
		}
		commit := testutil.GitCommitAll(t, repository, value, &gitlib.CommitOptions{Author: author})
		root := t.TempDir()
		local := testutil.GitInit(t, root)
		if _, err := local.CreateRemote(
			&config.RemoteConfig{Name: "origin", URLs: []string{clusterURL}},
		); err != nil {
			t.Fatal(err)
		}
		roots = append(roots, root)
		cluster := manifesttest.GitRepository("flux-system", "cluster", clusterURL)
		private := manifesttest.GitRepository("flux-system", "private", "ssh://git@"+address+remote)
		private.Spec.Reference = &sourcev1.GitRepositoryRef{Commit: commit.String()}
		private.Spec.SecretRef = &fluxmeta.LocalObjectReference{Name: credentials.Name}
		declarations := make([]runtime.Object, 0, 5)
		declarations = append(declarations, cluster, private)
		for _, name := range []string{"one", "two"} {
			declarations = append(
				declarations,
				manifesttest.KustomizationFrom(
					"flux-system",
					name,
					"./"+name,
					manifesttest.GitSource("", private.Name),
				),
			)
		}
		declarations = append(
			declarations,
			manifesttest.KustomizationFrom(
				"flux-system",
				"credentials",
				"./local",
				manifesttest.GitSource("", cluster.Name),
			),
		)
		testutil.WriteFile(t, root, "local/kustomization.yaml", manifesttest.Resources("auth.yaml"))
		testutil.WriteFile(t, root, "local/auth.yaml", manifesttest.YAML(encrypted))
		testutil.WriteFile(t, root, "flux.yaml", manifesttest.Manifests(declarations...))
		testutil.GitCommitAll(t, local, "cluster "+value, &gitlib.CommitOptions{Author: author})
	}
	supplied := t.TempDir()
	credentials = credentials.DeepCopy()
	credentials.StringData = map[string]string{
		"identity":    identity,
		"known_hosts": knownhosts.Line([]string{address}, allowed),
	}
	testutil.WriteFile(t, supplied, "credentials.yaml", manifesttest.Manifests(credentials))
	input := filepath.Join(supplied, "credentials.yaml")
	for i, root := range roots {
		result3 := runCLI(t,
			"build",
			"all",
			"--path",
			root,
			"--supply",
			input,
			"--concurrency",
			"2",
			"--cache-dir",
			t.TempDir(),
			"--no-progress",
			"--skip-kinds",
			"CustomResourceDefinition",
		)
		stdout, stderr, code := result3.stdout, result3.stderr, result3.code
		assert.FatalIf(
			t,
			code != 0 || !strings.Contains(stdout, "ENC[AES256_GCM,") || strings.Contains(stderr, "encrypted") ||
				strings.Contains(stdout+stderr, "BEGIN OPENSSH PRIVATE KEY"),
			"supplied build: exit=%d stdout=%s stderr=%s",
			code,
			stdout,
			stderr,
		)
		assert.FatalIf(t, strings.Count(stdout, "value: "+[]string{"before", "after"}[i]) != 2,
			"private consumers missing: %s", stdout)
	}
	before := tr.Authenticated.Load()
	var changed sync.Once
	tr.AfterAuth = func() error {
		changed.Do(func() {
			replacement := credentials.DeepCopy()
			replacement.StringData = map[string]string{"identity": "changed-after-snapshot"}
			testutil.WriteFileAt(t, input, manifesttest.Manifests(replacement))
		})
		return nil
	}
	args := []string{
		"diff",
		"all",
		"--path",
		roots[1],
		"--path-orig",
		roots[0],
		"--concurrency",
		"2",
		"--no-progress",
		"-o",
		"diff",
	}
	result1 := runCLI(t, append(args, "--cache-dir", t.TempDir(), "--supply", input)...)
	stdout, stderr, code := result1.stdout, result1.stderr, result1.code
	assert.FatalIf(
		t,
		code != 0 || strings.Count(stdout, "-  value: before") != 2 || strings.Count(stdout, "+  value: after") != 2 ||
			tr.Authenticated.Load()-before < 2,
		"supplied diff: exit=%d authenticated=%d stdout=%s stderr=%s",
		code,
		tr.Authenticated.Load()-before,
		stdout,
		stderr,
	)

	tr.AfterAuth = nil
	before = tr.Authenticated.Load()
	result2 := runCLI(t,
		append(args, "--cache-dir", t.TempDir(), "--allow-missing-kinds=Secret,ConfigMap")...)
	stdout, stderr, code = result2.stdout, result2.stderr, result2.code
	assert.FatalIf(t, code != 0 || !strings.Contains(stderr, "SourceCredentialsUnavailable") ||
		!strings.Contains(stderr, "ursa-major-ssh") ||
		strings.Contains(stderr, "ExternalSource") ||
		tr.Authenticated.Load() != before,
		"absent-agent cause: exit=%d stdout=%s stderr=%s", code, stdout, stderr)
}
