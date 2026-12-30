package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/format/index"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/plumbing/transport/file"
	"github.com/go-git/go-git/v6/storage"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	sourcegit "github.com/home-operations/flate/internal/engine/source/git"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
)

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitTransportSchemes(t *testing.T) {
	preservePersistenceNoticeState(t)
	for _, scheme := range []string{"ssh", "git", "http", "https", "file"} {
		t.Run(scheme, func(t *testing.T) {
			fixture := newGitTransportFixture(t, scheme)
			fixture.run(t, false)
		})
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitBaselineTransportSchemes(t *testing.T) {
	preservePersistenceNoticeState(t)
	for _, scheme := range []string{"ssh", "git", "http", "https", "file"} {
		t.Run(scheme, func(t *testing.T) {
			fixture := newGitTransportFixture(t, scheme)
			fixture.run(t, true)
		})
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitCacheAfterExpiry(t *testing.T) {
	testGitCacheClock(t, func(t *testing.T) {
		t.Helper()
		fixture := newGitTransportFixture(t, "git")
		cacheDir := t.TempDir()
		args := fixture.buildArgs(cacheDir)
		gitDir := filepath.Join(cacheDir, "oci", "git")

		first := fixture.render(args)
		assert.FatalIf(t, first.code != 0, "exit=%d stderr=%s", first.code, first.stderr)
		firstCache := gitCacheContents(t, gitDir)
		assert.Equal(t, len(firstCache.dirs), 1)
		assert.FatalIf(t, firstCache.size == 0, "cold cache contains no Git data")
		assert.FatalIf(t, fixture.traffic.advertisements.Swap(0) == 0, "cold run did not list refs")
		assert.FatalIf(t, fixture.traffic.packs.Swap(0) == 0, "cold run did not request a pack")

		time.Sleep(2 * time.Minute)

		second := fixture.render(args)
		assert.Equal(t, second.code, first.code)
		assert.Diff(t, second.stdout, first.stdout)
		assert.Diff(t, second.stderr, first.stderr)
		assert.Equal(t, fixture.traffic.advertisements.Load(), int32(1))
		assert.Equal(t, fixture.traffic.packs.Load(), int32(0))
		secondCache := gitCacheContents(t, gitDir)
		assert.Diff(t, secondCache.dirs, firstCache.dirs)
		assert.Equal(t, secondCache.size, firstCache.size)
	})
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitCacheRecoversAfterFailedRepair(t *testing.T) {
	for _, failure := range []string{"install", "tag-prior-index", "tag-rebuilt-index"} {
		t.Run(failure, func(t *testing.T) {
			testGitCacheClock(t, func(t *testing.T) {
				t.Helper()
				testGitCacheRepairRecovery(t, failure)
			})
		})
	}
}

func testGitCacheRepairRecovery(t *testing.T, failure string) {
	t.Helper()
	fixture := newGitTransportFixture(t, "git")
	root := t.TempDir()
	args := fixture.buildArgs(root)
	first := fixture.render(args)
	assert.FatalIf(t, first.code != 0, "exit=%d stderr=%s", first.code, first.stderr)
	oci := filepath.Join(root, "oci")
	dirs := gitCacheContents(t, filepath.Join(oci, "git")).dirs
	assert.Equal(t, len(dirs), 1)
	family := filepath.Join(oci, "git", dirs[0])
	commitDirs, err := os.ReadDir(family)
	assert.NoError(t, err)
	assert.Equal(t, len(commitDirs), 2)
	commit := filepath.Join(family, commitDirs[0].Name())
	assert.ErrorIf(t, commitDirs[0].Name() == "staging", "missing installed commit")
	copies, err := os.ReadDir(commit)
	assert.NoError(t, err)
	assert.Equal(t, len(copies), 1)
	published := filepath.Join(commit, copies[0].Name())
	assert.NoError(t, os.Remove(filepath.Join(published, "worktree", "lib", "lib", "cm.yaml")))

	indexFile := filepath.Join(oci, "index.json")
	stage := filepath.Join(family, "staging")
	var obstruction string
	var once sync.Once
	fixture.traffic.onFetch = func() {
		once.Do(func() {
			if failure == "install" {
				pending, err := os.ReadDir(stage)
				assert.NoError(t, err)
				assert.Equal(t, len(pending), 1)
				obstruction = filepath.Join(commit, pending[0].Name())
				testutil.WriteFile(t, obstruction, "obstruction", "blocks rename")
				return
			}
			assert.NoError(t, os.Rename(indexFile, indexFile+"-prior"))
			assert.NoError(t, os.Mkdir(indexFile, 0o750))
		})
	}
	time.Sleep(2 * time.Minute)
	failed := fixture.render(args)
	assert.Equal(t, failed.code, 1)
	if failure == "install" {
		assert.ErrorIf(t, !strings.Contains(failed.stderr, "install git generation"), "stderr=%s", failed.stderr)
		assert.NoError(t, os.Remove(filepath.Join(obstruction, "obstruction")))
		assert.NoError(t, os.Remove(obstruction))
		pending, err := os.ReadDir(stage)
		assert.NoError(t, err)
		assert.Equal(t, len(pending), 1)
	} else {
		assert.ErrorIf(t, !strings.Contains(failed.stderr, "tag cache generation"), "stderr=%s", failed.stderr)
		assert.NoError(t, os.Remove(indexFile))
		if failure == "tag-prior-index" {
			assert.NoError(t, os.Rename(indexFile+"-prior", indexFile))
		} else {
			testutil.WriteFile(t, oci, "index.json", "{")
		}
		copies, err := os.ReadDir(commit)
		assert.NoError(t, err)
		assert.Equal(t, len(copies), 2)
	}

	fixture.traffic.onFetch = nil
	assert.ErrorIf(t, fixture.traffic.packs.Swap(0) == 0, "repair did not request a pack")
	recovered := fixture.render(args)
	assert.Equal(t, recovered.code, first.code)
	assert.Diff(t, recovered.stdout, first.stdout)
	assert.Diff(t, recovered.stderr, first.stderr)
	assert.Equal(t, fixture.traffic.packs.Load(), int32(0))
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitCacheExpiryFetchFailure(t *testing.T) {
	testGitCacheClock(t, func(t *testing.T) {
		t.Helper()
		fixture := newGitTransportFixture(t, "git")
		args := fixture.buildArgs(t.TempDir())
		first := fixture.render(args)
		assert.FatalIf(t, first.code != 0, "exit=%d stderr=%s", first.code, first.stderr)
		time.Sleep(2 * time.Minute)
		var attempts atomic.Int32
		fixture.routes["git"] = func(context.Context, sourcegit.TransportRequest) (sourcegit.Connection, error) {
			attempts.Add(1)
			return nil, errors.New("fixture remote unavailable")
		}
		expired := fixture.render(args)
		assert.Equal(t, attempts.Swap(0), int32(2))

		cold := fixture.render(fixture.buildArgs(t.TempDir()))
		assert.Equal(t, attempts.Load(), int32(1))
		assert.Equal(t, cold.code, 1)
		assert.FatalIf(t, !strings.Contains(cold.stderr, "fixture remote unavailable"), "stderr=%s", cold.stderr)
		assert.Equal(t, expired.code, cold.code)
		assert.Diff(t, expired.stdout, cold.stdout)
		assert.Diff(t, expired.stderr, cold.stderr)
	})
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_GitCacheExpiryWarning(t *testing.T) {
	testGitCacheClock(t, func(t *testing.T) {
		t.Helper()
		fixture := newGitTransportFixture(t, "git")
		editScopeObject(t, fixture.root, "flux/source.yaml", func(source *sourcev1.GitRepository) {
			source.Spec.RecurseSubmodules = false
		})
		testutil.WriteFile(
			t,
			fixture.root,
			"flux/app.yaml",
			manifesttest.Manifests(
				manifesttest.KustomizationFrom("flux-system", "app", "./preview", manifesttest.GitSource("", "remote")),
			),
		)
		args := fixture.buildArgs(t.TempDir())
		first := fixture.render(args)
		assert.Equal(t, first.code, 0)
		assert.FatalIf(t, !strings.Contains(first.stderr, "skipping submodule"), "stderr=%s", first.stderr)
		fixture.traffic.advertisements.Store(0)
		fixture.traffic.packs.Store(0)

		time.Sleep(2 * time.Minute)

		expired := fixture.render(args)
		assert.Equal(t, expired.code, first.code)
		assert.Diff(t, expired.stdout, first.stdout)
		assert.Diff(t, expired.stderr, first.stderr)
		assert.Equal(t, fixture.traffic.advertisements.Load(), int32(1))
		assert.Equal(t, fixture.traffic.packs.Load(), int32(0))
	})
}

func testGitCacheClock(t *testing.T, test func(*testing.T)) {
	t.Helper()
	preservePersistenceNoticeState(t)
	// Initialize the process-wide signal handler outside the isolated clock.
	assert.Equal(t, Run([]string{"--version"}, io.Discard, io.Discard, RunConfig{}), 0)
	synctest.Test(t, test)
}

type gitCacheState struct {
	dirs []string
	size int64
}

func gitCacheContents(t *testing.T, root string) gitCacheState {
	t.Helper()
	var state gitCacheState
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && filepath.Dir(path) == root {
			state.dirs = append(state.dirs, entry.Name())
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			state.size += info.Size()
		}
		return nil
	})
	assert.NoError(t, err)
	return state
}

type gitTransportFixture struct {
	root, origin string
	routes       sourcegit.Transports
	calls        map[string]*atomic.Int32
	traffic      *gitTraffic
}

type gitTraffic struct {
	advertisements, packs atomic.Int32
	onFetch               func()
}

type gitTrafficConnection struct {
	sourcegit.Connection

	writer io.WriteCloser
}

func (c *gitTrafficConnection) Writer() io.WriteCloser { return c.writer }

type gitTrafficWriter struct {
	io.WriteCloser

	traffic *gitTraffic
}

func (w *gitTrafficWriter) Write(data []byte) (int, error) {
	// go-git writes each protocol v2 command payload separately from its packet length.
	switch string(data) {
	case "command=ls-refs\n":
		w.traffic.advertisements.Add(1)
	case "command=fetch\n":
		w.traffic.packs.Add(1)
		if w.traffic.onFetch != nil {
			w.traffic.onFetch()
		}
	}
	return w.WriteCloser.Write(data)
}

func newGitTransportFixture(t *testing.T, scheme string) gitTransportFixture {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	assert.NoError(t, err)
	block, err := ssh.MarshalPrivateKey(private, "fixture")
	assert.NoError(t, err)
	key, err := ssh.NewPublicKey(public)
	assert.NoError(t, err)
	secret := &corev1.Secret{Name: "ssh", Namespace: "flux-system", StringData: map[string]string{
		"identity":    string(pem.EncodeToMemory(block)),
		"known_hosts": knownhosts.Line([]string{"fixture.invalid"}, key),
	}}
	author := &object.Signature{Name: "fixture", Email: "fixture@example.test", When: time.Unix(0, 0)}
	origin := scheme + "://fixture.invalid/"
	if scheme == "file" {
		origin = "file:///"
	}
	loader := transport.MapLoader{}
	calls := map[string]*atomic.Int32{}
	var child plumbing.Hash
	childURL := ""
	for _, name := range []string{"leaf", "middle", "parent"} {
		root := t.TempDir()
		repo := testutil.GitInit(t, root)
		if child.IsZero() {
			testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteFile(
				t,
				root,
				"cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("default", "routed", nil)),
			)
		} else {
			testutil.WriteFile(t, root, "kustomization.yaml", manifesttest.Resources("lib"))
			testutil.WriteFile(t, root, ".gitmodules", "[submodule \"lib\"]\npath = lib\nurl = "+childURL+"\n")
		}
		if name == "parent" {
			testutil.WriteFile(t, root, "preview/kustomization.yaml", manifesttest.Resources("cm.yaml"))
			testutil.WriteFile(
				t,
				root,
				"preview/cm.yaml",
				manifesttest.YAML(manifesttest.ConfigMap("", "preview", nil)),
			)
		}
		testutil.GitCommitAll(t, repo, "files", &git.CommitOptions{Author: author})
		if !child.IsZero() {
			idx, indexErr := repo.Storer.Index()
			assert.NoError(t, indexErr)
			idx.Entries = append(idx.Entries, &index.Entry{Name: "lib", Mode: filemode.Submodule, Hash: child})
			assert.NoError(t, repo.Storer.SetIndex(idx))
			worktree, worktreeErr := repo.Worktree()
			assert.NoError(t, worktreeErr)
			_, commitErr := worktree.Commit("submodule", &git.CommitOptions{Author: author})
			assert.NoError(t, commitErr)
		}
		head, headErr := repo.Head()
		assert.NoError(t, headErr)
		child, childURL = head.Hash(), origin+name
		loader["/"+name] = struct{ storage.Storer }{repo.Storer}
		calls[childURL] = new(atomic.Int32)
	}
	local := ""
	for _, side := range []string{"before", "after"} {
		root := t.TempDir()
		repo := testutil.GitInit(t, root)
		_, remoteErr := repo.CreateRemote(
			&config.RemoteConfig{Name: "origin", URLs: []string{origin + "baseline"}},
		)
		assert.NoError(t, remoteErr)
		source := manifesttest.GitRepository("flux-system", "remote", childURL)
		source.Spec.Interval.Duration = time.Minute
		source.Spec.RecurseSubmodules = true
		if scheme == "ssh" {
			source.Spec.SecretRef = &meta.LocalObjectReference{Name: secret.Name}
			testutil.WriteFile(t, root, "flux/auth.yaml", manifesttest.YAML(secret))
		}
		testutil.WriteFile(t, root, "flux/source.yaml", manifesttest.YAML(source))
		appKS := manifesttest.KustomizationFrom("flux-system", "app", "./lib", manifesttest.GitSource("", "remote"))
		appKS.Spec.CommonMetadata = &kustomizev1.CommonMetadata{Labels: map[string]string{"revision": side}}
		testutil.WriteFile(
			t,
			root,
			"flux/app.yaml",
			manifesttest.Manifests(appKS),
		)
		pin := testutil.GitCommitAll(t, repo, side, &git.CommitOptions{Author: author})
		if side == "before" {
			assert.NoError(
				t,
				repo.Storer.SetReference(
					plumbing.NewHashReference(plumbing.NewTagReferenceName("baseline"), pin),
				),
			)
			loader["/baseline"] = struct{ storage.Storer }{repo.Storer}
			calls[origin+"baseline"] = new(atomic.Int32)
		} else {
			local = root
		}
	}
	server := file.NewTransport(file.Options{Loader: loader})
	traffic := new(gitTraffic)
	routes := sourcegit.Transports{
		scheme: func(ctx context.Context, req sourcegit.TransportRequest) (sourcegit.Connection, error) {
			counter, declared := calls[req.URL.String()]
			if !declared {
				return nil, fmt.Errorf("undeclared fixture URL %q", req.URL)
			}
			counter.Add(1)
			conn, err := server.Connect(
				ctx,
				&transport.Request{
					URL:      req.URL,
					Command:  req.Command,
					Protocol: protocol.Version(req.Protocol),
				},
			)
			if err != nil {
				return nil, err
			}
			return &gitTrafficConnection{
				Connection: conn,
				writer:     &gitTrafficWriter{WriteCloser: conn.Writer(), traffic: traffic},
			}, nil
		},
	}
	return gitTransportFixture{root: local, origin: origin, routes: routes, calls: calls, traffic: traffic}
}

func (f gitTransportFixture) buildArgs(cacheDir string) []string {
	return []string{
		"build", "ks", "--path", filepath.Join(f.root, "flux"),
		"--cache-dir", cacheDir, "--concurrency", "2", "--no-progress",
	}
}

func (f gitTransportFixture) render(args []string) cliResult {
	var stdout, stderr bytes.Buffer
	code := Run(args, &stdout, &stderr, RunConfig{GitTransports: f.routes})
	return cliResult{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

func (f gitTransportFixture) run(t *testing.T, baseline bool) {
	t.Helper()
	args := f.buildArgs(t.TempDir())
	if baseline {
		args = append(args, "--base", "baseline")
	}
	cm := manifesttest.ConfigMap("default", "routed", nil)
	cm.Labels = map[string]string{
		kustomizev1.GroupVersion.Group + "/name":      "app",
		kustomizev1.GroupVersion.Group + "/namespace": "flux-system",
		"revision": "after",
	}
	want := "---\n" + manifesttest.YAML(cm)
	for range 2 {
		result := f.render(args)
		assert.FatalIf(t, result.code != 0, "exit=%d stderr=%s", result.code, result.stderr)
		assert.Diff(t, result.stdout, want)
	}
	for _, name := range []string{"parent", "middle", "leaf"} {
		assert.FatalIf(t, f.calls[f.origin+name].Load() == 0, "CLI bypassed %s transport", name)
	}
	assert.Equal(t, f.calls[f.origin+"baseline"].Load() > 0, baseline)
}
