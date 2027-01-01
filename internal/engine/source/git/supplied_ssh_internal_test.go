package git

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/home-operations/flate/internal/engine/source"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/networktest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // testSSHAcquisitions sets SSH_AUTH_SOCK with t.Setenv for both acquisition modes.
func TestFetcher_SSHAcquisitionsOnBothSides(t *testing.T) {
	for _, mode := range []string{"supplied", "repository", "agent", "absent"} {
		t.Run(mode, func(t *testing.T) { testSSHAcquisitions(t, mode) })
	}
}

func testSSHAcquisitions(t *testing.T, mode string) {
	t.Helper()
	identity, signer := testSSHIdentity(t)
	root := t.TempDir()
	mustInitRepo(t, root)
	url, authenticated := localGitSSH(t, root, signer.PublicKey())
	knownHosts, err := os.ReadFile(filepath.Join(os.Getenv("HOME"), ".ssh", "known_hosts"))
	assert.NoError(t, err)
	if mode == "agent" {
		acquisitionAgent(t, identity)
	} else {
		t.Setenv("SSH_AUTH_SOCK", filepath.Join(testutil.SocketDir(t), "absent"))
	}
	for _, side := range []string{"orig", "current"} {
		repo := gitRepoWithSecret(side, url, "credentials")
		secret := &manifest.Secret{
			Name: "credentials", Namespace: repo.Namespace,
			StringData: map[string]any{"identity": identity, "known_hosts": string(knownHosts)},
		}
		testSSHAcquisition(t, repo, secret, mode)
	}
	if mode == "absent" {
		assert.Equal(t, authenticated.Load(), int32(0))
	} else {
		assert.FatalIf(
			t,
			authenticated.Load() < 2,
			"authenticated acquisitions=%d, want at least two",
			authenticated.Load(),
		)
	}
}

func testSSHAcquisition(t *testing.T, repo *manifest.GitRepository, secret *manifest.Secret, mode string) {
	t.Helper()
	st := store.New()
	st.AddObject(repo)
	if mode == "supplied" || mode == "repository" {
		role := store.SuppliedDeclaration
		if mode == "repository" {
			role = store.RepositoryDeclaration
		}
		st.AddDeclaration(store.Declaration{Obj: secret, Role: role})
	}
	var reads store.ReadSet
	reads.Init(st, repo.Named(), nil)
	defer reads.Close()
	fetcher := &Fetcher{Network: networktest.New(t), Cache: cachetest.New(t, "", sourcecache.New)}
	artifact, err := fetchtest.Fetch(t.Context(), fetcher.Fetch, repo, &reads, &sourcecache.Policy{}, nil)
	if mode == "agent" || mode == "absent" {
		missing, ok := errors.AsType[*source.MissingSecretError](err)
		assert.FatalIf(t, !ok || missing.RetryAmbient == nil, "missing ambient continuation: %v", err)
		artifact, err = fetchtest.Retry(t.Context(), missing.RetryAmbient)
	}
	if mode == "absent" {
		assert.FatalIf(t, artifact != nil || !errors.Is(err, manifest.ErrMissingSecret),
			"absent agent: artifact=%v error=%v", artifact, err)
		return
	}
	assert.NoError(t, err)
	assert.FatalIf(t, artifact == nil, "no source artifact on %s side", repo.Name)
}
