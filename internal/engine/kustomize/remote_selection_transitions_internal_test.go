package kustomize

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_RemoteSelectionTransition(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		initialStatus int
		changeGit     bool
	}{
		{name: "404-to-http", initialStatus: http.StatusNotFound},
		{name: "non-resource-to-http", initialStatus: http.StatusOK},
		{name: "404-to-git", initialStatus: http.StatusNotFound, changeGit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderRemoteSelectionTransitionCase(t, &tc)
		},
		)
	}
}
func emptyRenderInventory(func(manifest.NamedResource, manifest.DiscoveryRecord) bool) {}

func testRenderRemoteSelectionTransitionCase(
	t *testing.T,
	testCaseInput *struct {
		name          string
		initialStatus int
		changeGit     bool
	},
) {
	t.Helper()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}

	var changed atomic.Bool
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		if changed.Load() && !testCaseInput.changeGit {
			_, _ = io.WriteString(w, cmYAML("file-output"))
			return
		}
		w.WriteHeader(testCaseInput.initialStatus)
		_, _ = io.WriteString(w, "<html>repository page</html>")
	}))
	t.Cleanup(srv.Close)
	url := srv.URL + "/org/repo/base"
	root := testutil.WriteTree(t, map[string]string{"kustomization.yaml": manifesttest.Resources(url)})
	cacheDir := t.TempDir()
	newCache := func(owner *sourcecache.Cache) *TreeCache {
		var c *TreeCache
		if owner == nil {
			c = newTestTreeCache(t, cacheDir)
		} else {
			c = newTestTreeCacheWithTasks(t, owner, task.NewBounded(2))
		}
		c.SetGitBaseFetcher(
			func(context.Context, GitBaseRequest, sourcecache.RetryConfig) (*store.SourceArtifact, error) {
				name := "git-output"
				if changed.Load() && testCaseInput.changeGit {
					name = "changed-git-output"
				}
				return &store.SourceArtifact{
					Key:      "repository",
					Content:  name,
					Revision: name,
					FS: memoryTree(
						t,
						map[string]string{
							"base/kustomization.yaml": manifesttest.Resources("cm.yaml"),
							"base/cm.yaml":            cmYAML(name),
						},
					),
				}, nil
			},
		)
		return c
	}
	c := newCache(nil)
	request := RenderRequest{Source: localSource(t, root), Label: root, Spec: spec}
	out, receipt, err := testutil.RenderMaps(Render(t.Context(), c, request, sourcecache.RetryConfig{}))
	assert.FatalIf(
		t,
		err != nil || receipt == nil || !hasRenderField(out, "name", "git-output"),
		"initial directory selection: %s, %v",
		out,
		err,
	)
	realOutput := testRenderEncoding(t, out)
	{
		recordRenderErr := recordPendingRender(t.Context(), c.owner, receipt)
		assert.NoError(t, recordRenderErr)
	}
	frame := receipt.Value().(renderFrame)
	snap := frame.Header.Reads
	key := frame.Key
	eligible := sourcecache.RenderPersistenceDisabledReason() == ""
	var persisted readSetSnapshot
	assertRemoteSelectionObservations(t, &remoteSelectionObservationInputs{
		scenario: &testCaseInput, cache: &c, key: &key,
		eligible: &eligible, encoded: &realOutput, snapshot: &snap,
		persisted: &persisted, url: &url, hits: &hits,
	})
	c.remoteInputs.Close()
	c = newCache(c.owner)
	{
		valid, stillValidErr := snap.stillValid(
			t.Context(),
			c,
			&treeFS{lower: request.Source.FS},
			false,
		)
		assert.FatalIf(t, stillValidErr != nil ||
			!valid, "unchanged resource selection rejected Git: valid=%t, %v", valid, stillValidErr)
	}
	out, _, err = testutil.RenderMaps(Render(t.Context(), c, request, sourcecache.RetryConfig{}))
	assert.FatalIf(
		t,
		err != nil || !bytes.Equal(realOutput, testRenderEncoding(t, out)),
		"unchanged real output: %s, %v",
		out,
		err,
	)
	if eligible {
		publishTestFrame(
			t,
			c.owner,
			sourcecache.BlobKey{Content: key, Render: sourcecache.RenderPending},
			testRenderFrame(t, new(persisted), testRenderPayload(t, "REMOTE-SELECTION")),
		)
	}
	c.remoteInputs.Close()
	c = newCache(c.owner)
	out, _, err = testutil.RenderMaps(Render(t.Context(), c, request, sourcecache.RetryConfig{}))
	witness := hasRenderField(out, "witness", "REMOTE-SELECTION")
	assert.FatalIf(
		t,
		err != nil || witness != eligible ||
			!eligible && !bytes.Equal(realOutput, testRenderEncoding(t, out)),
		"saved-render reuse: %s, %v; eligible=%t",
		out,
		err,
		eligible,
	)
	t.Logf(
		"persistence eligible=%t witness assertion executed=%t witness reused=%t",
		eligible,
		eligible,
		witness,
	)
	c.remoteInputs.Close()
	changed.Store(true)
	c = newCache(c.owner)
	{
		valid, stillValidErr2 := snap.stillValid(
			t.Context(),
			c,
			&treeFS{lower: request.Source.FS},
			false,
		)
		assert.FatalIf(t, stillValidErr2 != nil ||
			valid, "changed resource selection reused Git: valid=%t, %v", valid, stillValidErr2)
	}
	out, _, err = testutil.RenderMaps(Render(t.Context(), c, request, sourcecache.RetryConfig{}))
	want := "file-output"
	if testCaseInput.changeGit {
		want = "changed-git-output"
	}
	assert.FatalIf(
		t,
		err != nil || !hasRenderField(out, "name", want) || hasRenderField(out, "name", "git-output") ||
			hasRenderField(out, "witness", "REMOTE-SELECTION"),
		"resource transition: %s, %v",
		out,
		err,
	)
	if hits.Load() != 4 {
		t.Fatalf("validation/preflight acquisitions=%d, want one per invocation", hits.Load())
	}
}

type remoteSelectionObservationInputs struct {
	scenario **struct {
		name          string
		initialStatus int
		changeGit     bool
	}
	cache     **TreeCache
	key       *string
	eligible  *bool
	encoded   *[]byte
	snapshot  *readSetSnapshot
	persisted *readSetSnapshot
	url       *string
	hits      *atomic.Int32
}

func assertRemoteSelectionObservations(t *testing.T, inputs *remoteSelectionObservationInputs) {
	t.Helper()

	accepted, _, _, acceptedErr := (*inputs.cache).owner.Blob(
		t.Context(),
		sourcecache.BlobKey{Content: *inputs.key, Render: sourcecache.RenderPending},
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		nil,
	)
	assert.Equal(t, accepted != nil, true)
	assert.NoError(t, acceptedErr)
	var saved []map[string]any
	var hit bool
	(*inputs.persisted), saved, hit = readTestRenderFrame(t, (*inputs.cache), (*inputs.key))
	assert.FatalIf(t, !hit ||
		hit &&
			(!reflect.DeepEqual((*inputs.persisted), (*inputs.snapshot)) || !bytes.Equal((*inputs.encoded), testRenderEncoding(t, saved))), "persisted=%t eligible=%t observations=%+v output=%s", hit, (*inputs.eligible), inputs.persisted.Remotes, saved)
	t.Logf("persistence eligible=%t persisted hit=%t", (*inputs.eligible), hit)
	if hit {
		(*inputs.snapshot) = (*inputs.persisted)
	}
	assert.FatalIf(
		t,
		len(inputs.snapshot.Remotes) != 2 || inputs.snapshot.Remotes[0].Input != (remoteInput{Operation: remoteHTTP, URL: (*inputs.url)}) ||
			inputs.snapshot.Remotes[1].Input.Operation != remoteGit ||
			inputs.snapshot.Remotes[1].Identity != (remoteIdentity{Present: true, Readable: true, Key: "repository", Content: "git-output"}),
		"selection observations=%+v",
		inputs.snapshot.Remotes,
	)
	if (*inputs.scenario).initialStatus == http.StatusNotFound {
		if inputs.snapshot.Remotes[0].Identity != (remoteIdentity{HTTPStatus: http.StatusNotFound}) {
			t.Fatalf("HTTP probe identity=%+v", inputs.snapshot.Remotes[0].Identity)
		}
	} else if inputs.snapshot.Remotes[0].Identity.Content == "" || inputs.snapshot.Remotes[0].Identity.HTTPStatus != 0 {
		t.Fatalf("HTTP content identity=%+v", inputs.snapshot.Remotes[0].Identity)
	}
	if inputs.hits.Load() != 1 {
		t.Fatalf("one invocation probed %d times", inputs.hits.Load())
	}
}
