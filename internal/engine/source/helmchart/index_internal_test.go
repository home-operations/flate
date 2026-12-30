package helmchart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/google/go-cmp/cmp"
	"github.com/opencontainers/go-digest"
	chartv2 "helm.sh/helm/v4/pkg/chart/v2"
	"helm.sh/helm/v4/pkg/helmpath"
	repo "helm.sh/helm/v4/pkg/repo/v1"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

//nolint:paralleltest // Credential fixture helpers change the process environment.
//nolint:paralleltest // Credential and DNS fixtures change process environment or resolver state.
func TestFetchIndex_WithoutTemporaryStorage(t *testing.T) {
	for _, backing := range []string{"memory", "disk"} {
		for _, restored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restored=%t", backing, restored), func(t *testing.T) {
				testFetchIndexWithoutTemporaryStorageCase(
					t,
					&backing, &restored,
				)
			},
			)
		}
	}
}

func partialVersions(versions ...*repo.ChartVersion) repo.IndexFile {
	return repo.IndexFile{
		APIVersion: repo.APIVersionV1, Entries: map[string]repo.ChartVersions{"chart": versions},
	}
}

func indexWithoutVersion() string {
	return strings.TrimPrefix(testutil.HelmIndex(), "apiVersion: "+repo.APIVersionV1+"\n")
}

//nolint:paralleltest // The test changes the process logging destination.
func TestFetchIndex_Diagnostics(t *testing.T) {
	partial := partialVersions(
		&repo.ChartVersion{Metadata: &chartv2.Metadata{Name: "chart", Version: "1.0.0"}},
		&repo.ChartVersion{Metadata: &chartv2.Metadata{Version: "2.0.0"}}, nil,
	)
	for _, tc := range []struct {
		name, data string
		invalid    bool
	}{
		{"malformed", "apiVersion: [", true},
		{"partial", manifesttest.YAML(partial), false},
	} {
		t.Run(
			tc.name,
			func(t *testing.T) { testFetchIndexDiagnosticsCase(t, &tc) },
		)
	}
}

func TestLoadIndex_FluxSemantics(t *testing.T) {
	t.Parallel()
	ordinary := testutil.IndexedChart("chart", "1.0.0", "chart.tgz", "")
	ordinary.APIVersion, ordinary.AppVersion = chartv2.APIVersionV2, "app-v1"
	mixed := partialVersions(
		testutil.IndexedChart("chart", "1.0.0", "chart.tgz", ""),
		&repo.ChartVersion{Metadata: &chartv2.Metadata{Version: "2.0.0"}},
		&repo.ChartVersion{Metadata: &chartv2.Metadata{Name: "chart", Version: "invalid"}},
		nil,
		&repo.ChartVersion{
			Metadata: &chartv2.Metadata{Name: "chart", Version: "3.0.0", Dependencies: []*chartv2.Dependency{
				{Name: "dependency", Version: "1.0.0"},
				{Name: "dependency", Version: "1.0.0"},
			}},
		},
	)
	jsonIndex := partialVersions(&repo.ChartVersion{Metadata: &chartv2.Metadata{Name: "chart", Version: "1.0.0"}}, nil)
	empty := testutil.HelmIndex()
	scalars := testutil.HelmIndex(testutil.IndexedChart("chart", "1.0.0", "yes", "1234"))
	annotation := &repo.ChartVersion{Metadata: &chartv2.Metadata{
		Name: "chart", Version: "1.0.0", Annotations: map[string]string{"number": "1234"},
	}}
	// Unquoted numeric and boolean scalars exercise Helm's coercion into string fields.
	unquote := strings.NewReplacer(`"1234"`, "1234", `"yes"`, "yes")

	for _, tc := range []struct {
		name, data string
		err        error
	}{
		{"entries", manifesttest.YAML(mixed), nil},
		{"json", string(manifesttest.JSON(jsonIndex).Raw), nil},
		{"empty", "", repo.ErrEmptyIndexYaml},
		{"no api version", indexWithoutVersion(), repo.ErrNoAPIVersion},
		{"ordinary metadata", testutil.HelmIndex(ordinary), nil},
		{"scalar coercion", unquote.Replace(scalars), nil},
		{"case insensitive fields", strings.Replace(empty, "apiVersion:", "APIVERSION:", 1), nil},
		{"unknown field", empty + "unknown: true\n", nil},
		{"duplicate fields", empty + "apiVersion: v2\n", nil},
		{"empty and null entries", manifesttest.YAML(partialVersions(nil, &repo.ChartVersion{})), nil},
		{"numeric annotation", unquote.Replace(testutil.HelmIndex(annotation)), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			testutil.WriteFile(t, root, helmpath.CacheIndexFile(""), tc.data)
			want, wantErr := repo.LoadIndexFile(filepath.Join(root, helmpath.CacheIndexFile("")))
			f := New(nil, Config{Concurrency: 256})
			got, _, gotErr := f.loadIndex(
				t.Context(),
				"https://charts.test/index.yaml",
				func(w io.Writer) (sourcecache.ProducerResult, error) {
					_, err := io.WriteString(w, tc.data)
					return sourcecache.ProducerResult{
						Digest: digest.FromString(tc.data), Size: int64(len(tc.data)),
					}, err
				},
				manifest.WorkScope{},
			)
			if (wantErr == nil) != (gotErr == nil) ||
				tc.err != nil && (!errors.Is(wantErr, tc.err) || !errors.Is(gotErr, tc.err)) {
				t.Fatalf("upstream=%v FS=%v, want %v", wantErr, gotErr, tc.err)
			}
			if wantErr == nil {
				if diff := cmp.Diff(want, got); diff != "" {
					t.Fatalf("index (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestFetchIndex_DecodeBudget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		restored, canceled bool
	}{
		{"download", false, false},
		{"restored", true, false},
		{"canceled download", false, true},
		{"canceled restored", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testFetchIndexDecodeBudgetCase(t, &tc)
		},
		)
	}
}

func testFetchIndexWithoutTemporaryStorageCase(
	t *testing.T, backing *string,
	restored *bool,
) {
	t.Helper()
	root := t.TempDir()
	cacheRoot := ""
	if (*backing) == "disk" {
		cacheRoot = filepath.Join(root, "cache")
	}
	owner := cachetest.New(t, cacheRoot, sourcecache.New)
	cfg := Config{Cache: owner, Concurrency: 512}
	f := New(nil, cfg)
	r := &httpRepository{
		HelmRepository: httpRepo("https://charts.test/owner"),
		client: &http.Client{Transport: chartTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(helmRepoIndex(""))),
			}, nil
		})},
	}
	if *restored {
		{
			_, err := f.fetchIndex(t.Context(), r, &sourcecache.Policy{})
			assert.NoError(t, err)
		}

		f = New(nil, cfg)
	}
	testutil.WriteFile(t, root, "blocked-tmp", "not a directory")
	t.Setenv("TMPDIR", filepath.Join(root, "blocked-tmp"))
	idx, err := f.fetchIndex(t.Context(), r, &sourcecache.Policy{})
	assert.NoError(t, err)
	{
		_, err := idx.Get("app-template", "1.0.0")
		assert.NoError(t, err)
	}
}

func testFetchIndexDiagnosticsCase(t *testing.T, tc *struct {
	name    string
	data    string
	invalid bool
},
) {
	t.Helper()
	var previous string
	for _, restored := range []bool{false, true} {
		t.Run(fmt.Sprintf("restored=%t", restored), func(t *testing.T) {
			testFetchIndexDiagnosticsCaseCase(
				t,
				testFetchIndexDiagnosticsCaseCaseInputs{tc: &tc, previous: &previous, restored: &restored},
			)
		},
		)
	}
}

func testFetchIndexDecodeBudgetCase(t *testing.T, tc *struct {
	name     string
	restored bool
	canceled bool
},
) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		testFetchIndexDecodeBudgetCaseCallback(t, testFetchIndexDecodeBudgetCaseCallbackInputs{tc: &tc})
	},
	)
}

type testFetchIndexDiagnosticsCaseCaseInputs struct {
	tc **struct {
		name string
		data string

		invalid bool
	}
	previous *string
	restored *bool
}

func testFetchIndexDiagnosticsCaseCase(t *testing.T, testCaseInput testFetchIndexDiagnosticsCaseCaseInputs) {
	t.Helper()
	for range 2 {
		owner := cachetest.New(t, t.TempDir(), sourcecache.New)
		r := &httpRepository{
			HelmRepository: httpRepo("https://charts.test/diagnostics"),
			client: &http.Client{Transport: chartTransport(func(*http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader((*testCaseInput.tc).data)),
				}, nil
			})},
		}
		if *testCaseInput.restored {
			key := sourcecache.BlobKey{
				Content: struct{ Repository, Transport any }{r.Content(), r.material},
			}
			_, _, _, err := owner.Blob(
				t.Context(),
				key,
				&sourcecache.Policy{MaxAge: sourcecache.Forever},
				func(_ context.Context, w sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
					_, err := io.WriteString(w, (*testCaseInput.tc).data)
					return sourcecache.ProducerResult{
						Digest: digest.FromString((*testCaseInput.tc).data),
						Size:   int64(len((*testCaseInput.tc).data)),
					}, err
				},
			)
			assert.NoError(t, err)
		}
		var output bytes.Buffer
		saved := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
		idx, err := New(
			nil,
			Config{Cache: owner, Concurrency: 512},
		).fetchIndex(t.Context(), r, &sourcecache.Policy{})
		slog.SetDefault(saved)
		if (*testCaseInput.tc).invalid {
			assert.FatalIf(t, !errors.Is(err, manifest.ErrFlux) ||
				!strings.Contains(err.Error(), "parse https://charts.test/diagnostics/index.yaml") ||
				strings.Contains(err.Error(), "flate-index-"), "parse diagnostic: %v", err)
			assert.FatalIf(
				t, (*testCaseInput.previous) !=
					"" && err.Error() != (*testCaseInput.previous), "unstable parse diagnostic: %q, previously %q",
				err, (*testCaseInput.previous),
			)
			(*testCaseInput.previous) = err.Error()
		} else {
			assert.FatalIf(
				t,
				err != nil || len(idx.Entries["chart"]) != 1,
				"partial index: %v, %v",
				idx,
				err,
			)
		}
		if output.Len() != 0 {
			t.Fatalf("index loader emitted diagnostics: %s", output.String())
		}
	}
}

type testFetchIndexDecodeBudgetCaseCallbackInputs struct {
	tc **struct {
		name     string
		restored bool
		canceled bool
	}
}

func testFetchIndexDecodeBudgetCaseCallback(t *testing.T, testCaseInput testFetchIndexDecodeBudgetCaseCallbackInputs) {
	t.Helper()
	owner := cachetest.New(t, "", sourcecache.New)
	cfg := Config{Cache: owner, Concurrency: 256}
	f := New(nil, cfg)
	data := map[string]string{
		"/one/index.yaml": helmRepoIndex(""),
		"/two/index.yaml": testutil.HelmIndex(testutil.IndexedChart("app-template", "2.0.0", "", "")),
	}
	var calls atomic.Int32
	transfer := make(chan struct{})
	client := &http.Client{Transport: chartTransport(func(req *http.Request) (*http.Response, error) {
		body, index := data[req.URL.Path]
		if index {
			calls.Add(1)
			if !(*testCaseInput.tc).restored {
				select {
				case <-transfer:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
		} else {
			body = "chart"
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	repositories := []*httpRepository{
		{HelmRepository: httpRepo("https://charts.test/one"), client: client},
		{HelmRepository: httpRepo("https://charts.test/two"), client: client},
	}
	if (*testCaseInput.tc).restored {
		for _, r := range repositories {
			{
				_, err := f.fetchIndex(t.Context(), r, &sourcecache.Policy{})
				assert.NoError(t, err)
			}
		}
		f = New(nil, cfg)
	}
	calls.Store(0)
	if cap(f.indexDecodes) != 2 {
		t.Fatalf("decode budget = %d, want 2 from 256 task slots", cap(f.indexDecodes))
	}
	for range cap(f.indexDecodes) {
		f.indexDecodes <- struct{}{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, len(repositories))
	for i, r := range repositories {
		go func() {
			_, err := f.fetchHTTPChart(
				ctx,
				r,
				helmChart(r.Name, "app-template", fmt.Sprintf("%d.0.0", i+1)),
				&sourcecache.Policy{},
			)
			done <- err
		}()
	}
	testFetchIndexDecodeBudgetCaseCallbackCompletion(
		t,
		&testFetchIndexDecodeBudgetCaseCallbackCompletionInputs{
			done:          &done,
			calls:         &calls,
			testCaseInput: &testCaseInput,
			cancel:        &cancel,
			repositories:  &repositories,
			data:          &data,
			f:             &f,
			transfer:      &transfer,
		},
	)
}

func testFetchIndexDecodeBudgetCaseCallbackCompletion(
	t *testing.T,
	captures *testFetchIndexDecodeBudgetCaseCallbackCompletionInputs,
) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-(*captures.done):
		t.Fatalf("index decoded while all permits were borrowed: %v", err)
	default:
	}
	assert.FatalIf(
		t,
		captures.calls.Load() != 0,
		"%s",
		"waiting indexes acquired raw responses outside the decode budget",
	)

	if (*captures.testCaseInput.tc).canceled {
		(*captures.cancel)()
		synctest.Wait()
		for range *captures.repositories {
			{
				err := <-(*captures.done)
				assert.FatalIf(t, !errors.Is(err, context.Canceled), "blocked decode cancellation: %v", err)
			}
		}
		for _, body := range *captures.data {
			{
				_, ok := (*captures.f).indexCache.Load("sha256:" + chartDigest([]byte(body)))
				assert.FatalIf(t, ok, "%s", "canceled decode published an index")
			}
		}
	}
	for range cap((*captures.f).indexDecodes) {
		<-(*captures.f).indexDecodes
	}
	if (*captures.testCaseInput.tc).canceled {
		close((*captures.transfer))
		for i, r := range *captures.repositories {
			{
				_, err := (*captures.f).fetchHTTPChart(
					t.Context(),
					r,
					helmChart(r.Name, "app-template", fmt.Sprintf("%d.0.0", i+1)),
					&sourcecache.Policy{},
				)
				assert.NoError(t, err)
			}
		}
	} else {
		synctest.Wait()
		if !(*captures.testCaseInput.tc).restored &&
			(captures.calls.Load() != 2 || len((*captures.f).indexDecodes) != 2) {
			t.Errorf(
				"two permits did not admit two indexes: calls=%d permits=%d", captures.calls.
					Load(), len((*captures.f).indexDecodes),
			)
		}
		close((*captures.transfer))
		for range *captures.repositories {
			{
				err := <-(*captures.done)
				assert.NoError(t, err)
			}
		}
	}
	assert.FatalIf(t, len((*captures.f).indexDecodes) != 0, "%s", "decode did not return its borrowed permit")
}

type testFetchIndexDecodeBudgetCaseCallbackCompletionInputs struct {
	done          *chan error
	calls         *atomic.Int32
	testCaseInput *testFetchIndexDecodeBudgetCaseCallbackInputs
	cancel        *context.CancelFunc
	repositories  *[]*httpRepository
	data          *map[string]string
	f             **Fetcher
	transfer      *chan struct{}
}

func TestFetchIndex_AuthorityAndDecodeIdentity(t *testing.T) {
	t.Parallel()
	var changed atomic.Bool
	var requests [2]atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := 0
		if strings.HasPrefix(r.URL.Path, "/two/") {
			i = 1
		}
		user, password, ok := r.BasicAuth()
		if !ok || user != fmt.Sprintf("authority-%d", i) || password != "synthetic" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		requests[i].Add(1)
		body := helmRepoIndex("")
		if i == 1 && changed.Load() {
			body = testutil.HelmIndex(testutil.IndexedChart("app-template", "2.0.0", "", ""))
		}
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()
	owner := cachetest.New(t, "", sourcecache.New)
	fetcher := New(nil, Config{Cache: owner, Network: newTestNetwork(t), Concurrency: 2})
	recorder := &manifest.WorkRecorder{
		Key: manifest.WorkKey{Tree: manifest.TreeID{Cluster: ".", Side: manifest.TreeHead}},
	}
	ctx := t.Context()
	var indexes [2]*repo.IndexFile
	var authorities [2]*httpRepository
	for i, path := range []string{"one", "two"} {
		r := httpRepo(server.URL + "/" + path)
		r.Name = path
		r.Interval.Duration = 0
		authorities[i] = &httpRepository{
			HelmRepository: r,
			username:       fmt.Sprintf("authority-%d", i),
			password:       "synthetic",
			material:       path,
			client:         server.Client(),
		}
		var err error
		indexes[i], err = fetcher.fetchIndex(ctx, authorities[i],
			&sourcecache.Policy{Work: &manifest.AcquisitionWork{Scope: recorder.Scope().Source(r.Named())}})
		assert.NoError(t, err)
	}
	assert.Equal(t, indexes[0] == indexes[1], true)
	changed.Store(true)
	next, err := fetcher.fetchIndex(ctx, authorities[1],
		&sourcecache.Policy{Work: &manifest.AcquisitionWork{Scope: recorder.Scope().Source(authorities[1].Named())}})
	assert.NoError(t, err)
	assert.Equal(t, next == indexes[0], false)
	assert.Equal(t, requests[0].Load(), int64(1))
	assert.Equal(t, requests[1].Load(), int64(2))
	decodes := map[string]uint64{}
	acquisitions := map[manifest.NamedResource]uint64{}
	{
		records := recorder.Scope().Snapshot(0).Normalize()
		for recordIndex := range records {
			record := &records[recordIndex]
			switch string(record.Key.Phase) {
			case string(manifest.WorkIndexDecode):
				decodes[record.Key.Input] += record.Counts.Attempts
			case string(manifest.WorkAcquisition):
				acquisitions[record.Key.Source] += record.Counts.RemoteTransfers
			}
		}
	}
	assert.Diff(t, decodes, map[string]uint64{
		"sha256:" + chartDigest([]byte(helmRepoIndex(""))):                                                          1,
		"sha256:" + chartDigest([]byte(testutil.HelmIndex(testutil.IndexedChart("app-template", "2.0.0", "", "")))): 1,
	})
	assert.Diff(
		t,
		acquisitions,
		map[manifest.NamedResource]uint64{authorities[0].Named(): 1, authorities[1].Named(): 2},
	)
}
