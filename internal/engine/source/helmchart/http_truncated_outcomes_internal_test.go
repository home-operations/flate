package helmchart

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/source/fetcherr"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

const replayRepositoryURL = "https://charts.invalid"

type truncatedOutcomeCase struct {
	target   string
	status   int
	attempts int
	wait     time.Duration
}

func testFetchHTTPChartTruncatedOutcomeReplayCase(t *testing.T, tc truncatedOutcomeCase) {
	t.Helper()
	indexFailure := tc.target == "/index.yaml"
	var indexHits, chartHits int
	transport := chartTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/index.yaml" {
			indexHits++
			if !indexFailure {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(helmRepoIndex(""))),
				}, nil
			}
		} else {
			chartHits++
		}
		if tc.status != 0 {
			return &http.Response{StatusCode: tc.status, Body: http.NoBody}, nil
		}
		body := io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(io.ErrUnexpectedEOF))
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
	})

	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		r := httpRepo(replayRepositoryURL)
		hc := helmChart("repo", "app-template", "1.0.0")
		policy := sourcecache.Policy{Retry: sourcecache.RetryConfig{
			Attempts: tc.attempts,
			MinWait:  time.Nanosecond,
			MaxWait:  time.Nanosecond,
		}}

		coldCache, err := sourcecache.New(t.Context(), root)
		assert.NoError(t, err)
		t.Cleanup(func() { _ = coldCache.Close() })
		cold := New(nil, Config{Network: newTestNetwork(t), Cache: coldCache})
		coldRepo := preparedHTTP(t, cold, testInputs{}, r)
		coldRepo.client.Transport = transport

		start := time.Now()
		_, err = cold.fetchHTTPChart(t.Context(), coldRepo, hc, &policy)
		coldAt := time.Now()
		t.Logf("initial at +%s: index=%d chart=%d", coldAt.Sub(start), indexHits, chartHits)
		assertTruncatedOutcome(t, err, tc.status, r.URL+tc.target)
		wantIndex, wantChart := tc.attempts, 0
		if !indexFailure {
			wantIndex, wantChart = 1, tc.attempts
		}
		assert.FatalIf(t, indexHits != wantIndex || chartHits != wantChart,
			"initial requests: index=%d chart=%d, want index=%d chart=%d",
			indexHits, chartHits, wantIndex, wantChart)
		assert.NoError(t, coldCache.Close())

		warmCache, err := sourcecache.New(t.Context(), root)
		assert.NoError(t, err)
		t.Cleanup(func() { _ = warmCache.Close() })
		assert.FatalIf(t, warmCache == coldCache, "%s", "reopened cache reused the closed owner")
		warm := New(nil, Config{Network: newTestNetwork(t), Cache: warmCache})
		warmRepo := preparedHTTP(t, warm, testInputs{}, r)
		warmRepo.client.Transport = transport

		var liveURL string
		waitsBeforeReplay := tc.wait > 0
		if waitsBeforeReplay {
			time.Sleep(tc.wait)
			wantIndex++
			liveURL = r.URL + tc.target
		}
		warmAt := time.Now()
		assert.ErrorIf(t, warmAt.Sub(coldAt) != tc.wait, "warm lookup after %s, want %s", warmAt.Sub(coldAt), tc.wait)
		_, err = warm.fetchHTTPChart(t.Context(), warmRepo, hc, &policy)
		t.Logf("warm at +%s: index=%d chart=%d", warmAt.Sub(start), indexHits, chartHits)
		assert.ErrorIf(t, indexHits != wantIndex || chartHits != wantChart,
			"warm requests: index=%d chart=%d, want index=%d chart=%d",
			indexHits, chartHits, wantIndex, wantChart)
		assertTruncatedOutcome(t, err, tc.status, liveURL)

		eofOrUnavailable := tc.status == 0 || tc.status == http.StatusServiceUnavailable
		if !waitsBeforeReplay && tc.attempts == 1 && indexFailure && eofOrUnavailable {
			indexAt := time.Now()
			_, err = warm.fetchIndex(t.Context(), warmRepo, &policy)
			t.Logf("direct index at +%s: index=%d chart=%d", indexAt.Sub(start), indexHits, chartHits)
			assert.ErrorIf(t, indexHits != 1 || chartHits != 0,
				"direct index requests: index=%d chart=%d, want index=1 chart=0", indexHits, chartHits)
			assertTruncatedOutcome(t, err, tc.status, "")
		}
	})
}

func assertTruncatedOutcome(t *testing.T, err error, status int, liveURL string) {
	t.Helper()
	attempted := liveURL != ""
	terminal, isTerminal := errors.AsType[*sourcecache.TerminalError](err)
	assert.FatalIf(t, !isTerminal || terminal.Attempted != attempted || !errors.Is(err, manifest.ErrFlux),
		"terminal=%+v, error=%v, want Attempted=%t and ErrFlux", terminal, err, attempted)
	if status == 0 {
		transport, ok := errors.AsType[*url.Error](err)
		assert.FatalIf(t, !ok || transport.Op != "Get" || transport.URL != liveURL ||
			!errors.Is(transport.Err, io.ErrUnexpectedEOF), "transport=%+v, error=%v", transport, err)
		t.Logf("Attempted=%t cause=%T op=%q URL=%q error=%v", terminal.Attempted,
			transport, transport.Op, transport.URL, transport.Err)
		return
	}

	response, ok := errors.AsType[*fetcherr.ResponseError](err)
	assert.FatalIf(t, !ok || response.StatusCode != status || response.Op != http.MethodGet,
		"response=%+v, error=%v, want HTTP %d", response, err, status)
	if attempted {
		assert.ErrorIf(t, !strings.Contains(response.Error(), liveURL), "live target missing: %v", response)
	} else {
		assert.ErrorIf(t, strings.Contains(response.Error(), replayRepositoryURL), "replayed URL: %v", response)
	}
	t.Logf("Attempted=%t cause=%T op=%q response=%q", terminal.Attempted, response, response.Op, response)
}
