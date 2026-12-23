package helmchart

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/fetchtest"

	"github.com/home-operations/flate/internal/testutil/assert"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
)

func startHelmRepoCounted(
	t *testing.T,
	chartBytes []byte,
	indexDigest string,
) countedHelmRepository {
	t.Helper()
	ih, ch := 0, 0
	mux := http.NewServeMux()
	mux.HandleFunc("/index.yaml", func(w http.ResponseWriter, _ *http.Request) {
		ih++
		w.Header().Set("Content-Type", "application/x-yaml")
		_, _ = w.Write([]byte(helmRepoIndex(indexDigest)))
	})
	mux.HandleFunc("/app-template-1.0.0.tgz", func(w http.ResponseWriter, _ *http.Request) {
		ch++
		w.Header().Set("Content-Type", "application/gzip")
		_, _ = w.Write(chartBytes)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return countedHelmRepository{server: srv, indexHits: &ih, chartHits: &ch}
}

// fetcherWithCache builds a Fetcher over a caller-supplied cache+layout, so a
// test can stand up two Fetchers sharing one on-disk cache — simulating two
// separate `flate` invocations (each with a fresh in-process indexCache).
func fetcherWithCache(t *testing.T, r *manifest.HelmRepository, cache *sourcecache.Cache) (*Fetcher, testInputs) {
	t.Helper()
	fInputs := testInputs{repos: func(_, _ string) *manifest.HelmRepository { return r }}
	f := New(nil, Config{Network: newTestNetwork(t), Cache: cache})

	return f, fInputs
}

func TestResolveChart_DiskCacheSkipsIndexWarm(t *testing.T) {
	t.Parallel()
	chartBytes := buildChartTarGz(t, "app-template", "1.0.0")
	repository := startHelmRepoCounted(t, chartBytes, chartDigest(chartBytes))

	r := httpRepo(repository.server.URL)
	r.Interval = metav1.Duration{Duration: time.Hour} // fresh window

	root := t.TempDir()
	cache := cachetest.New(t, root, sourcecache.New)

	cold, coldInputs := fetcherWithCache(t, r, cache)
	{
		_, err := fetchtest.Fetch(
			t.Context(),
			cold.Fetch,
			helmChart("repo", "app-template", "1.0.0"),
			coldInputs.readSet(helmChart("repo", "app-template", "1.0.0")),
			&sourcecache.Policy{},
			nil,
		)
		assert.FatalIf(t, err != nil, "cold Fetch: %v", err)
	}
	if *repository.indexHits != 1 || *repository.chartHits != 1 {
		t.Fatalf("cold: indexHits=%d chartHits=%d, want 1/1", *repository.indexHits, *repository.chartHits)
	}

	warm, warmInputs := fetcherWithCache(t, r, cache)
	{
		_, err := fetchtest.Fetch(
			t.Context(),
			warm.Fetch,
			helmChart("repo", "app-template", "1.0.0"),
			warmInputs.readSet(helmChart("repo", "app-template", "1.0.0")),
			&sourcecache.Policy{},
			nil,
		)
		assert.FatalIf(t, err != nil, "warm Fetch: %v", err)
	}
	if *repository.indexHits != 1 {
		t.Errorf(
			"warm run re-fetched index.yaml: indexHits=%d, want 1 (fresh chart must skip it)",
			*repository.indexHits,
		)
	}
	if *repository.chartHits != 1 {
		t.Errorf("warm run re-downloaded chart: chartHits=%d, want 1 (fresh chart must skip it)", *repository.chartHits)
	}
}

func TestResolveChart_StalePartialVersionRefetches(t *testing.T) {
	t.Parallel()
	chartBytes := buildChartTarGz(t, "app-template", "1.0.0")
	repository := startHelmRepoCounted(t, chartBytes, chartDigest(chartBytes))

	r := httpRepo(repository.server.URL)
	r.Interval = metav1.Duration{}
	hc := helmChart("repo", "app-template", "1.0")

	root := t.TempDir()
	cache := cachetest.New(t, root, sourcecache.New)
	for i := range 2 {
		f, fInputs := fetcherWithCache(t, r, cache)
		{
			_, err := fetchtest.Fetch(
				t.Context(),
				f.Fetch,
				hc,
				fInputs.readSet(hc),
				&sourcecache.Policy{},
				nil,
			)
			assert.FatalIf(t, err != nil, "Fetch %d: %v", i, err)
		}
	}
	if *repository.indexHits != 2 {
		t.Errorf("zero-interval must re-fetch index each invocation: indexHits=%d, want 2", *repository.indexHits)
	}
}

func TestResolveChart_DigestlessWarmSkipsIndex(t *testing.T) {
	t.Parallel()
	chartBytes := buildChartTarGz(t, "app-template", "1.0.0")
	repository := startHelmRepoCounted(t, chartBytes, "")
	// digest-less index
	r := httpRepo(repository.server.URL)
	r.Interval = metav1.Duration{Duration: time.Hour}

	root := t.TempDir()
	cache := cachetest.New(t, root, sourcecache.New)
	cold, coldInputs := fetcherWithCache(t, r, cache)
	{
		_, err := fetchtest.Fetch(
			t.Context(),
			cold.Fetch,
			helmChart("repo", "app-template", "1.0.0"),
			coldInputs.readSet(helmChart("repo", "app-template", "1.0.0")),
			&sourcecache.Policy{},
			nil,
		)
		assert.FatalIf(t, err != nil, "cold Fetch: %v", err)
	}
	warm, warmInputs := fetcherWithCache(t, r, cache)
	{
		_, err := fetchtest.Fetch(
			t.Context(),
			warm.Fetch,
			helmChart("repo", "app-template", "1.0.0"),
			warmInputs.readSet(helmChart("repo", "app-template", "1.0.0")),
			&sourcecache.Policy{},
			nil,
		)
		assert.FatalIf(t, err != nil, "warm Fetch: %v", err)
	}
	if *repository.indexHits != 1 {
		t.Errorf("digest-less warm re-fetched index: indexHits=%d, want 1", *repository.indexHits)
	}
	if *repository.chartHits != 1 {
		t.Errorf("digest-less chart hits=%d, want 1 (fresh requested chart)", *repository.chartHits)
	}
}

func TestResolveChart_ExactVersionForever(t *testing.T) {
	t.Parallel()
	data := buildChartTarGz(t, "app-template", "1.0.0")
	repository := startHelmRepoCounted(t, data, chartDigest(data))

	repo := httpRepo(repository.server.URL)
	repo.Interval = metav1.Duration{}
	root := t.TempDir()
	for _, disabled := range []bool{false, false, true} {
		c := cachetest.New(t, root, sourcecache.New)
		f, fInputs := fetcherWithCache(t, repo, c)
		f.disableChartDigestTracking = disabled
		{
			_, err := fetchtest.Fetch(
				t.Context(),
				f.Fetch,
				helmChart("repo", "app-template", "1.0.0"),
				fInputs.readSet(helmChart("repo", "app-template", "1.0.0")),
				&sourcecache.Policy{},
				nil,
			)
			assert.NoError(t, err)
		}
		assert.NoError(t, c.Close())
	}
	if *repository.indexHits != 1 || *repository.chartHits != 1 {
		t.Fatalf("requests: index=%d chart=%d, want 1/1", *repository.indexHits, *repository.chartHits)
	}
	f, fInputs := fetcherWithCache(t, repo, cachetest.New(t, root, sourcecache.New))
	f.disableChartDigestTracking = true
	{
		_, err := fetchtest.Fetch(
			t.Context(),
			f.Fetch,
			helmChart("repo", "app-template", "*"),
			fInputs.readSet(helmChart("repo", "app-template", "*")),
			&sourcecache.Policy{},
			nil,
		)
		assert.NoError(t, err)
	}

	if *repository.indexHits != 2 || *repository.chartHits != 2 {
		t.Fatalf("mutable sibling requests: index=%d chart=%d, want 2/2", *repository.indexHits, *repository.chartHits)
	}
	if repo.Interval != (metav1.Duration{}) {
		t.Fatalf("repository interval mutated: %v", repo.Interval)
	}
}

type countedHelmRepository struct {
	server               *httptest.Server
	indexHits, chartHits *int
}
