package oci

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/pkg/manifest"
)

type inputsRegistryRoute struct{ method, path string }

func (r inputsRegistryRoute) matches(req *http.Request) bool {
	return req.Method == r.method && req.URL.Path == r.path
}

func inputsListingRoute() inputsRegistryRoute {
	return inputsRegistryRoute{http.MethodGet, "/v2/fixture/tags/list"}
}

type inputsCancellationStage struct {
	name      string
	route     inputsRegistryRoute
	wantError string
}

func TestFetcher_InputsCanceledWork(t *testing.T) {
	t.Parallel()
	stages := []inputsCancellationStage{
		{"listing", inputsListingRoute(), "failed to decode response: EOF"},
		{
			"selected digest",
			inputsRegistryRoute{http.MethodHead, "/v2/fixture/manifests/a"},
			"invalid response `Content-Type` header",
		},
	}
	t.Run("buffered_response", func(t *testing.T) {
		t.Parallel()
		testFetcherInputsBufferedResponse(t, stages)
	})
	for _, stage := range stages {
		t.Run(stage.name, func(t *testing.T) {
			t.Parallel()
			testFetcherInputsCanceledWorkCase(t, stage.route)
		},
		)
	}
}

func testFetcherInputsCanceledWorkCase(t *testing.T, target inputsRegistryRoute) {
	t.Helper()

	artifact := newFakeOCIArtifact(
		t,
		map[string]string{"app.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "app", nil))},
	)
	upstream := startFakeRegistry(t, artifact.manifest, artifact.config, artifact.layer)
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	gate := newInputsResponseGate(target)
	release := sync.OnceFunc(func() { close(gate.respond) })
	srv := httptest.NewTLSServer(gate.handler(guard, upstream.Config.Handler))
	t.Cleanup(srv.Close)
	config := filepath.Join(t.TempDir(), "config.json")
	testutil.WriteFileAt(t, config, `{}`)
	provider := &manifest.ResourceSetInputProvider{
		Name:      "images",
		Namespace: "apps",
		Type:      fluxopv1.InputProviderOCIArtifactTag,
		URL:       "oci://" + mustURL(t, srv.URL).Host + "/fixture",
		Insecure:  true,
	}
	reads := (testInputs{}).readSet(provider)
	defer reads.Close()
	f := &Fetcher{
		Network:        newTestNetwork(t),
		Cache:          cachetest.New(t, t.TempDir(), cache.New),
		RegistryConfig: config,
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var acquisitionErr error
	go func() {
		defer close(done)
		artifact, err := fetchtest.Fetch(ctx, f.FetchInputs, provider, reads, &cache.Policy{}, nil)
		if artifact != nil {
			err = fmt.Errorf("partial artifact admitted: %v", artifact)
		}
		acquisitionErr = err
	}()
	defer func() {
		cancel()
		release()
		<-done
	}()
	select {
	case <-gate.entered:
	case <-done:
		t.Fatalf("acquisition returned before the target request: %v", acquisitionErr)
	case <-guard.Done():
		t.Fatalf("waiting for the target request: %v", guard.Err())
	}
	cancel()
	select {
	case <-done:
	case <-guard.Done():
		t.Fatalf("waiting for the canceled acquisition: %v", guard.Err())
	}
	release()
	assert.FatalIf(
		t,
		!errors.Is(acquisitionErr, context.Canceled) || errors.Is(acquisitionErr, manifest.ErrMissingSecret),
		"canceled acquisition: %v",
		acquisitionErr,
	)
	got, err := fetchtest.Fetch(t.Context(), f.FetchInputs, provider, reads, &cache.Policy{}, nil)
	assert.NoError(t, err)
	var inputs []map[string]any
	assert.NoError(t, json.Unmarshal([]byte(mustReadFile(t, got.FS, "inputs.json")), &inputs))
	assert.Equal(t, len(inputs), 2)
}

func testFetcherInputsBufferedResponse(t *testing.T, stages []inputsCancellationStage) {
	t.Helper()
	for _, stage := range stages {
		t.Run(stage.name, func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct {
				name         string
				cancel       bool
				transportErr error
			}{
				{name: "canceled", cancel: true},
				{name: "live"},
				{name: "canceled_short_write", cancel: true, transportErr: io.ErrShortWrite},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					testFetcherInputsBufferedResponseCase(t, &stage, tc.cancel, tc.transportErr)
				})
			}
		})
	}
}

func testFetcherInputsBufferedResponseCase(
	t *testing.T, stage *inputsCancellationStage, canceled bool, transportErr error,
) {
	t.Helper()
	guard, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fixture := newFakeOCIArtifact(
		t,
		map[string]string{"app.yaml": manifesttest.YAML(manifesttest.ConfigMap("", "app", nil))},
	)
	upstream := startFakeRegistry(t, fixture.manifest, fixture.config, fixture.layer)
	probe := bufferedInputsResponse{
		inputsResponseGate: newInputsResponseGate(stage.route),
		received:           make(chan func() error, 1),
		release:            make(chan struct{}),
		failure:            transportErr,
	}
	srv := httptest.NewTLSServer(probe.handler(guard, upstream.Config.Handler))
	t.Cleanup(srv.Close)
	provider := &manifest.ResourceSetInputProvider{
		Name:      "images",
		Namespace: "apps",
		Type:      fluxopv1.InputProviderOCIArtifactTag,
		URL:       "oci://" + mustURL(t, srv.URL).Host + "/fixture",
		Insecure:  true,
	}
	plan, err := provider.InputPlan()
	assert.NoError(t, err)
	f := &Fetcher{Network: newTestNetwork(t), Cache: cachetest.New(t, t.TempDir(), cache.New)}
	op := &operation{Fetcher: f}
	request, err := op.resolvedRepository(ctx, plan.Registry)
	assert.NoError(t, err)

	request.client.Client = &http.Client{Transport: probe.transport(guard, srv.Client().Transport)}

	key := cache.BlobKey{Content: t.Name()}
	policy := &cache.Policy{Timeout: &plan.Registry.Timeout}
	done := make(chan struct{})
	var artifact fs.FS
	var artifactKey string
	var acquisitionErr, producerErr, attemptErr error
	produce := func(attempt context.Context, input cache.ProducerInput) (cache.ProducerResult, error) {
		return produceRegistryInputs(attempt, &request, provider, input)
	}
	go func() {
		defer close(done)
		artifact, _, artifactKey, acquisitionErr = f.Cache.Blob(ctx, key, policy,
			func(attempt context.Context, input cache.ProducerInput) (cache.ProducerResult, error) {
				result, cause := produce(attempt, input)
				producerErr, attemptErr = cause, attempt.Err()
				return result, cause
			},
		)
	}()
	defer func() {
		stop()
		cancel()
		<-done
	}()
	select {
	case <-probe.entered:
	case <-done:
		t.Fatalf("acquisition returned before the target request: %v", acquisitionErr)
	case <-guard.Done():
		t.Fatalf("waiting for the target request: %v", guard.Err())
	}
	close(probe.respond)
	var requestErr func() error
	select {
	case requestErr = <-probe.received:
	case <-done:
		t.Fatalf("acquisition returned before the complete empty HTTP 200: %v", acquisitionErr)
	case <-guard.Done():
		t.Fatalf("waiting for the complete empty HTTP 200: %v", guard.Err())
	}
	assert.NoError(t, requestErr())
	var wantContext error
	if canceled {
		cancel()
		wantContext = context.Canceled
	}
	assert.Equal(t, requestErr(), wantContext)
	close(probe.release)
	select {
	case <-done:
	case <-guard.Done():
		t.Fatalf("waiting for acquisition return: %v", guard.Err())
	}

	orasErr := errors.Unwrap(producerErr)
	t.Logf(
		"%s %s: received empty 200 while live; released with attempt=%v; ORAS=%v; producer attempt=%v; acquisition=%v; filesystem=%t key=%q",
		stage.route.method,
		stage.route.path,
		wantContext,
		orasErr,
		attemptErr,
		acquisitionErr,
		artifact != nil,
		artifactKey,
	)
	assert.Equal(t, attemptErr, wantContext)
	if transportErr != nil {
		assert.FatalIf(t, !errors.Is(orasErr, transportErr), "ORAS transport error: %v", orasErr)
	} else {
		assert.FatalIf(
			t,
			orasErr == nil || !strings.Contains(orasErr.Error(), stage.wantError),
			"ORAS response error: %v",
			orasErr,
		)
	}
	assert.FatalIf(
		t,
		artifact != nil || artifactKey != "",
		"partial acquisition: filesystem=%t key=%q",
		artifact != nil,
		artifactKey,
	)
	assert.FatalIf(
		t,
		!errors.Is(acquisitionErr, manifest.ErrFlux) || errors.Is(acquisitionErr, manifest.ErrMissingSecret),
		"acquisition classification: %v",
		acquisitionErr,
	)
	if !canceled {
		assert.ErrorIf(
			t,
			!errors.Is(acquisitionErr, producerErr),
			"live acquisition lost response error: %v",
			acquisitionErr,
		)
		return
	}
	assert.ErrorIf(t, !errors.Is(acquisitionErr, context.Canceled), "canceled acquisition: %v", acquisitionErr)

	reuse := &cache.Policy{MaxAge: cache.Forever, Timeout: policy.Timeout}
	cached, _, cachedKey, err := f.Cache.Blob(t.Context(), key, reuse, nil)
	assert.FatalIf(t, cached != nil || cachedKey != "" || !errors.Is(err, errdef.ErrNotFound),
		"canceled result retained: filesystem=%t key=%q error=%v", cached != nil, cachedKey, err)

	request.client.Client = srv.Client()
	fresh, _, freshKey, err := f.Cache.Blob(t.Context(), key, reuse, produce)
	assert.NoError(t, err)
	assert.FatalIf(t, fresh == nil || freshKey == "", "fresh acquisition: filesystem=%t key=%q", fresh != nil, freshKey)
	var inputs []struct {
		Tag    string `json:"tag"`
		Digest string `json:"digest"`
	}
	data := mustReadFile(t, cache.NameBlob("inputs.json", fresh), "inputs.json")
	assert.NoError(t, json.Unmarshal([]byte(data), &inputs))
	assert.FatalIf(t, len(inputs) != 2, "fresh inputs: %v", inputs)
	assert.Equal(t, inputs[0].Tag, "b")
	assert.Equal(t, inputs[1].Tag, "a")
	for _, input := range inputs {
		assert.Equal(t, input.Digest, fixture.manifestDigest)
	}
}

type inputsResponseGate struct {
	target           inputsRegistryRoute
	entered, respond chan struct{}
}

func newInputsResponseGate(target inputsRegistryRoute) inputsResponseGate {
	return inputsResponseGate{target: target, entered: make(chan struct{}), respond: make(chan struct{})}
}

func (g *inputsResponseGate) handler(guard context.Context, upstream http.Handler) http.Handler {
	var intercepted atomic.Bool
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.target.matches(r) && intercepted.CompareAndSwap(false, true) {
			close(g.entered)
			select {
			case <-g.respond:
			case <-guard.Done():
			}
			return
		}
		if inputsListingRoute().matches(r) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"name":"fixture","tags":["a","b"]}`)
			return
		}
		upstream.ServeHTTP(w, r)
	})
}

type bufferedInputsResponse struct {
	inputsResponseGate

	release  chan struct{}
	received chan func() error
	failure  error
}

func (p *bufferedInputsResponse) transport(guard context.Context, base http.RoundTripper) http.RoundTripper {
	var buffered atomic.Bool
	return registryRoundTripper(func(r *http.Request) (*http.Response, error) {
		resp, transportErr := base.RoundTrip(r)
		if transportErr != nil || !p.target.matches(r) || !buffered.CompareAndSwap(false, true) {
			return resp, transportErr
		}
		body, readErr := io.ReadAll(resp.Body)
		if bodyErr := errors.Join(readErr, resp.Body.Close()); bodyErr != nil {
			return nil, bodyErr
		}
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "" || len(body) != 0 {
			return nil, fmt.Errorf(
				"probe response: status=%d type=%q body=%q",
				resp.StatusCode,
				resp.Header.Get("Content-Type"),
				body,
			)
		}
		resp.Body = http.NoBody
		p.received <- r.Context().Err
		select {
		case <-p.release:
			if p.failure != nil {
				return nil, p.failure
			}
			return resp, nil
		case <-guard.Done():
			return nil, guard.Err()
		}
	})
}
