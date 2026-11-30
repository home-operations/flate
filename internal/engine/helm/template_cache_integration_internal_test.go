package helm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"oras.land/oras-go/v2/errdef"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"github.com/fluxcd/pkg/apis/kustomize"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplateCache_TemplateIntegration(t *testing.T) {
	t.Parallel()
	t.Run(
		"fresh analysis handoff",
		func(t *testing.T) { t.Parallel(); testTemplateCacheTemplateIntegrationFreshAnalysisHandoff(t) },
	)
	for _, tc := range []struct {
		name, input string
		invalid     bool
	}{
		{"list scalars", `apiVersion: v1
kind: List
items:
- apiVersion: example.test/v1
  kind: Example
  metadata: {name: nested-keys}
  spec:
    mapping: {true: value}
    string: 'yes'
    date: '2001-01-01'
    number: 9007199254740993
`, false},
		{"list partial identity", "apiVersion: v1\nkind: ConfigMapList\nitems: [{apiVersion: v1, metadata: {name: partial}}]\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateCacheTemplateIntegrationCase(t, &tc)
		},
		)
	}
	t.Run("cold coalescing", func(t *testing.T) { t.Parallel(); testTemplateCacheTemplateIntegrationColdCoalescing(t) })
	for _, failure := range []string{"template", "post-renderer"} {
		t.Run(failure+" diagnostics", func(t *testing.T) {
			t.Parallel()
			testTemplateCacheTemplateIntegrationCase2(
				t,
				&failure,
			)
		},
		)
	}
	t.Run("staging write failure", func(t *testing.T) {
		t.Parallel()

		ctx, dir := t.Context(), t.TempDir()
		testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
		template := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: {{ .Values.probe | quote }}}\n"
		testutil.WriteFile(t, dir, "mychart/templates/cm.yaml", template)
		client := NewClient(cachetest.New(t, t.TempDir(), cache.New), nil)
		probe := make(templateActionProbe, 4)
		input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)}
		request, err := client.prepareTemplate(ctx, newHR(), map[string]any{"probe": probe}, &input)
		assert.NoError(t, err)
		assert.Equal(t, request.key != "", true)

		var closedWriter io.Writer
		_, _, _, err = client.cache.Blob(ctx, cache.BlobKey{Content: "staging-writer"}, &cache.Policy{},
			func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
				closedWriter = w.Writer
				_, payloadErr := io.WriteString(w, "payload")
				return cache.ProducerResult{}, payloadErr
			},
		)
		assert.NoError(t, err)

		var result templateResult
		key := cache.BlobKey{Content: request.key, Render: cache.RenderPending}
		_, _, _, writeErr := client.cache.Blob(ctx, key, &cache.Policy{},
			func(ctx context.Context, _ cache.ProducerInput) (cache.ProducerResult, error) {
				return request.produce(ctx, client, &result, cache.ProducerInput{Writer: closedWriter})
			},
		)
		assert.Equal(t, len(result.docs), 1)

		// With valid chart inputs, Helm returns the storage error before a second installation.
		docs, _, err := request.render(ctx, client, writeErr)
		assert.Equal(t, len(docs), 0)
		assert.Equal(t, len(probe), 1)
		assert.NoError(t, ctx.Err())
		storageErr, ok := errors.AsType[*cache.Error](err)
		assert.FatalIf(t, !ok, "expected storage error, got %v", err)
		pathErr, ok := errors.AsType[*fs.PathError](storageErr.Err)
		assert.FatalIf(t, !ok || pathErr.Op != "write" || !errors.Is(pathErr, fs.ErrClosed),
			"expected closed staging file write, got %v", storageErr.Err)
	})
	t.Run("empty stream", func(t *testing.T) { t.Parallel(); testTemplateCacheTemplateIntegrationEmptyStream(t) })
	for _, backing := range []string{"memory", "disk", "acquired"} {
		t.Run(backing, func(t *testing.T) {
			t.Parallel()
			testTemplateCacheTemplateIntegrationCase3(
				t,
				&backing,
			)
		},

		// Remove chart backing alone so completed output remains readable.

		)
	}
}

func testTemplateCacheTemplateIntegrationFreshAnalysisHandoff(t *testing.T) {
	t.Helper()

	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/cm.yaml",
		"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: example}\ndata: {marker: {{ .Values.marker | quote }}}\n",
	)
	cli := NewClient(cachetest.New(t, "", cache.New), nil)
	sources := localChartResolver(t, "chart-repo", "flux-system", dir)
	for _, marker := range []string{"first", "second"} {
		hr := newHR()
		values := map[string]any{"marker": marker}
		input := RenderOptions{Sources: sources}
		prepared, err := cli.prepareTemplate(t.Context(), hr, values, &input)
		assert.NoError(t, err)
		docs, receipt, err := testutil.RenderMaps(cli.Template(t.Context(), hr, values, input))
		assert.NoError(t, err)
		assert.FatalIf(
			t,
			len(docs) != 1 || receipt == nil,
			"fresh render %s returned %d documents and receipt %v",
			marker,
			len(docs),
			receipt,
		)
		cli.chartMu.RLock()
		canonical := cli.chartCache[prepared.loaded.key].analysis
		cli.chartMu.RUnlock()
		frame := receipt.Value().(renderFrame)
		assert.FatalIf(
			t,
			frame.Header.Analysis != canonical,
			"fresh render %s cloned immutable chart analysis",
			marker,
		)
		assert.FatalIf(
			t,
			frame.Header.chart != nil || frame.Stored != nil,
			"%s",
			"fresh receipt retained noncompact backing",
		)
		again, reused, err := testutil.RenderMaps(cli.Template(t.Context(), hr, values, input))
		assert.NoError(t, err)
		assert.Diff(t, docs, again)
		cached := reused.Value().(renderFrame)
		assert.FatalIf(
			t,
			cached.Header.Analysis != canonical,
			"%s",
			"cached render reconstructed canonical analysis",
		)
		assert.Diff(t, frame.Output, cached.Output)
		docs[0]["data"].(map[string]any)["marker"] = "mutated"
		assert.Equal(t, again[0]["data"].(map[string]any)["marker"].(string), marker)
	}
}

func testTemplateCacheTemplateIntegrationCase(
	t *testing.T,
	testCaseInput *struct {
		name    string
		input   string
		invalid bool
	},
) {
	t.Helper()

	dir, root := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/list.yaml",
		"{{ if .Values.fail }}{{ fail \"cache miss action\" }}{{ end }}\n"+testCaseInput.input,
	)
	owner := cachetest.New(t, root, cache.New)
	cli := NewClient(owner, nil)
	sources := localChartResolver(t, "chart-repo", "flux-system", dir)
	first, receipt, firstErr := testutil.RenderMaps(
		cli.Template(t.Context(), newHR(), nil, RenderOptions{Sources: sources}),
	)
	if testCaseInput.invalid {
		assert.FatalIf(
			t,
			!errors.Is(firstErr, manifest.ErrInput) || first != nil,
			"cold invalid list = %#v, %v",
			first,
			firstErr,
		)
	} else {
		assert.NoError(t, firstErr)
		assert.NoError(
			t,
			cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			),
		)
	}
	t.Run("persisted replay", func(t *testing.T) {
		t.Parallel()
		persistent := cache.RenderPersistenceDisabledReason() == ""
		loaded, err := loadDecodedChart(t.Context(), cli, newHR(), sources)
		assert.NoError(t, err)
		loaded.values, loaded.valuesErr = cli.observeValuesFiles(
			t.Context(), &loaded, newHR().ChartValuesFiles,
			newHR().IgnoreMissingValuesFiles,
		)
		assert.NoError(t, loaded.valuesErr)
		key := cache.BlobKey{
			Content: computeTemplateKey(&loaded, map[string]any{}, Options{}, newHR()),
			Render:  cache.RenderAccepted,
		}
		if testCaseInput.invalid {
			raw, splitDocsErr := testutil.SplitDocs([]byte(testCaseInput.input))
			assert.NoError(t, splitDocsErr)
			record := renderRecord{Output: encodedRender(t, raw), Analysis: loaded.analyze()}
			_, _, _, splitDocsErr = owner.Blob(
				t.Context(),
				key,
				&cache.Policy{},
				func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
					return cache.ProducerResult{}, writeTestRecord(t.Context(), w, key, &record)
				},
			)
			assert.NoError(t, splitDocsErr)
		}
		r, _, _, err := owner.Blob(t.Context(), key, &cache.Policy{MaxAge: cache.Forever}, nil)
		wantRaw, splitErr := testutil.SplitDocs([]byte(testCaseInput.input))
		assert.NoError(t, splitErr)
		record := renderRecord{Output: encodedRender(t, wantRaw), Analysis: loaded.analyze()}
		if persistent {
			assert.NoError(t, err)
			assert.NoError(t, readTestRecord(t.Context(), r, &record))
			raw, decodeErr := testutil.DecodeRender(record.Output)
			assert.NoError(t, decodeErr)
			assert.Diff(t, raw, wantRaw)
		} else {
			assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
			assert.Equal(t, r == nil, true)
		}
		values := map[string]any{"fail": true}
		key.Content = computeTemplateKey(&loaded, values, Options{}, newHR())
		_, _, _, err = owner.Blob(
			t.Context(),
			key,
			&cache.Policy{},
			func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
				return cache.ProducerResult{}, writeTestRecord(t.Context(), w, key, &record)
			},
		)
		assert.NoError(t, err)
		assert.NoError(t, owner.Close())
		fresh := NewClient(cachetest.New(t, root, cache.New), nil)
		out, _, err := testutil.RenderMaps(
			fresh.Template(
				t.Context(),
				newHR(),
				values,
				RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
			),
		)
		switch {
		case !persistent:
			assert.Equal(t, out == nil, true)
			assert.Equal(t, errors.Is(err, manifest.ErrInput), false)
			assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
			assert.FatalIf(
				t,
				err == nil || !strings.Contains(err.Error(), "cache miss action"),
				"disabled replay error: %v",
				err,
			)
		case testCaseInput.invalid:
			assert.FatalIf(
				t,
				!errors.Is(err, manifest.ErrInput) || err.Error() != firstErr.Error() || out != nil,
				"persisted invalid list = %#v, %v; cold = %v",
				out,
				err,
				firstErr,
			)
		default:
			assert.NoError(t, err)
			assert.Diff(t, out, first)
		}
		t.Log("verified persisted raw-list hit; Helm action would fail on a miss")
	})
}

func testTemplateCacheTemplateIntegrationColdCoalescing(t *testing.T) {
	t.Helper()

	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk_%t", disk), func(t *testing.T) {
			t.Parallel()
			root := ""
			if disk {
				root = t.TempDir()
			}
			dir := t.TempDir()
			testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
			testutil.WriteFile(
				t,
				dir,
				"mychart/templates/cm.yaml",
				"apiVersion: v1\nkind: ConfigMap\nmetadata: {name: demo}\ndata:\n  action: {{ .Values.probe | quote }}\n",
			)
			cli := NewClient(cachetest.New(t, root, cache.New), nil)
			probe := make(templateActionProbe, 4)
			var outputs [2][]map[string]any
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range outputs {
				wg.Go(func() {
					<-start
					var err error
					outputs[i], _, err = testutil.RenderMaps(
						cli.Template(
							t.Context(),
							newHR(),
							map[string]any{"probe": probe},
							RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
						),
					)
					assert.NoError(t, err)
				})
			}
			close(start)
			wg.Wait()
			assert.Equal(t, len(probe), 1)
			assert.Diff(t, outputs[0], outputs[1])
			outputs[0][0]["data"].(map[string]any)["action"] = "mutated"
			again, _, err := testutil.RenderMaps(
				cli.Template(
					t.Context(),
					newHR(),
					map[string]any{"probe": probe},
					RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
				),
			)
			assert.NoError(t, err)
			assert.Diff(t, again, outputs[1])
			assert.Equal(t, len(probe), 1)
		})
	}
}

func testTemplateCacheTemplateIntegrationCase2(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()

	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
	body := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: demo}\ndata:\n  action: {{ .Values.probe | quote }}\n"
	hr := newHR()
	hr.DisableSchemaValidation = true
	want := "producer diagnostic"
	if (*testCaseInput) == "template" {
		body += `{{ fail "producer diagnostic" }}`
	} else {
		want = "error while running post render"
		hr.PostRenderers = []helmv2.PostRenderer{{Kustomize: &helmv2.Kustomize{Patches: []kustomize.Patch{{
			Patch:  "- op: replace\n  path: /data/missing/child\n  value: changed\n",
			Target: &kustomize.Selector{Kind: "ConfigMap", Name: "demo"},
		}}}}}
	}
	testutil.WriteFile(t, dir, "mychart/templates/cm.yaml", body)
	cli := NewClient(cachetest.New(t, "", cache.New), nil)
	cliSources := localChartResolver(t, "chart-repo", "flux-system", dir)
	probe := make(templateActionProbe, 4)
	var previous error
	for i, keyed := range []bool{false, true} {
		values := map[string]any{"probe": probe}
		if !keyed {
			values["unused"] = func() {}
		}
		var key string
		out, _, err := testutil.RenderMaps(
			cli.Template(
				t.Context(),
				hr,
				values,
				RenderOptions{Sources: cliSources, Admit: func(admission RenderAdmission) (bool, error) {
					value := admission.Key
					key = value
					return false, nil
				}},
			),
		)
		assert.Equal(t, key != "", keyed)
		assert.Equal(t, len(probe), i+1)
		assert.FatalIf(
			t,
			len(out) != 0 || err == nil || !strings.HasPrefix(err.Error(), "helm template: ") ||
				!strings.Contains(err.Error(), want),
			"keyed=%t: output %v, error %v",
			keyed,
			out,
			err,
		)
		{
			_, storage := errors.AsType[*cache.Error](err)
			assert.FatalIf(t, storage, "keyed=%t: producer failure classified as storage: %v", keyed, err)
		}
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), keyed)
		if previous != nil {
			assert.Equal(t, err.Error(), previous.Error())
		}
		previous = err
	}
}

func testTemplateCacheTemplateIntegrationEmptyStream(t *testing.T) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	dir, root := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
	for range 2 {
		cli := NewClient(cachetest.New(t, root, cache.New), nil)
		cliSources := localChartResolver(t, "chart-repo", "flux-system", dir)
		docs, receipt12, err := testutil.RenderMaps(
			cli.Template(t.Context(), newHR(), nil, RenderOptions{Sources: cliSources}),
		)
		if err == nil {
			{
				recordErr := cli.cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   newHR().Named(),
						Receipt: receipt12,
						Records: emptyRenderInventory,
						Sources: []manifest.SourceEvidence{},
					},
				)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
		assert.Equal(t, len(docs), 0)
		{
			loaded, err := cli.describeChart(t.Context(), newHR(), cliSources.chartInput(newHR()))
			assert.NoError(t, err)
			loaded.values, loaded.valuesErr = cli.observeValuesFiles(
				t.Context(), &loaded, newHR().ChartValuesFiles,
				newHR().IgnoreMissingValuesFiles,
			)
			assert.NoError(t, loaded.valuesErr)
			key := cache.BlobKey{
				Content: computeTemplateKey(&loaded, map[string]any{}, Options{}, newHR()),
				Render:  cache.RenderAccepted,
			}
			r, _, _, err := cli.cache.Blob(t.Context(), key, &cache.Policy{MaxAge: cache.Forever}, nil)
			if !persistent {
				assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
				assert.Equal(t, r == nil, true)
				continue
			}
			assert.NoError(t, err)
			var record renderRecord
			assert.NoError(t, readTestRecord(t.Context(), r, &record))

			decoded, err := testutil.DecodeRender(record.Output)
			assert.NoError(t, err)
			assert.Equal(t, len(decoded), 0)
		}
	}
}

func testTemplateCacheTemplateIntegrationCase3(
	t *testing.T,
	testCaseInput *string,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""

	root := ""
	if (*testCaseInput) != "memory" {
		root = t.TempDir()
	}
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", "apiVersion: v2\nname: mychart\nversion: 0.1.0\n")
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/configmap.yaml",
		`{{ if .Values.fail }}{{ fail "cache miss action" }}{{ end }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ .Release.Name }}-cm
data:
  greeting: {{ .Values.greeting }}
extra: {sequence: [{value: original}]}
`,
	)
	owner := cachetest.New(t, root, cache.New)
	cli := NewClient(owner, nil)
	reads := map[string]int{}
	input := os.DirFS(dir)
	chartRoot := ""
	if (*testCaseInput) == "acquired" {
		chartRoot = t.TempDir()
		input = acquireChartFS(t, cachetest.New(t, chartRoot, cache.New), input)
	} else {
		base := input
		input = chartOpenFS{FS: base, open: func(name string) (fs.File, error) {
			reads[name]++
			return base.Open(name)
		}}
	}
	st := store.New()
	st.SetArtifact(newHR().ChartSource(), &store.SourceArtifact{FS: input})
	resolver := NewSources(st, nil)
	cliSources := resolver
	first, receipt13, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			map[string]any{"greeting": "hi"},
			RenderOptions{Options: Options{}, Sources: cliSources},
		),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt13,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	canonical, err := loadDecodedChart(t.Context(), cli, newHR(), cliSources)
	assert.NoError(t, err)
	beforeReads := reads["mychart/templates/configmap.yaml"]
	second, receipt14, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			map[string]any{"greeting": "hi"},
			RenderOptions{Options: Options{}, Sources: cliSources},
		),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt14,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.Diff(t, second, first)
	admittedKey := ""
	blocked, receipt15, err := testutil.RenderMaps(
		cli.Template(t.Context(), newHR(), map[string]any{"greeting": "hi"}, RenderOptions{
			Sources: cliSources,
			Admit: func(admission RenderAdmission) (bool, error) {
				key := admission.Key
				assert.Equal(t, admission.Receipt != nil, true)
				admittedKey = key
				return true, nil
			},
		}),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt15,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.Diff(t, blocked, []map[string]any(nil))
	assert.FatalIf(t, admittedKey == "", "%s", "completed output bypassed admission")
	if (*testCaseInput) != "acquired" {
		assert.Equal(t, reads["mychart/templates/configmap.yaml"], beforeReads+2)
	}
	warm, err := loadDecodedChart(t.Context(), cli, newHR(), cliSources)
	assert.NoError(t, err)
	assert.Equal(t, warm.chart == canonical.chart, true)
	assert.Equal(t, warm.fingerprint, canonical.fingerprint)
	third, receipt16, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			map[string]any{"greeting": "different"},
			RenderOptions{Options: Options{}, Sources: cliSources},
		),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt16,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)
	assert.Equal(t, reflect.DeepEqual(third, first), false)
	loaded, err := loadDecodedChart(t.Context(), cli, newHR(), cliSources)
	assert.NoError(t, err)
	values := map[string]any{"greeting": "hi", "fail": true}
	loaded.values, loaded.valuesErr = cli.observeValuesFiles(
		t.Context(), &loaded, newHR().ChartValuesFiles,
		newHR().IgnoreMissingValuesFiles,
	)
	assert.NoError(t, loaded.valuesErr)
	key := cache.BlobKey{
		Content: computeTemplateKey(&loaded, values, Options{}, newHR()),
		Render:  cache.RenderAccepted,
	}
	_, _, _, err = owner.Blob(
		t.Context(),
		key,
		&cache.Policy{MaxAge: 0},
		func(_ context.Context, w cache.ProducerInput) (cache.ProducerResult, error) {
			writeTestRecordErr := writeTestRecord(t.Context(),
				w,
				key,
				&renderRecord{Output: encodedRender(t, first), Analysis: loaded.analyze()},
			)
			return cache.ProducerResult{}, writeTestRecordErr
		},
	)
	assert.NoError(t, err)

	{
		closeErr := owner.Close()
		assert.NoError(t, closeErr)
	}
	cli = NewClient(cachetest.New(t, root, cache.New), nil)
	cliSources = resolver
	loaded, err = loadDecodedChart(t.Context(), cli, newHR(), cliSources)
	assert.NoError(t, err)
	out, receipt17, err := testutil.RenderMaps(
		cli.Template(t.Context(), newHR(), values, RenderOptions{Options: Options{}, Sources: cliSources}),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt17,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	if root != "" && persistent {
		testTemplateCachePersistedIntegration(
			t,
			&templateCacheIntegrationInputs{
				root:       &root,
				cli:        &cli,
				cliSources: &cliSources,
				loaded:     &loaded,
				values:     &values,
				first:      &first,
				out:        &out,
				err:        &err,
			},
		)
	} else {
		assert.FatalIf(
			t,
			err == nil || !strings.Contains(err.Error(), "cache miss action"),
			"ineligible output did not bypass persistence: %v",
			err,
		)
	}
	warm, err = loadDecodedChart(t.Context(), cli, newHR(), cliSources)
	assert.NoError(t, err)
	assert.Equal(t, warm.chart == loaded.chart, true)
	assert.Equal(t, warm.fingerprint, loaded.fingerprint)
	values["greeting"] = "changed"
	_, receipt26, err := testutil.RenderMaps(
		cli.Template(t.Context(), newHR(), values, RenderOptions{Options: Options{}, Sources: cliSources}),
	)
	if err == nil {
		{
			recordErr := cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   newHR().Named(),
					Receipt: receipt26,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}
	assert.FatalIf(
		t,
		err == nil || !strings.Contains(err.Error(), "cache miss action"),
		"changed input did not miss completed output: %v",
		err,
	)
	testTemplateCacheTemplateIntegrationCase3Loop(t, struct {
		testCaseInput **string
		chartRoot     *string
		input         *fs.FS
		cli           **Client
		cliSources    *Sources
		first         *[]map[string]any
	}{testCaseInput: &testCaseInput, chartRoot: &chartRoot, input: &input, cli: &cli, cliSources: &cliSources, first: &first})
}

func testTemplateCacheTemplateIntegrationCase3Loop(t *testing.T, loopInputs struct {
	testCaseInput **string
	chartRoot     *string
	input         *fs.FS
	cli           **Client
	cliSources    *Sources
	first         *[]map[string]any
},
) {
	t.Helper()

	if (*(*loopInputs.testCaseInput)) == "acquired" {
		assert.NoError(t, os.RemoveAll(filepath.Join((*loopInputs.chartRoot), "oci", "blobs")))
		_, err := fs.ReadFile((*loopInputs.input), "mychart/templates/configmap.yaml")
		assert.FatalIf(t, err == nil, "%s", "backing removal did not prevent chart reads")
		repeated, receipt27, err := testutil.RenderMaps(
			(*loopInputs.cli).Template(
				t.Context(),
				newHR(),
				map[string]any{"greeting": "hi"},
				RenderOptions{Sources: (*loopInputs.cliSources)},
			),
		)
		if err == nil {
			{
				recordErr := (*loopInputs.cli).cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   newHR().Named(),
						Receipt: receipt27,
						Records: emptyRenderInventory,
						Sources: []manifest.SourceEvidence{},
					},
				)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
		assert.Diff(t, repeated, (*loopInputs.first))
	}
}

type templateCacheIntegrationInputs struct {
	root       *string
	cli        **Client
	cliSources *Sources
	loaded     *chartDescription
	values     *map[string]any
	first      *[]map[string]any
	out        *[]map[string]any
	err        *error
}
