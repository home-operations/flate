package helm

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplateCache_StorageFailures(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{"lookup", "read", "publication", "construction"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			testTemplateCacheStorageFailuresCase(t, &fault)
		},
		)
	}
}

func testTemplateCacheStorageFailuresCase(t *testing.T, testCaseInput *string,
) {
	t.Helper()

	persistent := cache.RenderPersistenceDisabledReason() == ""
	chartDir := t.TempDir()
	testutil.WriteFile(t, chartDir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteManifests(t, chartDir, "mychart/templates/cm.yaml", manifesttest.ConfigMap("", "fresh", nil))
	if (*testCaseInput) == "construction" {
		testutil.WriteManifests(t, chartDir, "mychart/crds/a-valid.yaml", manifesttest.ConfigMap("", "prefix", nil))
		testutil.WriteFile(t, chartDir, "mychart/crds/b-invalid.yaml", "apiVersion: [\n")
	}
	root := t.TempDir()
	owner := cachetest.New(t, root, cache.New)
	cli := NewClient(owner, nil)
	cliSources := localChartResolver(t, "chart-repo", "flux-system", chartDir)
	hr := newHR()
	var contentKey string
	wantDocuments := 0
	switch *testCaseInput {
	case "publication":
		wantDocuments = 1
	case "lookup", "read":
		testTemplateCacheStorageFailuresCaseLoop(t, struct {
			cli        **Client
			hr         **manifest.HelmRelease
			cliSources *Sources
		}{cli: &cli, hr: &hr, cliSources: &cliSources})
		d, err := cli.describeChart(t.Context(), hr, cliSources.chartInput(hr))
		assert.NoError(t, err)
		assert.FatalIf(t, d.record == nil, "%s", "lookup fault fixture did not warm a typed record")
		contentKey = d.record.frame.Key
	}
	switch *testCaseInput {
	case "read":
		r, _, _, err := owner.Blob(
			t.Context(),
			cache.BlobKey{
				Content: contentKey,
				Render:  cache.RenderAccepted,
			},
			&cache.Policy{MaxAge: cache.Forever},
			nil,
		)
		if persistent {
			assert.NoError(t, err)
			data, readErr := fs.ReadFile(r, "content")
			assert.NoError(t, readErr)

			sum := digest.FromBytes(data)
			blob := filepath.Join(root, "oci", "blobs", sum.Algorithm().String(), sum.Encoded())
			assert.NoError(t, os.Remove(blob))
			assert.NoError(t, os.Mkdir(blob, 0o750))
			cli = NewClient(owner, nil)
			cliSources = localChartResolver(t, "chart-repo", "flux-system", chartDir)
		} else {
			assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
			assert.Equal(t, r == nil, true)
		}
	default:
		assert.NoError(t, os.RemoveAll(root))
	}
	history, complete := cli.PreviousRender(t.Context(), hr, nil, RenderOptions{Sources: cliSources})
	assert.Equal(t, history == nil, true)
	assert.Equal(t, complete, false)
	for range 2 {
		admissions := 0
		out, receipt31, err := testutil.RenderMaps(
			cli.Template(t.Context(), hr, nil, RenderOptions{
				Sources: cliSources,
				Admit: func(admission RenderAdmission) (bool, error) {
					admissions++
					assert.Equal(t, admission.Key != "", true)
					return false, nil
				},
			}),
		)
		assert.Equal(t, admissions, 1)
		if err == nil {
			err = cli.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   hr.Named(),
					Receipt: receipt31,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
		}

		if !persistent && *testCaseInput != "construction" {
			assert.NoError(t, err)
			assert.Equal(t, len(out), 1)
			assert.Equal(t, hasRenderField(out, "name", "fresh"), true)
			continue
		}

		if (*testCaseInput) == "read" {
			pathErr, ok := errors.AsType[*fs.PathError](err)
			assert.FatalIf(t, !ok || pathErr.Op != "read", "read fault did not precede decoding: %v", err)
		}
		assert.FatalIf(
			t, (*testCaseInput) ==
				"construction" && !errors.Is(err, manifest.ErrInput), "construction did not precede publication: %v",
			err,
		)
		assert.FatalIf(t, len(out) != wantDocuments || !errors.Is(err, manifest.ErrFlux) ||
			errors.Is(
				err,
				errdef.ErrNotFound,
			), "%s fault returned output %q, error %v", (*testCaseInput), out, err)
	}
	for _, admissionErr := range []error{nil, errors.New("admission failed")} {
		admissions := 0
		docs, receipt, err := cli.Template(t.Context(), hr, nil, RenderOptions{
			Sources: cliSources,
			Admit: func(admission RenderAdmission) (bool, error) {
				admissions++
				assert.Equal(t, admission.Key != "", true)
				return true, admissionErr
			},
		})
		assert.Equal(t, admissions, 1)
		assert.Equal(t, err, admissionErr)
		assert.Equal(t, docs == nil, true)
		assert.Equal(t, receipt == nil, true)
	}
	if persistent && *testCaseInput == "lookup" {
		assert.Equal(t, errors.Is(owner.Close(), fs.ErrNotExist), true)
	}
}

func testTemplateCacheStorageFailuresCaseLoop(t *testing.T, loopInputs struct {
	cli        **Client
	hr         **manifest.HelmRelease
	cliSources *Sources
},
) {
	t.Helper()

	for range 2 {
		_, receipt30, err := testutil.RenderMaps(
			(*loopInputs.cli).Template(
				t.Context(),
				(*loopInputs.hr),
				nil,
				RenderOptions{Options: Options{}, Sources: (*loopInputs.cliSources)},
			),
		)
		if err == nil {
			{
				recordErr := (*loopInputs.cli).cache.RecordRender(
					t.Context(),
					cache.RenderAcceptance{
						Owner:   (*loopInputs.hr).Named(),
						Receipt: receipt30,
						Records: emptyRenderInventory,
						Sources: []manifest.SourceEvidence{},
					},
				)
				assert.NoError(t, recordErr)
			}
		}

		assert.NoError(t, err)
	}
}
