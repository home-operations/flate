package helm

import (
	"errors"
	"io/fs"
	"os"
	"reflect"
	"testing"
	"testing/fstest"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	chartcommon "helm.sh/helm/v4/pkg/chart/common"

	"oras.land/oras-go/v2/errdef"

	"github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/pkg/manifest"
)

func testTemplateCacheSubchartPersistenceCase(
	t *testing.T,
	testCaseInput *testTemplateCacheSubchartPersistenceCaseInputs,
) {
	t.Helper()
	persistent := cache.RenderPersistenceDisabledReason() == ""
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"

	files := fstest.MapFS{}
	assert.NoError(
		t,
		fs.WalkDir(os.DirFS((*testCaseInput.dir)), ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			data, err := fs.ReadFile(os.DirFS((*testCaseInput.dir)), name)
			files[name] = &fstest.MapFile{Data: data}
			return err
		}),
	)
	if (*testCaseInput.field) == "template" {
		files["charts/child/templates/cm.yaml"] = manifesttest.ManifestFile(
			manifesttest.ConfigMap(
				"",
				"{{ .Chart.Name }}",
				map[string]string{"edited-template": "{{ .Values.marker }}"},
			),
		)
	} else {
		files["charts/child/values.yaml"].Data = []byte(
			manifesttest.YAML(chartcommon.Values{"enabled": true, "marker": "edited-default"}),
		)
	}
	updated := acquireChartFS(t, cachetest.New(t, t.TempDir(), cache.New), chartFixtureFS((*testCaseInput.hr), files))
	nextStore := store.New()
	nextStore.AddObject(&manifest.OCIRepository{Name: "podinfo", Namespace: "apps"})
	nextStore.SetArtifact((*testCaseInput.hr).ChartSource(), &store.SourceArtifact{
		Kind: manifest.KindOCIRepository, FS: updated, Digest: digest, Revision: "6.15.0@" + digest,
	})
	next := NewClient((*testCaseInput.owner), nil)
	nextSources := NewSources(nextStore, nil)
	nextKey := (*testCaseInput.keyFor)(t, next, nextSources)

	assert.FatalIf(
		t,
		nextKey.Content == testCaseInput.key.Content,
		"%s",
		"edited child reused the original completed-output key",
	)

	_, _, _, err := (*testCaseInput.owner).Blob(t.Context(), nextKey, &cache.Policy{MaxAge: cache.Forever}, nil)

	assert.FatalIf(
		t,
		!errors.Is(err, errdef.ErrNotFound),
		"edited child lookup: got %v, want not found",
		err,
	)

	out, receipt10, err := testutil.RenderMaps(
		next.Template(t.Context(), (*testCaseInput.hr), nil, RenderOptions{Options: Options{}, Sources: nextSources}),
	)
	if err == nil {
		{
			recordErr := next.cache.RecordRender(
				t.Context(),
				cache.RenderAcceptance{
					Owner:   (*testCaseInput.hr).Named(),
					Receipt: receipt10,
					Records: emptyRenderInventory,
					Sources: []manifest.SourceEvidence{},
				},
			)
			assert.NoError(t, recordErr)
		}
	}

	assert.NoError(t, err)

	assert.FatalIf(
		t,
		reflect.DeepEqual(out, (*testCaseInput.cold)) || hasRenderField(out, "witness", "persisted-subchart-hit") ||
			!hasRenderField(out, "edited-template", "original") &&
				!hasRenderField(
					out,
					"marker",
					"edited-default",
				),
		"%s",
		"edited child reused stale output or omitted its new content",
	)

	wantStored, wantOriginal := out, *testCaseInput.marked
	if !persistent {
		wantStored, wantOriginal = nil, nil
	}
	assert.Diff(t, (*testCaseInput.readBlob)(t, (*testCaseInput.owner), nextKey), wantStored)
	assert.Diff(t, (*testCaseInput.readBlob)(t, (*testCaseInput.owner), (*testCaseInput.key)), wantOriginal)
	t.Log(
		"reacquired child content invalidated the key and rendered fresh documents with fixed parent/release/OCI identity",
	)
}
