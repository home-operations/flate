package helm

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	yaml3 "go.yaml.in/yaml/v3"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1 "k8s.io/api/core/v1"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/cli-runtime/pkg/resource"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestTemplate_EmittedLists(t *testing.T) {
	t.Parallel()
	nestedItems := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "AllowList", Name: "acl"},
		),
	}
	nestedItems.Object["spec"] = map[string]any{"items": []any{"scalar"}}
	scalarItems := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "AllowList", Name: "acl"},
		),
	}
	scalarItems.Object["items"] = []any{"scalar"}
	customList := &unstructured.Unstructured{
		Object: manifesttest.Document(
			&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Bundle", Name: "bundle"},
		),
	}
	customList.Object["items"] = []any{manifesttest.Document(manifesttest.ConfigMap("", "child", nil))}
	scalarEntry := &unstructured.Unstructured{Object: manifesttest.Document(&corev1.ConfigMapList{})}
	scalarEntry.Object["items"] = []any{"scalar"}
	objectItems := &unstructured.Unstructured{Object: manifesttest.Document(&corev1.ConfigMapList{})}
	objectItems.Object["items"] = map[string]any{"metadata": map[string]any{"name": "bad"}}
	stringItems := &unstructured.Unstructured{Object: manifesttest.Document(&corev1.ConfigMapList{})}
	stringItems.Object["items"] = "scalar"
	nullEntry := &unstructured.Unstructured{Object: manifesttest.Document(&corev1.ConfigMapList{})}
	nullEntry.Object["items"] = []any{nil}
	for _, tc := range []struct {
		name, input string
		wantError   bool
	}{
		{"generic", manifesttest.YAML(manifesttest.List(manifesttest.ConfigMap("", "a", nil), &corev1.Secret{Name: "b"})), false},
		{"typed both absent", manifesttest.YAML(&corev1.ConfigMapList{Items: []corev1.ConfigMap{{Name: "bare"}}}), false},
		{"typed secret", manifesttest.YAML(&corev1.SecretList{Items: []corev1.Secret{{Name: "secret"}}}), false},
		{"missing kind", manifesttest.YAML(&corev1.ConfigMapList{Items: []corev1.ConfigMap{{APIVersion: "v1", Name: "partial"}}}), true},
		{"missing version", manifesttest.YAML(&corev1.ConfigMapList{Items: []corev1.ConfigMap{{Kind: "ConfigMap", Name: "partial"}}}), true},
		{"nested", manifesttest.YAML(manifesttest.List(manifesttest.List(manifesttest.ConfigMap("", "nested", nil)), manifesttest.ConfigMap("", "sibling", nil))), true},
		{"empty", manifesttest.YAML(&corev1.ConfigMapList{Items: []corev1.ConfigMap{}}), false},
		{"null items", manifesttest.YAML(&corev1.ConfigMapList{Items: nil}), false},
		{"null member", manifesttest.YAML(nullEntry), false},
		{"scalar member", manifesttest.YAML(scalarEntry), true},
		{"object items", manifesttest.YAML(objectItems), true},
		{"scalar items", manifesttest.YAML(stringItems), true},
		{"custom kind", manifesttest.YAML(customList), false},
		{"scalar AllowList", manifesttest.YAML(scalarItems), true},
		{"ordinary AllowList", manifesttest.YAML(nestedItems), false},
		{"constructed scalars", scalarList(t), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTemplateEmittedListsCase(t, &tc)
		},
		)
	}
}

func TestNormalizeLists_OwnershipAndOrder(t *testing.T) {
	t.Parallel()
	input := []byte(
		manifesttest.Manifests(
			manifesttest.ConfigMap("", "before", nil),
			&corev1.ConfigMapList{Items: []corev1.ConfigMap{}},
			&corev1.ConfigMapList{
				Items: []corev1.ConfigMap{{Name: "expanded", Data: map[string]string{"key": "value"}}},
			},
			manifesttest.ConfigMap("", "after", nil),
		),
	)
	docs, err := manifest.DecodeDocs(bytes.NewReader(input), manifest.RequiredDocuments)
	assert.NoError(t, err)
	snapshot, err := manifest.EncodeRender(docs)
	assert.NoError(t, err)
	out := normalizeLists(docs)
	names := make([]string, 0, len(out))
	for _, doc := range out {
		metadata := manifest.DocMetadata(doc.Document)
		name := metadata.Name
		names = append(names, name)
	}
	assert.Diff(t, names, []string{"before", "expanded", "after"})
	ordinals := make([]int, len(out))
	for i, doc := range out {
		ordinals[i] = doc.Ordinal
	}
	assert.Diff(t, ordinals, []int{0, 2, 3})
	cached, err := manifest.DecodeRender(snapshot)
	assert.NoError(t, err)
	replayed := normalizeLists(cached)
	assert.Diff(t, replayed, out)

	out[1].Document["data"].(map[string]any)["key"] = "changed"
	unchanged, err := manifest.EncodeRender(docs)
	assert.NoError(t, err)
	assert.Diff(t, unchanged, snapshot)
	out[0].Document["retained"] = true
	assert.Equal(t, docs[0].Document["retained"], any(true))
	out[2].Document["retained"] = true
	assert.Equal(t, docs[3].Document["retained"], any(true))
}

//nolint:paralleltest // testing.AllocsPerRun changes process-global state.
func TestNormalizeLists_NoItems(t *testing.T) {
	docs := testutil.DocumentOccurrences(
		[]map[string]any{{"kind": "AllowList", "spec": map[string]any{"items": []any{"value"}}}, {"kind": "ConfigMap"}},
	)
	out := normalizeLists(docs)
	assert.Equal(t, &out[0] == &docs[0], true)
	allocations := testing.AllocsPerRun(100, func() {
		out = normalizeLists(docs)
	})
	assert.Equal(t, allocations, float64(0))
}

func TestTemplate_PostRenderedLists(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		dir,
		"mychart/templates/list.yaml",
		manifesttest.YAML(
			manifesttest.List(
				manifesttest.List(manifesttest.ConfigMap("", "nested", nil)),
				manifesttest.ConfigMap("", "sibling", nil),
			),
		),
	)
	hr := newHR()
	hr.PostRenderers = []helmv2.PostRenderer{{Kustomize: &helmv2.Kustomize{}}}
	out, _, err := NewClient(
		cachetest.New(
			t,
			"",
			sourcecache.New,
		),
		nil,
	).Template(t.Context(), hr, nil, RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)})
	assert.NoError(t, err)
	names := make([]string, 0, len(out))
	for _, doc := range out {
		metadata2 := manifest.DocMetadata(doc.Document)
		name := metadata2.Name
		names = append(names, name)
	}
	assert.Diff(t, names, []string{"nested", "sibling"})
}

func TestNormalizeLists_RetainsFailedOutcome(t *testing.T) {
	t.Parallel()
	docs, err := manifest.DecodeDocs(
		strings.NewReader(
			manifesttest.Manifests(
				manifesttest.ConfigMap("", "ordinary", nil),
				&corev1.ConfigMapList{
					Items: []corev1.ConfigMap{
						{APIVersion: "v1", Kind: "ConfigMap", Name: "valid"},
						{APIVersion: "v1", Name: "invalid"},
					},
				},
			),
		),
		manifest.RequiredDocuments,
	)
	assert.NoError(t, err)
	before, err := manifest.EncodeRender(docs)
	assert.NoError(t, err)
	out := normalizeLists(docs)
	failure := manifest.DocumentFailure(out)
	assert.FatalIf(t, len(out) != 2 || out[0].Err != nil || out[1].Ordinal != 1 || out[1].Document == nil ||
		!errors.Is(failure, manifest.ErrInput) ||
		!errors.Is(failure, manifest.ErrFlux), "invalid stream lost its outcome: %#v, %v", out, failure)
	after, err := manifest.EncodeRender(docs)
	assert.NoError(t, err)
	assert.Diff(t, after, before)
}

func TestTemplate_RetainsFailedStream(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	testutil.WriteFile(t, root, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(
		t,
		root,
		"mychart/templates/output.yaml",
		"null\n---\n"+strings.Replace(
			manifesttest.Manifests(
				manifesttest.ConfigMap("", "invalid", map[string]string{"key": "duplicate"}),
				manifesttest.ConfigMap("", "sibling", nil),
			),
			"key: duplicate",
			"key: first\n  key: duplicate",
			1,
		),
	)
	client := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	input := RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", root)}
	var diagnostic string
	for _, phase := range []string{"cold", "repeat"} {
		docs, receipt, err := client.Template(t.Context(), newHR(), nil, input)
		assert.NoError(t, err)
		assert.FatalIf(t, len(docs) != 2 || docs[0].Ordinal != 0 || docs[0].Err == nil || docs[0].Document != nil ||
			docs[1].Ordinal != 1 ||
			manifest.DocIdentity(docs[1].Document).Name != "sibling" ||
			receipt != nil, "%s lost outcomes or cached subset: %+v, %v", phase, docs, receipt)
		if diagnostic == "" {
			diagnostic = manifest.DocumentFailure(docs).Error()
		}
		assert.Equal(t, manifest.DocumentFailure(docs).Error(), diagnostic)
	}
}

func testTemplateEmittedListsCase(t *testing.T, testCaseInput *struct {
	name      string
	input     string
	wantError bool
},
) {
	t.Helper()

	infos, oracleErr := resource.NewLocalBuilder().
		ContinueOnError().
		Unstructured().
		Flatten().
		Stream(strings.NewReader(testCaseInput.input), "").
		Do().
		Infos()
	assert.FatalIf(
		t,
		(oracleErr != nil) != testCaseInput.wantError,
		"upstream error = %v, wantError = %t",
		oracleErr,
		testCaseInput.wantError,
	)
	want := make([]map[string]any, 0, len(infos))
	for _, info := range infos {
		want = append(want, info.Object.(*unstructured.Unstructured).Object)
	}
	if testCaseInput.name == "ordinary AllowList" {
		var err error
		want, err = testutil.SplitDocs([]byte(testCaseInput.input))
		assert.NoError(t, err)
	}
	dir := t.TempDir()
	testutil.WriteFile(t, dir, "mychart/Chart.yaml", manifesttest.ChartMetadata("mychart", "0.1.0"))
	testutil.WriteFile(t, dir, "mychart/templates/list.yaml", testCaseInput.input)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)
	docs, _, err := testutil.RenderMaps(
		cli.Template(
			t.Context(),
			newHR(),
			nil,
			RenderOptions{Sources: localChartResolver(t, "chart-repo", "flux-system", dir)},
		),
	)
	if oracleErr != nil {
		assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux) ||
			!strings.Contains(
				err.Error(),
				oracleErr.Error(),
			), "Template error = %v, want upstream: %v", err, oracleErr)
		assert.FatalIf(t, docs != nil, "failed producer returned partial output: %#v", docs)
		return
	}
	assert.NoError(t, err)
	assert.Diff(t, docs, want)
}

func scalarList(t *testing.T) string {
	t.Helper()
	item := manifesttest.Document(
		&metav1.PartialObjectMetadata{APIVersion: "example.test/v1", Kind: "Example", Name: "nested-keys"},
	)
	// A boolean mapping key cannot pass through the JSON representation of a RawExtension.
	item["spec"] = map[string]any{
		"mapping": map[bool]string{
			true: "value",
		},
		"string": "yes",
		"date":   "2001-01-01",
		"number": int64(9007199254740993),
	}
	list := manifesttest.Document(&corev1.List{})
	list["items"] = []any{item}
	data, err := yaml3.Marshal(list)
	assert.NoError(t, err)
	return string(data)
}
