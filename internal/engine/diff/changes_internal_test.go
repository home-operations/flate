package diff

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func cmDoc(parentValue *Parent, id manifest.NamedResource, dataVal, chart string) Doc {
	config := manifesttest.ConfigMap(id.Namespace, id.Name, map[string]string{"k": dataVal})
	if chart != "" {
		config.Labels = map[string]string{"helm.sh/chart": chart}
	}
	return Doc{Parent: *parentValue, Manifest: manifesttest.Document(config)}
}

func jsonChanges(t *testing.T, left, right []Doc, optsValue *Options) []fixtureChange {
	t.Helper()
	opts := *optsValue
	opts.Format = FormatJSON
	out, _, err := renderDocuments(left, right, new(opts))
	assert.NoError(t, err)
	var report struct {
		Changes []fixtureChange `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(out, &report))
	return report.Changes
}

func TestPreparedChanges_Classification(t *testing.T) {
	t.Parallel()
	p := Parent{NamedResource: testutil.KustomizationID("flux-system", "apps")}
	left := []Doc{
		cmDoc(new(p), manifest.NamedResource{Name: "keep", Namespace: "ns"}, "same", ""),
		cmDoc(new(p), manifest.NamedResource{Name: "edit", Namespace: "ns"}, "old", ""),
		cmDoc(new(p), manifest.NamedResource{Name: "gone", Namespace: "ns"}, "x", "gone-1"),
	}
	right := []Doc{
		cmDoc(new(p), manifest.NamedResource{Name: "keep", Namespace: "ns"}, "same", ""),
		cmDoc(new(p), manifest.NamedResource{Name: "edit", Namespace: "ns"}, "new", ""),
		cmDoc(new(p), manifest.NamedResource{Name: "fresh", Namespace: "ns"}, "y", "fresh-2"),
	}
	opts := Options{StripAttrs: DefaultStripAttrs, Normalize: func(m map[string]any) {
		m["apiVersion"] = "v2"
		meta := m["metadata"].(map[string]any)
		meta["name"] = meta["name"].(string) + "-normalized"
		meta["namespace"] = "normalized-ns"
	}}
	changes := publicChanges(prepareFixtureDocs(left, right, new(opts)))
	assert.Diff(t, jsonChanges(t, left, right, new(opts)), changes)
	got := map[string]ChangeStatus{}
	for _, c := range changes {
		got[c.Name] = c.Status
		present := c.New
		if c.Status == StatusRemoved {
			present = c.Old
			assert.Equal(t, c.New == nil, true)
			assert.Equal(t, c.NewChart, "")
			assert.Equal(t, c.OldChart, "gone-1")
		}
		if c.Status == ChangeStatus("added") {
			assert.Equal(t, c.Old == nil, true)
			assert.Equal(t, c.OldChart, "")
			assert.Equal(t, c.NewChart, "fresh-2")
		}
		metadata := manifest.DocMetadata(present)
		name, ns := metadata.Name, metadata.Namespace
		assert.Equal(t, c.Name, name)
		assert.Equal(t, c.Namespace, ns)
		assert.Equal(t, c.Kind, manifest.DocKind(present))
		assert.Equal(t, c.APIVersion, "v2")
		assert.Equal(t, c.APIVersion, manifest.DocAPIVersion(present))
	}
	assert.Diff(
		t,
		got,
		map[string]ChangeStatus{
			"edit-normalized":  ChangeStatus("changed"),
			"gone-normalized":  StatusRemoved,
			"fresh-normalized": ChangeStatus("added"),
		},
	)
}

func TestRenderJSON_ReportedFields(t *testing.T) {
	t.Parallel()
	change := Change{Parent: Parent{Path: "."}, Status: ChangeStatus("changed")}
	note := Suppression{Side: sideCurrent, Count: 1}
	comparison := Comparison{
		format: FormatJSON,
		output: []preparedGroup{{changes: []Change{change}}},
		Groups: []GroupResult{{Suppressed: []Suppression{note}}},
	}
	var body bytes.Buffer
	assert.NoError(t, comparison.Write(&body, nil))
	var result map[string][]map[string]any
	assert.NoError(t, json.Unmarshal(body.Bytes(), &result))
	assert.Equal(t, len(result["changes"]), 1)
	assert.Equal(t, len(result["suppressed"]), 1)
	assert.Diff(t, slices.Sorted(maps.Keys(result["changes"][0])),
		[]string{"apiVersion", "kind", "name", "namespace", "new", "newChart", "old", "oldChart", "parent", "status"})
	assert.Diff(t, result["changes"][0]["parent"], any(map[string]any{"kind": "", "name": "", "path": "."}))
	assert.Diff(t, slices.Sorted(maps.Keys(result["suppressed"][0])), []string{"count", "parent", "reason", "side"})
}

func TestRenderJSON_SubjectSides(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		original, current bool
	}{
		{name: "both", original: true, current: true},
		{name: "missing original", current: true},
		{name: "missing current", original: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testRenderJSONSubjectSidesCase(t, &tc)
		},
		)
	}
}

func TestPreparedChanges_ReturnedManifestsIndependent(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name                    string
		status                  ChangeStatus
		opts                    Options
		leftBinary, rightBinary bool
		generated               bool
	}{
		{name: "changed", status: ChangeStatus("changed"), opts: Options{}},
		{name: "generated", status: ChangeStatus("changed"), generated: true},
		{name: "generated binary", status: ChangeStatus("changed"), generated: true, leftBinary: true, rightBinary: true},
		{name: "generated normalized", status: ChangeStatus("changed"), generated: true, opts: Options{Normalize: func(m map[string]any) { m["data"].(map[string]any)["normalized"] = "yes" }}},
		{name: "added", status: ChangeStatus("added"), opts: Options{}},
		{name: "removed", status: StatusRemoved, opts: Options{}},
		{name: "normalized options", status: ChangeStatus("changed"), opts: Options{Normalize: func(m map[string]any) {
			m["data"].(map[string]any)["normalized"] = "yes"
		}}},
		{name: "left binaryData", status: ChangeStatus("changed"), opts: Options{}, leftBinary: true},
		{name: "right binaryData", status: ChangeStatus("changed"), opts: Options{}, rightBinary: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testPreparedChangesReturnedManifestsIndependentCase(t, &tt)
		},
		)
	}
}

func TestPreparedChanges_StripDropsNoiseOnlyChange(t *testing.T) {
	t.Parallel()
	p := Parent{NamedResource: testutil.HelmReleaseID("ns", "app")}
	left := []Doc{cmDoc(new(p), manifest.NamedResource{Name: "x", Namespace: "ns"}, "same", "app-1.0.0")}
	right := []Doc{cmDoc(new(p), manifest.NamedResource{Name: "x", Namespace: "ns"}, "same", "app-2.0.0")}
	opts := Options{StripAttrs: DefaultStripAttrs}
	comparison := prepareFixtureDocs(left, right, new(opts))
	changes, warnings := publicChanges(comparison), comparison.Warnings
	assert.Equal(t, len(changes), 0)
	assert.Equal(t, len(warnings), 0)
	assert.Equal(t, len(jsonChanges(t, left, right, new(opts))), 0)
}

func TestPreparedChanges_CapturesChartBeforeStrip(t *testing.T) {
	t.Parallel()
	for _, replacement := range []string{"", "replacement-3"} {
		t.Run("replacement="+replacement, func(t *testing.T) {
			t.Parallel()
			p := Parent{NamedResource: testutil.HelmReleaseID("ns", "app")}
			left := []Doc{cmDoc(new(p), manifest.NamedResource{Name: "old", Namespace: "ns"}, "old", "app-1.0.0")}
			right := []Doc{cmDoc(new(p), manifest.NamedResource{Name: "new", Namespace: "ns"}, "new", "app-2.0.0")}
			opts := Options{StripAttrs: DefaultStripAttrs, Normalize: func(m map[string]any) {
				meta := m["metadata"].(map[string]any)
				meta["name"] = "normalized"
				if replacement != "" {
					meta["labels"] = map[string]any{helmChartLabel: replacement}
				}
			}}
			got := publicChanges(prepareFixtureDocs(left, right, new(opts)))
			assert.FatalIf(t, len(got) != 1, "want 1 change, got %d: %+v", len(got), got)
			assert.Diff(t, jsonChanges(t, left, right, new(opts)), got)
			c := got[0]
			assert.Equal(t, c.Status, ChangeStatus("changed"))
			assert.Equal(t, c.Name, "normalized")
			assert.Equal(t, c.OldChart, "app-1.0.0")
			assert.Equal(t, c.NewChart, "app-2.0.0")
			for _, body := range []map[string]any{c.Old, c.New} {
				assert.Equal(t, body["metadata"].(map[string]any)["name"].(string), "normalized")
				meta, _ := body["metadata"].(map[string]any)
				labels, _ := meta["labels"].(map[string]any)
				label, _ := labels["helm.sh/chart"].(string)
				assert.Equal(t, label, replacement)
			}
			assert.Equal(t, c.Old["data"].(map[string]any)["k"].(string), "old")
			assert.Equal(t, c.New["data"].(map[string]any)["k"].(string), "new")
		})
	}
}

// TestPreparedChanges_NormalizeHookSuppressesChange is the konflate use case: a
// render-random Secret value reads as a change by default, but a redaction
// hook constant-izes it so it no longer does.
func TestPreparedChanges_NormalizeHookSuppressesChange(t *testing.T) {
	t.Parallel()
	p := Parent{NamedResource: testutil.KustomizationID("ns", "apps")}
	secret := func(val string) Doc {
		token, err := base64.StdEncoding.DecodeString(val)
		assert.NoError(t, err)
		return Doc{
			Parent: p,
			Manifest: manifesttest.Document(
				&corev1.Secret{Name: "s", Namespace: "ns", Data: map[string][]byte{"token": token}},
			),
		}
	}
	left := []Doc{secret("AAAA")}
	right := []Doc{secret("BBBB")}

	{
		got := publicChanges(prepareFixtureDocs(left, right, new(Options{})))
		assert.FatalIf(t, len(got) != 1, "without redaction the value change must show; got %d", len(got))
	}
	redact := func(m map[string]any) {
		if m["kind"] != "Secret" {
			return
		}
		if d, ok := m["data"].(map[string]any); ok {
			for k := range d {
				d[k] = "<redacted>"
			}
		}
	}
	{
		got := publicChanges(prepareFixtureDocs(left, right, new(Options{Normalize: redact})))
		assert.FatalIf(t, len(got) != 0, "redaction hook should suppress the render-random change; got %+v", got)
	}
}

func TestPreparedChanges_Sorted(t *testing.T) {
	t.Parallel()
	pa := Parent{NamedResource: testutil.KustomizationID("ns", "a")}
	pb := Parent{NamedResource: testutil.KustomizationID("ns", "b")}
	left := make([]Doc, 0, 3)
	left = append(left,
		cmDoc(new(pb), manifest.NamedResource{Name: "z", Namespace: "ns"}, "1", ""),
		cmDoc(new(pa), manifest.NamedResource{Name: "y", Namespace: "ns"}, "1", ""),
	)
	right := []Doc{
		cmDoc(new(pb), manifest.NamedResource{Name: "z", Namespace: "ns"}, "2", ""),
		cmDoc(new(pa), manifest.NamedResource{Name: "y", Namespace: "ns"}, "2", ""),
	}
	foreign := cmDoc(new(pa), manifest.NamedResource{Name: "y", Namespace: "ns"}, "3", "")
	foreign.Manifest["apiVersion"] = "example.test/v1"
	left = append(left, foreign)
	opts := Options{Normalize: func(m map[string]any) {
		meta := m["metadata"].(map[string]any)
		meta["name"] = meta["name"].(string) + "-normalized"
	}}
	got := publicChanges(prepareFixtureDocs(left, right, new(opts)))
	again := publicChanges(prepareFixtureDocs(left, right, new(opts)))
	assert.Diff(t, again, got)
	opts.Format = FormatJSON
	first, _, err := renderDocuments(left, right, new(opts))
	assert.NoError(t, err)
	second, _, err := renderDocuments(left, right, new(opts))
	assert.NoError(t, err)
	assert.Equal(t, string(second), string(first))
	assert.FatalIf(t, len(got) != 3 || got[0].Parent != pa || got[1].Parent != pa || got[2].Parent != pb ||
		got[0].APIVersion != "v1" || got[1].APIVersion != "example.test/v1", "changes not sorted by canonical parent and resource identity: %+v", got)
}

func TestPreparedChanges_DuplicateDocumentsLastWins(t *testing.T) {
	t.Parallel()
	p := Parent{NamedResource: testutil.KustomizationID("ns", "apps")}
	left := []Doc{
		cmDoc(new(p), manifest.NamedResource{Name: "first-left", Namespace: "ns"}, "shadowed", "shadowed-1"),
		cmDoc(new(p), manifest.NamedResource{Name: "last-left", Namespace: "ns"}, "retained", "retained-1"),
	}
	for _, tt := range []struct {
		name string
		last string
		want int
	}{
		{name: "shadowed change", last: "retained", want: 0},
		{name: "retained change", last: "changed", want: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			right := []Doc{
				cmDoc(new(p), manifest.NamedResource{Name: "first-right", Namespace: "ns"},
					"changed-shadowed",
					"shadowed-2",
				),
				cmDoc(new(p), manifest.NamedResource{Name: "last-right", Namespace: "ns"}, tt.last, "retained-2"),
			}
			calls := map[string]int{}
			opts := Options{StripAttrs: DefaultStripAttrs, Normalize: func(m map[string]any) {
				meta := m["metadata"].(map[string]any)
				calls[meta["name"].(string)]++
				meta["name"] = "normalized"
			}}
			comparison := prepareFixtureDocs(left, right, new(opts))
			got, warnings := publicChanges(comparison), comparison.Warnings
			assert.Equal(t, len(warnings), 2)
			for _, warning := range warnings {
				assert.Equal(t, warning.Category, manifest.WarnDuplicateDocument)
			}
			wantCalls := map[string]int{"first-left": 1, "last-left": 1, "first-right": 1, "last-right": 1}
			assert.Diff(t, calls, wantCalls)
			calls = map[string]int{}
			assert.Diff(t, jsonChanges(t, left, right, new(opts)), got)
			assert.Diff(t, calls, wantCalls)
			calls = map[string]int{}
			result := prepareFixtureDocs(left, right, &opts)
			lines := prepareLines(result)
			assert.Equal(t, len(lines), tt.want)
			assert.Diff(t, calls, wantCalls)
			assert.FatalIf(t, len(got) != tt.want, "expected %d changes, got %+v", tt.want, got)
			if tt.want > 0 {
				c := got[0]
				assert.Equal(t, c.Status, ChangeStatus("changed"))
				assert.Equal(t, c.Name, "normalized")
				assert.Equal(t, c.Old["data"].(map[string]any)["k"].(string), "retained")
				assert.Equal(t, c.New["data"].(map[string]any)["k"].(string), tt.last)
				assert.Equal(t, c.OldChart, "retained-1")
				assert.Equal(t, c.NewChart, "retained-2")
			}
		})
	}
}

func testRenderJSONSubjectSidesCase(t *testing.T, testCaseInput *struct {
	name     string
	original bool
	current  bool
},
) {
	t.Helper()

	parent := Parent{NamedResource: testutil.KustomizationID("apps", "paired"), Path: "raw/path"}
	original := Parent{NamedResource: testutil.KustomizationID("apps", "original"), Path: "original/path"}
	current := Parent{NamedResource: testutil.KustomizationID("apps", "current"), Path: "current/path"}
	var subjects [2]map[manifest.NamedResource]manifest.DiagnosticIdentity
	if testCaseInput.original {
		subjects[0] = map[manifest.NamedResource]manifest.DiagnosticIdentity{
			parent.NamedResource: {
				ID:       parent.NamedResource,
				Resource: original.NamedResource,
				Path:     original.Path,
			},
		}
	} else {
		original = parent
	}
	if testCaseInput.current {
		subjects[1] = map[manifest.NamedResource]manifest.DiagnosticIdentity{
			parent.NamedResource: {
				ID:       parent.NamedResource,
				Resource: current.NamedResource,
				Path:     current.Path,
			},
		}
	} else {
		current = parent
	}
	left := []Doc{
		cmDoc(new(parent), manifest.NamedResource{Name: "removed"}, "before", ""),
		cmDoc(new(parent), manifest.NamedResource{Name: "changed"}, "before", ""),
	}
	right := []Doc{
		cmDoc(new(parent), manifest.NamedResource{Name: "added"}, "after", ""),
		cmDoc(new(parent), manifest.NamedResource{Name: "changed"}, "after", ""),
	}
	changes := jsonChanges(t, left, right, new(Options{subjects: subjects}))
	assert.Equal(t, len(changes), 3)
	for changeIndex := range changes {
		change := changes[changeIndex]
		want := current
		status := ChangeStatus("changed")
		switch change.Name {
		case "removed":
			want, status = original, StatusRemoved
		case "added":
			status = ChangeStatus("added")
		case "changed":
		default:
			t.Fatalf("unexpected change: %+v", change)
		}
		assert.Equal(t, change.Status, status)
		assert.Equal(t, change.Parent, want)
	}
}

func testPreparedChangesReturnedManifestsIndependentCase(
	t *testing.T,
	testCaseInput *struct {
		name        string
		status      ChangeStatus
		opts        Options
		leftBinary  bool
		rightBinary bool
		generated   bool
	},
) {
	t.Helper()

	p := Parent{NamedResource: testutil.KustomizationID("ns", "apps")}
	doc := func(name, value string, binary bool) Doc {
		config := manifesttest.ConfigMap("ns", name, map[string]string{"k": value})
		config.OwnerReferences = []metav1.OwnerReference{
			{APIVersion: corev1.SchemeGroupVersion.String(), Kind: manifest.KindConfigMap, Name: "first", UID: "first"},
			{
				APIVersion: corev1.SchemeGroupVersion.String(),
				Kind:       manifest.KindConfigMap,
				Name:       "second",
				UID:        "second",
			},
		}
		d := Doc{Parent: p, Manifest: manifesttest.Document(config)}
		if binary {
			d.Manifest["binaryData"] = map[string]any{}
		}
		if testCaseInput.generated && name != "keep" {
			d = withGeneratorHash(t, new(d))
		}
		return d
	}
	inputs := func() ([]Doc, []Doc) {
		left := []Doc{doc("keep", "same", false)}
		right := []Doc{doc("keep", "same", false)}
		if testCaseInput.status != ChangeStatus("added") {
			left = append(left, doc("edit", "old", testCaseInput.leftBinary))
		}
		if testCaseInput.status != StatusRemoved {
			right = append(right, doc("edit", "new", testCaseInput.rightBinary))
		}
		return left, right
	}
	left, right := inputs()
	wantLeft, wantRight := inputs()
	want := []fixtureChange{{
		Parent: p, APIVersion: corev1.SchemeGroupVersion.String(), Kind: "ConfigMap",
		Namespace: "ns", Name: "edit", Status: testCaseInput.status,
	}}
	if testCaseInput.generated {
		want[0].Name = manifest.DocIdentity(right[1].Manifest).Name
	}
	if testCaseInput.status != ChangeStatus("added") {
		want[0].Old = doc("edit", "old", testCaseInput.leftBinary).Manifest
	}
	if testCaseInput.status != StatusRemoved {
		want[0].New = doc("edit", "new", testCaseInput.rightBinary).Manifest
	}
	if testCaseInput.opts.Normalize != nil {
		want[0].Old["data"].(map[string]any)["normalized"] = "yes"
		want[0].New["data"].(map[string]any)["normalized"] = "yes"
	}
	got := publicChanges(prepareFixtureDocs(left, right, new(testCaseInput.opts)))
	assert.Diff(t, got, want)
	assert.FatalIf(t, len(got) != 1, "want one change with unchanged resource omitted, got %d", len(got))
	assert.Equal(t, got[0].Old == nil, testCaseInput.status == ChangeStatus("added"))
	assert.Equal(t, got[0].New == nil, testCaseInput.status == StatusRemoved)
	for _, body := range []map[string]any{got[0].Old, got[0].New} {
		if body == nil {
			continue
		}
		body["data"].(map[string]any)["k"] = "mutated"
		refs := body["metadata"].(map[string]any)["ownerReferences"].([]any)
		refs[0].(map[string]any)["name"] = "mutated-owner"
		refs[1] = map[string]any{"name": "replaced-owner"}
	}
	assert.Diff(t, left, wantLeft)
	assert.Diff(t, right, wantRight)
	again := publicChanges(prepareFixtureDocs(left, right, new(testCaseInput.opts)))
	assert.Diff(t, again, want)
}
