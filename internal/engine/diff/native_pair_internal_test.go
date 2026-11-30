package diff

import (
	"cmp"
	"encoding/json"
	"errors"
	"html"
	"regexp"
	"strings"
	"testing"

	"github.com/homeport/dyff/pkg/dyff"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestComparison_IdentityMatching(t *testing.T) {
	t.Parallel()
	left, right := ncm("hello", "greeting", "same"), ncm("hello", "greeting", "same")
	left.Parent = Parent{NamedResource: testutil.HelmReleaseID("apps", "a")}
	right.Parent = Parent{NamedResource: testutil.HelmReleaseID("apps", "b")}
	left.Manifest["metadata"].(map[string]any)["labels"] = map[string]any{"helm.toolkit.fluxcd.io/name": "a"}
	right.Manifest["metadata"].(map[string]any)["labels"] = map[string]any{"helm.toolkit.fluxcd.io/name": "b"}
	for _, format := range []Format{FormatHuman, FormatGitHub, FormatBrief, FormatGitLab, FormatGitea, FormatDiff, FormatHTML, FormatJSON, ""} {
		t.Run(cmp.Or(string(format), "default"), func(t *testing.T) {
			t.Parallel()
			testComparisonIdentityMatchingCase(
				t,
				&testComparisonIdentityMatchingCaseInputs{left: &left, right: &right, format: &format},
			)
		},
		)
	}

	t.Run("shared native label", func(t *testing.T) {
		t.Parallel()
		testComparisonIdentityMatchingSharedNativeLabel(
			t,
			&testComparisonIdentityMatchingSharedNativeLabelInputs{left: &left, right: &right},
		)
	},
	)
}

func TestComparison_NativePresentation(t *testing.T) {
	t.Parallel()
	left := []Doc{
		ncm("b-removed", "greeting", "gone"),
		ncm("z-modified", "greeting", "old"),
		ncm("middle-unchanged", "greeting", "same"),
		ncm("a-modified", "greeting", "before"),
	}
	right := []Doc{
		ncm("y-added", "greeting", "born"),
		ncm("a-modified", "greeting", "after"),
		left[2],
		ncm("z-modified", "greeting", "new"),
	}
	const github = `
@@ data.greeting @@
# v1/ConfigMap/apps/z-modified
! ± value change
- old
+ new

@@ data.greeting @@
# v1/ConfigMap/apps/a-modified
! ± value change
- before
+ after

@@ (root level) @@
# v1/ConfigMap/apps/b-removed
! - one document removed:
- apiVersion: v1
- kind: ConfigMap
- metadata:
-   name: b-removed
-   namespace: apps
- data:
-   greeting: gone

@@ (root level) @@
# v1/ConfigMap/apps/y-added
! + one document added:
+ apiVersion: v1
+ kind: ConfigMap
+ metadata:
+   name: y-added
+   namespace: apps
+ data:
+   greeting: born

`
	note := Suppression{
		Parent: Parent{NamedResource: testutil.HelmReleaseID("apps", "owner")},
		Side:   sideCurrent,
		Count:  1,
		Reason: "not ready",
	}
	for _, tc := range []struct {
		format Format
		want   string
	}{
		{FormatGitHub, github},
		{FormatBrief, "four changes detected between from, four documents and to, four documents\n\n"},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			t.Parallel()
			opts := Options{Format: tc.format, Suppressed: []Suppression{note}}
			first := renderDiff(t, left, right, new(opts))
			assert.Equal(t, first, tc.want)
			assert.Equal(t, renderDiff(t, left, right, new(opts)), first)
		})
	}
}

func TestComparison_NativeCanonicalEdges(t *testing.T) {
	t.Parallel()
	t.Run(
		"namespace presence",
		func(t *testing.T) { t.Parallel(); testComparisonNativeCanonicalEdgesNamespacePresence(t) },
	)
	t.Run(
		"same group version",
		func(t *testing.T) { t.Parallel(); testComparisonNativeCanonicalEdgesSameGroupVersion(t) },
	)
	t.Run(
		"incomplete normalized identity",
		func(t *testing.T) { t.Parallel(); testComparisonNativeCanonicalEdgesIncompleteNormalizedIdentity(t) },
	)
	t.Run(
		"validation before equality",
		func(t *testing.T) { t.Parallel(); testComparisonNativeCanonicalEdgesValidationBeforeEquality(t) },
	)
	t.Run("empty documents", func(t *testing.T) { t.Parallel(); testComparisonNativeCanonicalEdgesEmptyDocuments(t) })
}

func TestComparison_NativeDuplicateEdges(t *testing.T) {
	t.Parallel()
	for _, side := range []string{"left", "right"} {
		for _, collision := range []bool{false, true} {
			name := side + " duplicate"
			if collision {
				name += " normalized"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				testComparisonNativeDuplicateEdgesCase(
					t,
					&testComparisonNativeDuplicateEdgesCaseInputs{side: &side, collision: &collision},
				)
			},
			)
		}
	}
}

type testComparisonIdentityMatchingCaseInputs struct {
	left   *Doc
	right  *Doc
	format *Format
}

func testComparisonIdentityMatchingCase(
	t *testing.T,
	testCaseInput *testComparisonIdentityMatchingCaseInputs,
) {
	t.Helper()

	out := renderDiff(
		t,
		[]Doc{(*testCaseInput.left)},
		[]Doc{(*testCaseInput.right)}, new(Options{Format: (*testCaseInput.format)}),
	)
	const move = "producer: HelmRelease apps/a -> HelmRelease apps/b"
	switch *testCaseInput.format {
	case FormatJSON:
		changes := jsonChanges(t, []Doc{*testCaseInput.left}, []Doc{*testCaseInput.right}, &Options{})
		assert.FatalIf(t, len(changes) != 1, "changes = %+v", changes)
		change := changes[0]
		assert.Equal(t, change.Parent, testCaseInput.right.Parent)
		assert.Equal(t, change.Status, ChangeStatus("changed"))
		want := ncm("hello", "greeting", "same").Manifest
		assert.Diff(t, change.Old, want)
		assert.Diff(t, change.New, want)
		assert.Diff(t, change.ProducerChange, &producerChange{
			From: &testCaseInput.left.Parent, To: &testCaseInput.right.Parent,
		})
	case FormatHTML:
		assert.Equal(t, strings.Count(html.UnescapeString(out), move), 1)
		for _, want := range []string{"1 changed", "0 added", "0 removed", "status-changed", "ConfigMap", "apps/hello"} {
			assert.ErrorIf(t, !strings.Contains(out, want), "missing %q in %s", want, out)
		}
		assert.Equal(t, strings.Count(out, `<td class="diff-code diff-add">`), 0)
		assert.Equal(t, strings.Count(out, `<td class="diff-code diff-del">`), 0)
	case FormatBrief, FormatHuman, FormatGitHub, FormatGitLab, FormatGitea, FormatDiff, "":
		assert.Equal(t, out, "ConfigMap apps/hello "+move+"\n")
	}
}

type testComparisonIdentityMatchingSharedNativeLabelInputs struct {
	left  *Doc
	right *Doc
}

func testComparisonIdentityMatchingSharedNativeLabel(
	t *testing.T,
	testCaseInput *testComparisonIdentityMatchingSharedNativeLabelInputs,
) {
	t.Helper()

	old, current := ncm("hello", "greeting", "old"), ncm("hello", "greeting", "new")
	old.Parent, current.Parent = testCaseInput.right.Parent, testCaseInput.right.Parent
	out := renderDiff(
		t,
		[]Doc{old, *testCaseInput.left},
		[]Doc{*testCaseInput.left, current}, new(Options{Format: FormatGitHub}),
	)
	assert.FatalIf(t, strings.Count(out, "@@ data.greeting @@") != 1 || !strings.Contains(out, "- old") ||
		!strings.Contains(out, "+ new"), "want only the winning producer's change, got:\n%s", out)
}

func testComparisonNativeCanonicalEdgesNamespacePresence(t *testing.T) {
	t.Helper()

	for _, tc := range []struct {
		name    string
		present bool
		want    string
	}{
		{"absent", false, "v1/ConfigMap/hello"},
		{"empty", true, "v1/ConfigMap//hello"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			left, right := ncm("hello", "greeting", "old"), ncm("hello", "greeting", "new")
			documents := [2]*Doc{&left, &right}
			for _, doc := range documents {
				md := doc.Manifest["metadata"].(map[string]any)
				delete(md, "namespace")
				if tc.present {
					md["namespace"] = ""
				}
			}
			report, err := prepareFixtureDocs([]Doc{left}, []Doc{right}, &Options{}).
				native()
			assert.NoError(t, err)
			assert.Diff(t, report.From.Names, []string{tc.want})
			assert.Diff(t, report.To.Names, []string{tc.want})
			assert.Equal(t, report.Diffs[0].Path.RootDescription(), tc.want)
		})
	}
}

func testComparisonNativeCanonicalEdgesSameGroupVersion(t *testing.T) {
	t.Helper()

	left, right := ncm("hello", "greeting", "same"), ncm("hello", "greeting", "same")
	left.Manifest["apiVersion"], right.Manifest["apiVersion"] = "example.test/v1", "example.test/v2"
	out := renderDiff(t, []Doc{left}, []Doc{right}, new(Options{Format: FormatGitHub}))
	const want = "\n@@ apiVersion @@\n! ± value change\n- example.test/v1\n+ example.test/v2\n\n"
	assert.Equal(t, out, want)
	changes := jsonChanges(t, []Doc{left}, []Doc{right}, new(Options{}))
	assert.FatalIf(t, len(changes) != 1 || changes[0].Status != ChangeStatus("changed"), "version change: %+v", changes)
}

func testComparisonNativeCanonicalEdgesIncompleteNormalizedIdentity(t *testing.T) {
	t.Helper()

	for _, tc := range []struct {
		name        string
		left, right []Doc
		wantKinds   []rune
	}{
		{"rename", []Doc{ncm("old", "greeting", "same")}, []Doc{ncm("new", "greeting", "same")}, []rune{dyff.REMOVAL, dyff.ADDITION}},
		{"addition", nil, []Doc{ncm("new", "greeting", "same")}, []rune{dyff.ADDITION}},
		{"reordered matches", []Doc{ncm("z", "greeting", "old"), ncm("a", "greeting", "same")}, []Doc{ncm("a", "greeting", "same"), ncm("z", "greeting", "new")}, []rune{dyff.MODIFICATION}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := Options{Format: FormatGitHub, Normalize: func(m map[string]any) { delete(m, "apiVersion") }}
			report, err := prepareFixtureDocs(tc.left, tc.right, &opts).
				native()
			assert.NoError(t, err)
			assert.FatalIf(
				t,
				len(report.Diffs) != len(tc.wantKinds),
				"wrong canonical operations: %+v",
				report.Diffs,
			)
			for i, kind := range tc.wantKinds {
				assert.Equal(t, report.Diffs[i].Details[0].Kind, kind)
			}
			out := renderDiff(t, tc.left, tc.right, new(opts))
			assert.FatalIf(
				t,
				strings.Contains(out, "apiVersion") || strings.Contains(out, "@@ metadata.name @@"),
				"positional matching or normalization lost: %s",
				out,
			)
			changes := jsonChanges(t, tc.left, tc.right, new(opts))
			assert.FatalIf(t, len(changes) != len(tc.wantKinds), "native and JSON differ: %+v", changes)
		})
	}
}

func testComparisonNativeCanonicalEdgesValidationBeforeEquality(t *testing.T) {
	t.Helper()

	value := make(chan int)
	bad := ncm("hello", "greeting", "same")
	bad.Manifest["bad"] = value
	for _, tc := range []struct {
		name        string
		left, right []Doc
		prefix      string
	}{
		{"equal channel", []Doc{bad}, []Doc{bad}, "marshal from: "},
		{"right channel", nil, []Doc{bad}, "marshal to: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out, _, err := renderDocuments(tc.left, tc.right, new(Options{
				Format:     FormatGitHub,
				Suppressed: []Suppression{{Parent: helmReleaseParent(), Side: sideCurrent, Reason: "not ready"}},
			}))
			assert.FatalIf(
				t,
				out != nil || err == nil || !strings.HasPrefix(err.Error(), tc.prefix),
				"renderDocuments = %q, %v; want nil and %s",
				out,
				err,
				tc.prefix,
			)
			_, wrapped := errors.AsType[*json.UnsupportedTypeError](err)
			assert.FatalIf(t, !wrapped, "native encoding error lost its JSON cause: %v", err)
		})
	}
}

func testComparisonNativeCanonicalEdgesEmptyDocuments(t *testing.T) {
	t.Helper()

	assert.Equal(t, renderDiff(t, []Doc{{}}, []Doc{{}}, new(Options{Format: FormatGitHub})), "")
	for _, format := range []Format{FormatJSON, FormatDiff, FormatHTML} {
		t.Run(string(format), func(t *testing.T) {
			t.Parallel()
			options := &Options{Format: format}
			assert.Equal(t, renderDiff(t, []Doc{{}}, []Doc{{}}, options), renderDiff(t, nil, nil, options))
		})
	}
}

type testComparisonNativeDuplicateEdgesCaseInputs struct {
	side      *string
	collision *bool
}

func testComparisonNativeDuplicateEdgesCase(t *testing.T, testCaseInput *testComparisonNativeDuplicateEdgesCaseInputs) {
	t.Helper()

	shadow, old, current := ncm(
		"hello",
		"greeting",
		"shadowed",
	), ncm(
		"hello",
		"greeting",
		"retained",
	), ncm(
		"hello",
		"greeting",
		"counterpart",
	)
	opts := Options{Format: FormatGitHub}
	if *testCaseInput.collision {
		shadow.Manifest["metadata"].(map[string]any)["name"] = "shadow"
		opts.Normalize = func(m map[string]any) { m["metadata"].(map[string]any)["name"] = "normalized" }
	}
	left, right := []Doc{shadow, shadow, old}, []Doc{current}
	if (*testCaseInput.side) == "right" {
		left, right = right, left
	}
	out := renderDiff(t, left, right, new(opts))
	assert.FatalIf(
		t,
		strings.Count(out, "@@ data.greeting @@") != 1 || strings.Contains(out, "shadowed") ||
			!strings.Contains(out, "retained") ||
			!strings.Contains(out, "counterpart"),
		"wrong winning content:\n%s",
		out,
	)
	_, warnings, err := renderDocuments(left, right, new(opts))
	assert.NoError(t, err)
	assert.Equal(t, len(warnings), 2)
	warningSide := sideOrig
	if (*testCaseInput.side) == "right" {
		warningSide = sideCurrent
	}
	{
		warningValues := warnings
		for warningIndex := range warningValues {
			warning := warningValues[warningIndex]
			assert.Equal(t, warning.Detail[0], "side: "+string(warningSide))
		}
	}
}

//nolint:paralleltest // Native diff writers change process-global color settings.
func TestComparison_GeneratorFormats(t *testing.T) {
	for _, kind := range []string{manifest.KindConfigMap, manifest.KindSecret} {
		t.Run(kind, func(t *testing.T) {
			old, current := ncm("values", "k", "before"), ncm("values", "k", "after")
			old.Manifest["kind"], current.Manifest["kind"] = kind, kind
			old, current = withGeneratorHash(t, new(old)), withGeneratorHash(t, new(current))
			left, right := []Doc{old, ncm("unchanged", "k", "same")}, []Doc{current, ncm("unchanged", "k", "same")}
			for _, format := range Formats() {
				t.Run(string(format), func(t *testing.T) {
					testComparisonGeneratorFormat(t, left, right, format)
				})
			}
		})
	}
}

func testComparisonGeneratorFormat(t *testing.T, left, right []Doc, format Format) {
	t.Helper()
	p := prepareFixtureDocs(left, right, &Options{})
	count := 0
	for pair := range p.changes() {
		count++
		assert.Equal(t, pair.Status, "changed")
		assert.Equal(t, pair.Resource, manifest.DocIdentity(right[0].Manifest))
	}
	assert.Equal(t, count, 1)
	first, warnings, err := renderDocuments(left, right, new(Options{Format: format}))
	assert.NoError(t, err)
	assert.Equal(t, len(warnings), 0)
	second, _, err := renderDocuments(left, right, new(Options{Format: format}))
	assert.NoError(t, err)
	assert.Diff(t, second, first)
	if format == FormatBrief {
		assert.Equal(t, strings.Contains(string(first), "detected"), true)
		return
	}
	visible := string(first)
	if format == FormatHTML {
		visible = html.UnescapeString(regexp.MustCompile(`<[^>]*>`).ReplaceAllString(visible, ""))
	}
	for _, want := range []string{manifest.DocIdentity(left[0].Manifest).Name, manifest.DocIdentity(right[0].Manifest).Name, "before", "after"} {
		assert.ErrorIf(t, !strings.Contains(visible, want), "%s lacks %q", format, want)
	}
	for _, absent := range []string{"one document added", "one document removed"} {
		assert.ErrorIf(t, strings.Contains(string(first), absent), "%s contains %q", format, absent)
	}
	if format == FormatHTML {
		assert.Equal(t, strings.Contains(string(first), "1 changed"), true)
		assert.Equal(t, strings.Contains(string(first), "0 added"), true)
		assert.Equal(t, strings.Contains(string(first), "0 removed"), true)
	}
	if format == FormatJSON {
		changes := jsonChanges(t, left, right, &Options{})
		assert.Equal(t, len(changes), 1)
		assert.Equal(t, changes[0].Status, ChangeStatus("changed"))
	}
}
