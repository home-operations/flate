package diff

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/homeport/dyff/pkg/dyff"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestCompare_JSONGroupBytes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		groups []Group
		want   string
	}{
		{name: "empty", want: "[]\n"},
		{name: "singleton", groups: []Group{{Cluster: "a"}}, want: `{
  "changes": [],
  "suppressed": []
}
`},
		{name: "added singleton", groups: []Group{{Cluster: "a", Added: true}}, want: `[
  {
    "added": true,
    "changes": [],
    "cluster": "a",
    "suppressed": []
  }
]
`},
		{name: "removed singleton", groups: []Group{{Cluster: "a", Removed: true}}, want: `[
  {
    "changes": [],
    "cluster": "a",
    "removed": true,
    "suppressed": []
  }
]
`},
		{name: "multiple", groups: []Group{{Cluster: "a", Removed: true}, {Added: true}}, want: `[
  {
    "changes": [],
    "cluster": "a",
    "removed": true,
    "suppressed": []
  },
  {
    "added": true,
    "changes": [],
    "cluster": "",
    "suppressed": []
  }
]
`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			comparison, err := Compare(tc.groups, Options{Format: FormatJSON})
			assert.NoError(t, err)
			var b bytes.Buffer
			assert.NoError(t, comparison.Write(&b, nil))
			assert.Diff(t, b.String(), tc.want)
		})
	}
}

func TestCompare_JSONWriteErrors(t *testing.T) {
	t.Parallel()
	want := errors.New("write failed")
	single, err := Compare([]Group{{Cluster: "a"}}, Options{Format: FormatJSON})
	assert.NoError(t, err)
	err = single.Write(writerError{want}, nil)
	assert.FatalIf(t, !errors.Is(err, want), "Write = %v, want %v", err, want)
	assert.Equal(t, err.Error(), "write cluster diff: write failed")

	comparison, err := Compare([]Group{{Cluster: "a"}, {Cluster: "b"}}, Options{Format: FormatJSON})
	assert.NoError(t, err)
	err = comparison.Write(writerError{want}, nil)
	assert.FatalIf(t, !errors.Is(err, want), "Write = %v, want %v", err, want)
	assert.Equal(t, err.Error(), "write output: write failed")

	comparison.output[1].changes = []Change{{New: json.RawMessage("invalid")}}
	var b bytes.Buffer
	err = comparison.Write(&b, nil)
	assert.FatalIf(t, err == nil || b.Len() != 0, "invalid JSON body = %q, %v", b.String(), err)
}

func TestEncoderLines_ReturnsErrors(t *testing.T) {
	t.Parallel()
	invalid := map[string]any{"bad": make(chan int)}
	invalidYAML := map[string]any{"raw": json.RawMessage(`"\ud800"`)}
	invalidUnicode := ncm("unicode", "value", "a\ufffeb").Manifest
	for _, tc := range []struct {
		name    string
		pair    pair
		badJSON bool
	}{
		{name: "invalid new document", pair: pair{New: invalid}, badJSON: true},
		{name: "equal invalid documents", pair: pair{Old: invalid, New: invalid}, badJSON: true},
		{name: "equal JSON with invalid YAML", pair: pair{Old: invalidYAML, New: invalidYAML}},
		{name: "equal JSON with invalid Unicode for YAML", pair: pair{Old: invalidUnicode, New: invalidUnicode}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			earlier := pair{Old: map[string]any{"key": "old"}, New: map[string]any{"key": "new"}}
			var lineErr error
			for _, format := range []Format{FormatDiff, FormatHTML} {
				result := &prepared{Pairs: []pair{earlier, tc.pair}}
				invalidPair := tc.pair
				_, cause := invalidPair.serialize(false)
				out, _, err := prepareOutput(result, format)
				assert.FatalIf(t, cause == nil || err == nil, "%s accepted an invalid pair", format)
				assert.Equal(t, err.Error(), "marshal: "+cause.Error())
				assert.Equal(t, errors.Unwrap(err).Error(), cause.Error())
				assert.Equal(t, len(out.lines), 0)
				lineErr = err
			}

			result := &prepared{Pairs: []pair{tc.pair}}
			if tc.badJSON {
				result.Pairs = []pair{earlier, tc.pair}
			}
			jsonOutput, _, jsonErr := prepareOutput(result, FormatJSON)
			if tc.badJSON {
				assert.FatalIf(t, jsonErr == nil, "JSON classification accepted an invalid pair")
				assert.Equal(t, jsonErr.Error(), lineErr.Error())
				assert.Equal(t, errors.Unwrap(jsonErr).Error(), errors.Unwrap(lineErr).Error())
			} else {
				assert.NoError(t, jsonErr)
			}
			assert.Equal(t, len(jsonOutput.changes), 0)
		})
	}
	t.Run("writer returns error after preparation", func(t *testing.T) {
		t.Parallel()
		writeErr := errors.New("write failed")
		result := &prepared{Pairs: []pair{
			{Old: map[string]any{"key": "old"}, New: map[string]any{"key": "new"}},
			{Old: map[string]any{"key": "before"}, New: map[string]any{"key": "after"}},
		}}
		out, _, prepErr := prepareOutput(result, FormatDiff)
		assert.NoError(t, prepErr)
		lines := out.lines
		assert.Equal(t, len(lines), 2)
		err := (encoder{Writer: writerError{writeErr}, Format: FormatDiff}).lines(lines)
		assert.FatalIf(t, !errors.Is(err, writeErr), "Lines = %v; want writer error after preparing both changes", err)
	})

	t.Run("equal YAML between changes", func(t *testing.T) {
		t.Parallel()
		old := []Doc{
			ncm("a", "key", "old"), ncm("b", "key", "same"), ncm("c", "key", "before"),
			ncm("d", "key", "left\u0085right"),
		}
		current := []Doc{
			ncm("a", "key", "new"), ncm("b", "key", "same"), ncm("c", "key", "after"),
			ncm("d", "key", "left right"),
		}
		old[1].Manifest["number"] = int64(1)
		current[1].Manifest["number"] = float64(1)
		old[1].Manifest["decimal"] = int64(1)
		current[1].Manifest["decimal"] = json.Number("1.0")

		result := prepareFixtureDocs(old, current, &Options{})
		lines := prepareLines(result)
		assert.FatalIf(t, len(lines) != 2, "want the two changed line entries")
		changes := jsonChanges(t, old, current, &Options{})
		assert.FatalIf(t, len(changes) != 4, "want four JSON changes")
		assert.Equal(t, changes[1].Name, "b")
		assert.Equal(t, changes[3].Name, "d")
		native, err := result.native()
		assert.NoError(t, err)
		assert.Equal(t, len(native.Diffs), 2)
		for i, name := range []string{"a", "c"} {
			lines[i].Label = name
			assert.Equal(t, lines[i].Resource.ID.Name, name)
			assert.Equal(t, changes[2*i].Name, name)
		}

		var out bytes.Buffer
		assert.NoError(t, (encoder{Writer: &out, Format: FormatDiff}).lines(lines))
		assert.Equal(
			t,
			out.String(),
			"--- a\n+++ a\n@@ -1,6 +1,6 @@\n apiVersion: v1\n data:\n-  key: old\n+  key: new\n"+
				" kind: ConfigMap\n metadata:\n   name: a\n\n"+
				"--- c\n+++ c\n@@ -1,6 +1,6 @@\n apiVersion: v1\n data:\n-  key: before\n+  key: after\n"+
				" kind: ConfigMap\n metadata:\n   name: c\n",
		)
	})
}

func TestEncoderNative_ReturnsWriterError(t *testing.T) {
	t.Parallel()
	writeErr := errors.New("write failed")
	t.Run("body", func(t *testing.T) {
		t.Parallel()
		report := dyff.Report{Diffs: []dyff.Diff{{}}}
		err := (encoder{Writer: writerError{writeErr}, Format: FormatBrief}).native(&report)
		assert.FatalIf(
			t,
			!errors.Is(err, writeErr) || !strings.HasPrefix(err.Error(), "dyff render: "),
			"Native = %v; want wrapped dyff render writer error",
			err,
		)
	})
}

func TestPrepareLines_NormalizeOnce(t *testing.T) {
	t.Parallel()
	left := []Doc{ncm("x", "k", "old")}
	right := []Doc{ncm("x", "k", "new")}
	before := []map[string]any{manifest.DeepCopyMap(left[0].Manifest), manifest.DeepCopyMap(right[0].Manifest)}
	calls := 0
	result := prepareFixtureDocs(left, right, &Options{Normalize: func(m map[string]any) {
		calls++
		m["metadata"].(map[string]any)["name"] = "x-normalized"
	}})
	first := prepareLines(result)
	assert.Equal(t, calls, 2)
	assert.Equal(t, len(first), 1)
	assert.Equal(t, first[0].Resource.ID.Name, "x-normalized")
	calls = 0
	second := prepareLines(result)
	assert.Equal(t, calls, 0)
	assert.Diff(t, second, first)
	assert.Diff(t, []map[string]any{left[0].Manifest, right[0].Manifest}, before)
}

func TestEncoderNative_ColorFollowsEnvironment(t *testing.T) {
	cm := func(data string) Doc {
		return Doc{
			Manifest: manifesttest.Document(manifesttest.ConfigMap("default", "x", map[string]string{"k": data})),
		}
	}
	report, err := prepareFixtureDocs([]Doc{cm("old")}, []Doc{cm("new")}, &Options{}).native()
	assert.NoError(t, err)
	for _, tc := range []struct {
		name  string
		env   map[string]string
		color bool
	}{
		{name: "pipe", color: false},
		{name: "forced", env: map[string]string{"CLICOLOR_FORCE": "1"}, color: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CLICOLOR_FORCE", "")
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			var out bytes.Buffer
			assert.NoError(t, (encoder{Writer: &out, Format: FormatHuman}).native(&report))
			assert.Equal(t, strings.Contains(out.String(), "\x1b["), tc.color)
		})
	}
}

type writerError struct{ err error }

func (w writerError) Write([]byte) (int, error) { return 0, w.err }
