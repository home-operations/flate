package testutil

import (
	"testing"

	"github.com/pmezard/go-difflib/difflib"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

// UnifiedResource predicts CLI diff bytes from two independently modeled documents.
func UnifiedResource(tb testing.TB, directory string, before, after map[string]any) string {
	tb.Helper()
	left, right := manifest.DocIdentity(before), manifest.DocIdentity(after)
	line := func(id manifest.NamedResource, old, newValue string) string {
		label := id.Kind + " " + id.NamespacedName()
		if directory != "" {
			label += " (" + directory + ")"
		}
		return UnifiedChange(tb, label, old, newValue)
	}
	if after == nil {
		return line(left, manifesttest.YAML(before), "")
	}
	if before == nil {
		return line(right, "", manifesttest.YAML(after))
	}
	from, to := manifesttest.YAML(before), manifesttest.YAML(after)
	if left == right {
		return line(left, from, to)
	}
	return line(left, from, "") + "\n" + line(right, "", to)
}

// UnifiedChange compares documents with one logical label, including generated names with different hashes.
func UnifiedChange(tb testing.TB, label, old, newValue string) string {
	tb.Helper()
	const context = 3
	delta, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A: difflib.SplitLines(old), B: difflib.SplitLines(newValue),
		FromFile: label, ToFile: label, Context: context,
	})
	assert.NoError(tb, err)
	return delta
}
