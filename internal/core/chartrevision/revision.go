// Package chartrevision defines when Flux adds a source digest to a chart version.
package chartrevision

import (
	"strings"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
)

// Tracks reports whether the chart source uses its revision for chart identity.
// A nil revision asks whether to observe future revision changes.
func Tracks(group, kind string, revision *string) bool {
	if group != sourcev1.GroupVersion.Group {
		return false
	}
	switch kind {
	case sourcev1.OCIRepositoryKind:
		return true
	case sourcev1.ExternalArtifactKind:
		return revision == nil || strings.Contains(*revision, ":")
	default:
		return false
	}
}
