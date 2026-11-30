package testutil

import "strings"

// KustomizeBuildPaths retains the raw path values from the CLI debug log.
func KustomizeBuildPaths(diagnostic string) []string {
	var paths []string
	for line := range strings.SplitSeq(diagnostic, "\n") {
		if _, path, ok := strings.Cut(line, `msg="kustomize: build" path=`); ok {
			paths = append(paths, path)
		}
	}
	return paths
}
