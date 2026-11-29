package kustomize

import "strings"

// GeneratorHashSeparator returns -1 when a name cannot have a Kustomize generator hash.
func GeneratorHashSeparator(name string) int {
	dash := strings.LastIndexByte(name, '-')
	if dash <= 0 || len(name)-dash-1 != 10 {
		return -1
	}
	return dash
}
