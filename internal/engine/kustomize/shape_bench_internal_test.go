package kustomize

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

func BenchmarkSubstituteDoc(b *testing.B) {
	for _, tc := range []struct {
		name  string
		key   string
		value string
	}{
		{"no_substitution", "script", "echo literal"},
		{"bare_dollar", "script", "echo $PID"},
		{"double_dollar", "script", "echo $$PID"},
		{"key_reference", "${VAR}", "literal"},
		{"value_reference", "script", "${VAR}"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			doc := manifesttest.Document(
				manifesttest.ConfigMap("default", "example", map[string]string{tc.key: tc.value}),
			)
			vars := map[string]string{"VAR": "example"}
			b.ReportAllocs()
			for b.Loop() {
				data, err := values.SubstitutionDocument(manifest.DocOccurrence{Document: doc}, true)
				input := substitutionDocument{data: data, err: err}
				if _, err := input.apply(
					&manifest.DocOccurrence{Document: doc},
					vars,
					ShapeOptions{},
					nil,
				); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
