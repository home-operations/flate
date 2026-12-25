package manifest

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/home-operations/flate/internal/testutil/assert"
)

func TestCheckAPIVersion_ExactGroup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		version string
		wantErr error
		invalid bool
	}{
		{version: SourceDomain + "/v1"},
		{version: SourceDomain + ".example.com/v1", wantErr: ErrInput},
		{version: "", wantErr: ErrInput},
		{version: SourceDomain + "/", wantErr: ErrInput, invalid: true},
		{version: SourceDomain + "/v1/extra", wantErr: ErrInput, invalid: true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			t.Parallel()
			err := checkAPIVersion(map[string]any{"apiVersion": tc.version}, SourceDomain)
			assert.ErrorIf(
				t,
				!errors.Is(err, tc.wantErr) || (tc.wantErr != nil && !errors.Is(err, ErrFlux)),
				"error = %v, want %v",
				err,
				tc.wantErr,
			)
			_, invalid := errors.AsType[*field.Error](err)
			assert.Equal(t, invalid, tc.invalid)
			if tc.invalid {
				for _, kind := range []string{KindGitRepository, "Widget"} {
					doc := manifesttest.Document(&metav1.PartialObjectMetadata{Kind: kind, APIVersion: tc.version})
					doc["metadata"] = 7
					doc["spec"] = "bad"
					parsed, err := ParseDoc(doc, ParseDocOptions{DefaultNamespace: "apps"})
					authoritative, changed := parsed.Document, parsed.Changed
					invalid, ok := errors.AsType[*field.Error](err)
					assert.FatalIf(
						t,
						!ok || invalid.Field != "apiVersion" || !errors.Is(err, ErrInput) ||
							!errors.Is(err, ErrFlux),
						"version error lost precedence or classification: %v",
						err,
					)
					assert.Equal(t, changed, false)
					assert.Diff(t, authoritative, doc)
				}
			}
		})
	}
}
