package depwait

import (
	"context"
	"errors"
	"fmt"
	"testing"

	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

type errorPromotion struct{ cause error }

func (errorPromotion) IsFileIndexed(manifest.NamedResource) bool { return true }
func (p errorPromotion) Promote(context.Context, selection.PrepareRequest, manifest.NamedResource) (bool, error) {
	return false, p.cause
}

func TestClassify_AdmissionErrorPrecedesAbsence(t *testing.T) {
	t.Parallel()
	cause := manifest.NewError(manifest.ErrInput, nil, "unavailable exact occurrence")
	w := Waiter{
		Store:     captureState(t, store.New()),
		Existence: errorPromotion{cause},
		Missing:   NewMissingPolicy([]string{manifest.KindCustomResourceDefinition}),
	}
	dep := manifest.DependencyRef{
		Group: apix.GroupName,
		Kind:  manifest.KindCustomResourceDefinition,
		Name:  "examples.test",
	}
	for range 2 {
		{
			got := w.Classify(t.Context(), dep, manifest.DrainForce)
			assert.FatalIf(t, !errors.Is(got.Err, cause), "Classify error = %v, want %v", got.Err, cause)
		}
	}
}

func TestAvailable_AdmissionErrorPrecedesOptionalOmission(t *testing.T) {
	t.Parallel()
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "values", Namespace: "apps"}
	producer := manifest.NamedResource{
		Group:     manifest.FluxKustomizeDomain,
		Kind:      manifest.KindKustomization,
		Namespace: "apps",
		Name:      "producer",
	}
	for _, materializer := range []bool{false, true} {
		t.Run(fmt.Sprintf("materializer=%t", materializer), func(t *testing.T) {
			t.Parallel()
			cause := manifest.NewError(manifest.ErrInput, nil, "admission failed")
			w := Waiter{
				Store: captureState(t, store.New()), Existence: errorPromotion{cause}, Missing: NewMissingPolicy(
					nil),
			}
			input := store.ReferenceFacts{Offline: true}
			if materializer {
				input.Materializers = []manifest.NamedResource{producer}
			}
			dep := DataDependency{NamedResource: id, Optional: true, Input: input}
			got := w.Available(t.Context(), dep, manifest.DrainForce)
			assert.FatalIf(
				t,
				!errors.Is(got.Err, cause) || got.Result.Effect() == values.Omitted,
				"Available = %+v, want original cause without omission",
				got,
			)
			w.Existence = errorPromotion{}
			got = w.Available(t.Context(), dep, manifest.DrainForce)
			assert.FatalIf(
				t,
				got.Err != nil || got.Result.Effect() != values.Omitted,
				"genuine absence = %+v, want optional omission",
				got,
			)
		})
	}
}
