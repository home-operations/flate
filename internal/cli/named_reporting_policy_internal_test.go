package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReportFailures_NamedReportingPolicy(t *testing.T) {
	t.Parallel()
	for _, named := range []bool{false, true} {
		t.Run(strconv.FormatBool(named), func(t *testing.T) {
			t.Parallel()
			o, err := completedOrchestrator(t)
			assert.NoError(t, err)
			id := testutil.KustomizationID("apps", "failed")
			o.Store().AddObject(&manifest.Kustomization{Name: id.Name, Namespace: id.Namespace})
			res := &orchestrator.Result{
				Failed: map[manifest.NamedResource]store.StatusInfo{
					id: {Status: store.StatusFailed, Message: "render failed"},
				},
			}
			query := manifest.NamedResource{Group: id.Group, Kind: id.Kind}
			if named {
				query.Name = id.Name
			}
			projectedResults0, projectionErrors0 := orchestrator.Select(
				[]orchestrator.Rendered{{Orchestrator: o, Result: res}},
				&selection.FailuresError{Message: "raw reconcile failures"},
				[]manifest.NamedResource{query},
				nil,
			)
			selectedResults, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
			assert.FatalIf(t, len(selectedResults) != 1 || selectedErr == nil, "selection failed: %v", selectedErr)
			var out bytes.Buffer
			extra := fmt.Errorf("reconcile: %w", context.Canceled)
			got := finishSelected(
				&selectedRequest{roots: []manifest.NamedResource{query}, stderr: &out},
				&selectedInvocation{
					groups: []selectedGroup{
						{
							cluster:   ".",
							sides:     selectedResults,
							err:       errors.Join(selectedErr, extra),
							remainder: errors.Join(remainder, extra),
						},
					},
				},
				&selectedPayload{},
			)
			assert.FatalIf(t, !errors.Is(got, context.Canceled), "lost non-resource error: %v", got)
			assert.ErrorIf(
				t,
				!strings.Contains(out.String(), "flate error: reconcile: context canceled"),
				"non-resource error missing from report: %s",
				&out,
			)
			writeErr := errors.New("report write failed")
			got = finishSelected(
				&selectedRequest{roots: []manifest.NamedResource{query}, stderr: failingWriter{err: writeErr}},
				&selectedInvocation{
					groups: []selectedGroup{
						{cluster: ".", sides: selectedResults, err: selectedErr, remainder: remainder},
					},
				},
				&selectedPayload{},
			)
			assert.Equal(t, errors.Is(got, writeErr), true)
		})
	}
}
