package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestClusterPayload_BatchIdentityErrors(t *testing.T) {
	t.Parallel()
	doc := manifesttest.Document(manifesttest.ConfigMap("", "kept", nil))
	id := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "kept"}
	valid := manifest.DocumentBatch{Documents: []map[string]any{doc}}
	inv := &selectedInvocation{groups: []selectedGroup{
		{cluster: "alpha", sides: []*selection.Result{{Manifests: []manifest.DocumentBatch{valid}}}},
		{
			cluster: "beta",
			sides: []*selection.Result{
				{Manifests: []manifest.DocumentBatch{valid, {Identities: []manifest.NamedResource{id}}}},
			},
		},
		{cluster: "omega", sides: []*selection.Result{{Manifests: []manifest.DocumentBatch{valid}}}},
	}}
	var previous string
	for iteration := range 2 {
		var stdout, stderr bytes.Buffer
		outputGroups := make([]output.DocumentGroup, len(inv.groups))
		var failure error
		for i, group := range inv.groups {
			docs, err := collectRendered(group.sides[0], &buildFlags{})
			outputGroups[i] = output.DocumentGroup{Cluster: group.cluster, Documents: docs}
			failure = errors.Join(failure, err)
		}
		encoder := output.Encoder{Writer: &stdout, Format: output.FormatJSON}
		payload := selectedPayload{err: failure, write: func() error { return encoder.DocumentGroups(outputGroups) }}
		assert.Equal(t, errors.Is(payload.err, manifest.ErrInput), true)
		err := finishSelected(&selectedRequest{stdout: &stdout, stderr: &stderr}, inv, &payload)
		assert.Equal(t, errors.Is(err, payload.err), true)
		assert.Equal(t, errors.Is(err, manifest.ErrFlux), true)
		var groups []output.DocumentGroup
		assert.NoError(t, json.Unmarshal(stdout.Bytes(), &groups))
		assert.Diff(t, groups, []output.DocumentGroup{
			{Cluster: "alpha", Documents: []map[string]any{doc}},
			{Cluster: "beta"},
			{Cluster: "omega", Documents: []map[string]any{doc}},
		})
		assert.Equal(t, strings.Count(stderr.String(), payload.err.Error()), 1)
		if iteration != 0 {
			assert.Equal(t, stdout.String(), previous)
		}
		previous = stdout.String()
	}
}
