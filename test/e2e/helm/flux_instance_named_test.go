package helm_test

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceNamedBuild(t *testing.T) {
	open := harness.Prepare(t, "flux-instance-root")
	for _, name := range []string{"named", "named-restore", "named-oci"} {
		t.Run(name, func(t *testing.T) {
			fixture := open(t, name)
			want := fixture.Want(t)
			for _, cache := range []string{"cold", "reused"} {
				t.Run(cache, func(t *testing.T) {
					got := fixture.Run(t)
					if len(got) != len(want) {
						t.Fatalf("got %d results, want %d", len(got), len(want))
					}
					for i := range want {
						if got[i] != want[i] {
							t.Errorf("%s:\nwant %+v\ngot %+v", want[i].Step, want[i], got[i])
						}
					}
				})
			}
		})
	}
}

//nolint:paralleltest // cli.Run changes process-wide logging and environment.
func TestE2E_FluxInstanceNamedBuildValuesFrom(t *testing.T) {
	fixture := harness.Open(t, "flux-instance-root", "named-oci-valuesfrom")
	got, want := fixture.Run(t), fixture.Want(t)
	if len(got) != 2 || len(want) != 2 {
		t.Fatalf("expected two CLI runs, got %d results and %d expectations", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s:\nwant %+v\ngot %+v", want[i].Step, want[i], got[i])
		}
	}
	full := patchedPlexDocument(t, got[0])
	named := patchedPlexDocument(t, got[1])
	if !bytes.Equal(full, named) {
		t.Errorf("Plex HelmRelease bytes differ:\nfull %s\nnamed %s", full, named)
	}
}

func patchedPlexDocument(t *testing.T, result harness.Result) json.RawMessage {
	t.Helper()
	var documents []json.RawMessage
	if err := json.Unmarshal([]byte(result.Stdout), &documents); err != nil {
		t.Fatalf("%s: %v", result.Step, err)
	}
	var plex json.RawMessage
	for _, document := range documents {
		var object struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Spec struct {
				Upgrade struct {
					Strategy struct {
						Name string `json:"name"`
					} `json:"strategy"`
				} `json:"upgrade"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(document, &object); err != nil {
			t.Fatalf("%s: %v", result.Step, err)
		}
		if object.Kind != "HelmRelease" || object.Metadata.Name != "plex" ||
			object.Metadata.Namespace != "default" {
			continue
		}
		if plex != nil || object.Spec.Upgrade.Strategy.Name != "RemediateOnFailure" {
			t.Errorf("%s: expected one patched default/plex HelmRelease, got %s", result.Step, document)
		}
		plex = document
	}
	if plex == nil {
		t.Errorf("%s: missing default/plex HelmRelease", result.Step)
	}
	return plex
}
