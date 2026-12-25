package diff

import (
	"bytes"
	"encoding/json"
	"errors"
	"html"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	appsv1 "k8s.io/api/apps/v1"

	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestCompare_OwnerlessDocuments(t *testing.T) {
	t.Parallel()
	owner := &manifest.Kustomization{Name: "actual", Namespace: "apps"}
	left := selectedSnapshot(new(Parent{NamedResource: owner.Named()}), nil, store.StatusInfo{})
	right := selectedSnapshot(new(Parent{NamedResource: owner.Named()}), nil,
		store.StatusInfo{Status: store.StatusFailed, Message: "real driver failed"},
	)
	makeDoc := func(name, image string) map[string]any {
		return manifesttest.Document(
			&appsv1.Deployment{
				Name:      name,
				Namespace: "apps",
				Spec: appsv1.DeploymentSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Image: image}}},
					},
				},
			},
		)
	}
	left.Manifests = append(
		left.Manifests,
		testutil.DocumentBatch(nil, []map[string]any{
			makeDoc("changed", "example.test/app:v1"),
			makeDoc("removed", "example.test/removed:v1"),
		}),
	)
	right.Manifests = append(
		right.Manifests,
		testutil.DocumentBatch(nil, []map[string]any{
			makeDoc("changed", "example.test/app:v2"),
			makeDoc("added", "example.test/added:v1"),
		}),
	)
	comparison1, preparationErr1 := Compare(
		[]Group{{Orig: left, Current: right, SelectedErr: nil}},
		Options{Format: FormatJSON},
	)
	var comparisonOutput1 bytes.Buffer
	writeErr1 := comparison1.Write(&comparisonOutput1, nil)
	out, _, _, err := comparisonOutput1.Bytes(), comparison1.Groups[0].Warnings, comparison1.Groups[0].Suppressed, errors.Join(
		preparationErr1,
		writeErr1,
	)
	assert.FatalIf(t, err != nil, "%v", err)
	var result struct {
		Changes    []Change      `json:"changes"`
		Suppressed []Suppression `json:"suppressed"`
	}
	{
		unmarshalErr := json.Unmarshal(out, &result)
		assert.FatalIf(t, unmarshalErr != nil, "%v", unmarshalErr)
	}
	assert.FatalIf(
		t,
		len(result.Changes) != 3 || len(result.Suppressed) != 0,
		"ownerless changes suppressed: %s",
		out,
	)
	statuses := map[string]ChangeStatus{}
	for _, changed := range result.Changes {
		assert.FatalIf(
			t,
			changed.Parent != (Parent{}) || changed.Kind != "Deployment" || changed.Namespace != "apps",
			"ownerless identity changed: %+v",
			changed,
		)
		statuses[changed.Name] = changed.Status
	}
	assert.FatalIf(t, statuses["changed"] != ChangeStatus("changed") || statuses["removed"] != StatusRemoved ||
		statuses["added"] != ChangeStatus("added"), "changes = %v", statuses)
	images, notes, err := CompareImages(left, right, nil, true)
	assert.FatalIf(t, err != nil || len(notes) != 0 ||
		!slices.Equal(
			images,
			[]string{
				"example.test/added:v1",
				"example.test/app:v1",
				"example.test/app:v2",
				"example.test/removed:v1",
			},
		), "images = %v, notes = %v, err = %v", images, notes, err)
	comparison2, preparationErr2 := Compare(
		[]Group{{Orig: left, Current: right, SelectedErr: nil}},
		Options{Format: FormatDiff},
	)
	var comparisonOutput2 bytes.Buffer
	writeErr2 := comparison2.Write(&comparisonOutput2, nil)
	out, _, _, err = comparisonOutput2.Bytes(), comparison2.Groups[0].Warnings, comparison2.Groups[0].Suppressed, errors.Join(
		preparationErr2,
		writeErr2,
	)
	assert.FatalIf(t, err != nil || bytes.Contains(out, []byte("Kustomization")) ||
		!bytes.Contains(out, []byte("Deployment apps/changed")), "ownerless heading = %q, err = %v", out, err)
}

func TestCompare_EntryParentDisplay(t *testing.T) {
	t.Parallel()
	for _, applier := range []manifest.NamedResource{{}, {Group: manifest.FluxOperatorDomain, Kind: fluxopv1.FluxInstanceKind, Namespace: "apps", Name: "cluster"}} {
		t.Run(applier.Name, func(t *testing.T) {
			t.Parallel()
			root := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "cluster", applier)
			subject := manifest.DiagnosticFor(root.Named(), root)
			parent := Parent{NamedResource: root.Named(), Path: "cluster"}
			before := cmDoc(
				new(parent),
				manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "changed"},
				"before",
				"",
			)
			after := cmDoc(
				new(parent),
				manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "changed"},
				"after",
				"",
			)
			left := selectedSnapshot(new(parent), []Doc{before, before}, store.StatusInfo{})
			right := selectedSnapshot(new(parent), []Doc{after, after}, store.StatusInfo{})
			left.Subjects = map[manifest.NamedResource]manifest.DiagnosticIdentity{root.Named(): subject}
			right.Subjects = maps.Clone(left.Subjects)
			originalLeft := manifest.DeepCopyMap(before.Manifest)
			originalRight := manifest.DeepCopyMap(after.Manifest)
			originalSubjects := maps.Clone(left.Subjects)
			comparison3, preparationErr3 := Compare(
				[]Group{{Orig: left, Current: right, SelectedErr: nil}},
				Options{Format: FormatJSON},
			)
			var comparisonOutput3 bytes.Buffer
			writeErr3 := comparison3.Write(&comparisonOutput3, nil)
			out, warnings, _, err := comparisonOutput3.Bytes(), comparison3.Groups[0].Warnings, comparison3.Groups[0].Suppressed, errors.Join(
				preparationErr3,
				writeErr3,
			)
			assert.FatalIf(t, err != nil, "%v", err)
			var result struct {
				Changes []Change `json:"Changes"`
			}
			{
				err := json.Unmarshal(out, &result)
				assert.FatalIf(t, err != nil, "%v", err)
			}
			assert.FatalIf(t, len(result.Changes) != 1 ||
				result.Changes[0].Parent != (Parent{NamedResource: subject.Resource, Path: subject.Path}) ||
				bytes.Contains(out, []byte(`\u0000`)), "JSON leaked execution attribution: %s", out)
			assert.FatalIf(t, len(warnings) != 2, "duplicate warnings lost: %+v", warnings)
			for _, warning := range warnings {
				assert.FatalIf(
					t,
					!slices.Contains(warning.Detail, "parent: "+subject.String()),
					"warning lost captured parent: %+v",
					warning,
				)
			}
			for _, format := range []Format{FormatHTML, FormatDiff} {
				comparison4, preparationErr4 := Compare(
					[]Group{{Orig: left, Current: right, SelectedErr: nil}},
					Options{Format: format},
				)
				var comparisonOutput4 bytes.Buffer
				writeErr4 := comparison4.Write(&comparisonOutput4, nil)
				out, _, _, err := comparisonOutput4.Bytes(), comparison4.Groups[0].Warnings, comparison4.Groups[0].Suppressed, errors.Join(
					preparationErr4,
					writeErr4,
				)
				assert.FatalIf(t, err != nil, "%v", err)
				want := "--- ConfigMap changed (cluster)\n+++ ConfigMap changed (cluster)\n"
				if format == FormatHTML {
					label := `entry path "cluster"`
					if applier != (manifest.NamedResource{}) {
						label = `FluxInstance apps/cluster (entry path "cluster")`
					}
					want = `<div class="rparent">` + html.EscapeString(label+" (cluster)") + `</div>`
				}
				assert.ErrorIf(t, !bytes.Contains(out, []byte(want)), "%s missing heading %q", format, want)
			}
			assert.ErrorIf(t, !reflect.DeepEqual(left.Manifests[0].Documents[0], originalLeft) ||
				!reflect.DeepEqual(
					right.Manifests[0].Documents[0],
					originalRight,
				), "%v", "display projection changed snapshot documents")
			assert.ErrorIf(
				t,
				!maps.Equal(left.Subjects, originalSubjects) || !maps.Equal(right.Subjects, originalSubjects),
				"%v",
				"display projection changed snapshot subjects",
			)
			assert.FatalIf(
				t,
				left.Manifests[0].Parent.Named() != root.Named() ||
					right.Manifests[0].Parent.Named() != root.Named(),
				"%v",
				"display projection changed raw snapshot parents",
			)
		})
	}
}

func TestCompare_GeneratorProducerKeys(t *testing.T) {
	t.Parallel()
	oldParent := Parent{NamedResource: testutil.KustomizationID("apps", "old"), Path: "before"}
	currentParent := Parent{NamedResource: testutil.KustomizationID("apps", "current"), Path: "after"}
	key := manifest.NewEntryKustomization(manifest.BootstrapSourceID, "entry", manifest.NamedResource{}).Named()
	id := manifest.NamedResource{Name: "values"}
	old := withGeneratorHash(t, new(cmDoc(&oldParent, id, "before", "")))
	current := withGeneratorHash(t, new(cmDoc(&currentParent, id, "after", "")))
	for _, opposite := range []bool{false, true} {
		t.Run(strconv.FormatBool(opposite), func(t *testing.T) {
			t.Parallel()
			left := selectedSnapshot(&oldParent, []Doc{old}, store.StatusInfo{})
			right := selectedSnapshot(&currentParent, []Doc{current}, store.StatusInfo{})
			left.Bindings = store.Bindings(
				&manifest.DiscoveryIndex{
					ProducerKeys: map[manifest.NamedResource]manifest.NamedResource{oldParent.NamedResource: key},
				},
			)
			right.Bindings = store.Bindings(
				&manifest.DiscoveryIndex{
					ProducerKeys: map[manifest.NamedResource]manifest.NamedResource{currentParent.NamedResource: key},
				},
			)
			if opposite {
				stillOwned := current
				stillOwned.Parent = oldParent
				right.Manifests = append(
					right.Manifests,
					selectedSnapshot(&oldParent, []Doc{stillOwned}, store.StatusInfo{}).Manifests...)
			}
			comparison, err := Compare([]Group{{Orig: left, Current: right}}, Options{Format: FormatJSON})
			assert.NoError(t, err)
			changes := comparison.output[0].changes
			if opposite {
				assert.Equal(t, len(changes), 1)
				assert.Equal(t, changes[0].Status, ChangeStatus("changed"))
				assert.Equal(t, changes[0].Parent, oldParent)
				assert.Equal(t, changes[0].Name, manifest.DocIdentity(current.Manifest).Name)
				assert.Equal(t, changes[0].ProducerChange, (*producerChange)(nil))
				return
			}
			assert.Equal(t, len(changes), 2)
			assert.Equal(t, changes[0].Status, ChangeStatus("added"))
			assert.Equal(t, changes[0].Parent, currentParent)
			assert.Equal(t, changes[0].Name, manifest.DocIdentity(current.Manifest).Name)
			assert.Equal(t, changes[1].Status, StatusRemoved)
			assert.Equal(t, changes[1].Parent, oldParent)
			assert.Equal(t, changes[1].Name, manifest.DocIdentity(old.Manifest).Name)
			for _, change := range changes {
				assert.Equal(t, change.ProducerChange, (*producerChange)(nil))
			}
		})
	}
}

func TestCompare_ProducerAfterSuppression(t *testing.T) {
	t.Parallel()
	missing := Parent{NamedResource: testutil.KustomizationID("apps", "unavailable")}
	reporting := Parent{NamedResource: testutil.KustomizationID("apps", "reporting")}
	emitter := manifest.NamedResource{
		Group: "resourceset.fluxcd.controlplane.io", Kind: fluxopv1.ResourceSetKind, Namespace: "apps", Name: "actual",
	}
	doc := ncm("moved", "key", "same")
	left := selectedSnapshot(&missing, []Doc{ncm("withheld", "key", "value")}, store.StatusInfo{})
	left.Manifests = append(left.Manifests, selectedSnapshot(&reporting, []Doc{doc}, store.StatusInfo{}).Manifests...)
	left.DocumentMetadata = map[int]map[int]selection.DocumentMetadata{
		1: {0: {Producer: new(manifest.DiagnosticFor(emitter, nil))}},
	}
	right := selectedSnapshot(&missing, nil, store.StatusInfo{Status: store.StatusFailed, Message: "unavailable"})
	right.Manifests = append(right.Manifests, testutil.DocumentBatch(nil, []map[string]any{doc.Manifest}))

	for _, tc := range []struct {
		name, text, nullField string
		orig, current         Snapshot
	}{
		{"to ownerless", "ResourceSet apps/actual -> (none)", "to", left, right},
		{"from ownerless", "(none) -> ResourceSet apps/actual", "from", right, left},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			groups := []Group{{Orig: tc.orig, Current: tc.current}}
			text, err := Compare(groups, Options{Format: FormatDiff})
			assert.NoError(t, err)
			assert.Equal(t, len(text.Groups[0].Suppressed), 1)
			assert.Equal(t, text.Groups[0].Suppressed[0].Count, 1)
			var out bytes.Buffer
			assert.NoError(t, text.Write(&out, nil))
			assert.Equal(t, out.String(), "ConfigMap apps/moved producer: "+tc.text+"\n")

			structured, err := Compare(groups, Options{Format: FormatJSON})
			assert.NoError(t, err)
			changes := structured.output[0].changes
			assert.Equal(t, len(changes), 1)
			assert.Equal(t, changes[0].Status, ChangeStatus("changed"))
			want := &producerChange{From: &Parent{NamedResource: emitter}}
			if tc.nullField == "from" {
				want.From, want.To = want.To, want.From
			}
			assert.Diff(t, changes[0].ProducerChange, want)
			out.Reset()
			assert.NoError(t, structured.Write(&out, nil))
			assert.Equal(t, strings.Count(out.String(), `"`+tc.nullField+`": null`), 1)
		})
	}
}

func TestCompare_JSONRetainsExactValues(t *testing.T) {
	t.Parallel()
	negativeZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		name                 string
		before, after        any
		extraChange, changed bool
	}{
		{name: "next line", before: "left right", after: "left\u0085right", changed: true},
		{name: "noncharacter", before: "ordinary", after: "\uFFFE", changed: true},
		{name: "signed zero", before: float64(0), after: negativeZero},
		{name: "signed zero with another change", before: float64(0), after: negativeZero, extraChange: true, changed: true},
		{name: "numeric type", before: int64(1), after: float64(1), changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id := manifest.NamedResource{Name: "config", Namespace: "apps"}
			documents := [2]Doc{cmDoc(&Parent{}, id, "", ""), cmDoc(&Parent{}, id, "", "")}
			values := [2]any{tc.before, tc.after}
			var data [2]map[string]any
			for i, value := range values {
				data[i] = map[string]any{"value": value}
				if tc.extraChange {
					data[i]["other"] = [2]string{"before", "after"}[i]
				}
				documents[i].Manifest["data"] = manifest.DeepCopyMap(data[i])
			}
			snapshots := documentSnapshots(documents[:1], documents[1:], &Options{})
			comparison, err := Compare(
				[]Group{{Orig: snapshots[0], Current: snapshots[1]}},
				Options{Format: FormatJSON},
			)
			assert.NoError(t, err)
			var output bytes.Buffer
			assert.NoError(t, comparison.Write(&output, nil))
			var result struct {
				Changes []Change `json:"changes"`
			}
			assert.NoError(t, json.Unmarshal(output.Bytes(), &result))
			for i := range documents {
				assert.Diff(t, documents[i].Manifest["data"], data[i])
			}
			if !tc.changed {
				assert.Equal(t, len(result.Changes), 0)
				return
			}
			assert.FatalIf(t, len(result.Changes) != 1, "expected one change, got %s", output.String())
			change := result.Changes[0]
			assert.Equal(t, change.Status, ChangeStatus("changed"))
			for i, body := range [2]json.RawMessage{change.Old, change.New} {
				var doc struct {
					Data json.RawMessage `json:"data"`
				}
				assert.NoError(t, json.Unmarshal(body, &doc))
				var compact bytes.Buffer
				assert.NoError(t, json.Compact(&compact, doc.Data))
				want, err := json.Marshal(data[i])
				assert.NoError(t, err)
				assert.Equal(t, compact.String(), string(want))
			}
		})
	}
}
