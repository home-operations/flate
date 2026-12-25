package harness

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestCompareInventories_ChangedEndpoints(t *testing.T) {
	t.Parallel()
	old := comparisonDocument("config", "old")
	current := comparisonDocument("config", "new")
	stable := comparisonDocument("unchanged", "same")
	row := reportedChange{
		APIVersion: "v1",
		Kind:       "ConfigMap",
		Name:       "config",
		Status:     "changed",
		Old:        old,
		New:        current,
	}
	for _, tc := range []struct {
		name    string
		changes []reportedChange
		want    string
	}{
		{name: "complete", changes: []reportedChange{row}},
		{name: "wrong name", changes: []reportedChange{{
			APIVersion: "v1", Kind: "ConfigMap", Name: "unrelated", Status: "changed", Old: old, New: current,
		}}, want: "extra head . v1 ConfigMap /unrelated"},
		{name: "split edit", changes: []reportedChange{
			{APIVersion: "v1", Kind: "ConfigMap", Name: "config", Status: "removed", Old: old},
			{APIVersion: "v1", Kind: "ConfigMap", Name: "config", Status: "added", New: current},
		}, want: "invalid removed row"},
		{name: "missing", want: "missing head . v1 ConfigMap /config"},
		{name: "extra", changes: []reportedChange{row, {
			APIVersion: "v1", Kind: "ConfigMap", Name: "unchanged", Status: "added", New: stable,
		}}, want: "extra head . v1 ConfigMap /unchanged"},
		{name: "repeated", changes: []reportedChange{row, row}, want: "extra base . v1 ConfigMap /config"},
		{name: "reversed", changes: []reportedChange{{
			APIVersion: "v1", Kind: "ConfigMap", Name: "config", Status: "changed", Old: current, New: old,
		}}, want: "extra base . v1 ConfigMap /config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			renders := [2][]renderGroup[document]{
				{{Cluster: ".", Payload: []document{old, stable}}},
				{{Cluster: ".", Payload: []document{current, stable}}},
			}
			reports := []changeGroup{{Cluster: ".", Changes: tc.changes}}
			expectComparison(t, compareInventories(renders, reports, &diffInvocation{}, diffEvidence{}), tc.want)
		})
	}
}

func TestCompareInventories_ClusterAndStrip(t *testing.T) {
	t.Parallel()
	old := comparisonDocument("config", "old")
	current := comparisonDocument("config", "new")
	row := reportedChange{
		APIVersion: "v1",
		Kind:       "ConfigMap",
		Name:       "config",
		Status:     "changed",
		Old:        old,
		New:        current,
	}
	for _, tc := range []struct {
		name, reportedCluster, want string
		fields                      []string
		rows                        []reportedChange
	}{
		{name: "matching group", reportedCluster: "west", rows: []reportedChange{row}},
		{name: "wrong group", reportedCluster: "east", rows: []reportedChange{row}, want: "extra head east v1 ConfigMap /config"},
		{name: "stripped only", reportedCluster: "west", fields: []string{"data.value"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			renders := [2][]renderGroup[document]{
				{{Cluster: "west", Payload: []document{old}}, {Cluster: "east", Payload: []document{old}}},
				{{Cluster: "west", Payload: []document{current}}, {Cluster: "east", Payload: []document{old}}},
			}
			reports := []changeGroup{{Cluster: tc.reportedCluster, Changes: tc.rows}}
			expectComparison(
				t,
				compareInventories(renders, reports, &diffInvocation{fields: tc.fields}, diffEvidence{}),
				tc.want,
			)
		})
	}
}

func TestCompareInventories_SuppressionScope(t *testing.T) {
	t.Parallel()
	owner := manifest.NamedResource{Kind: "Kustomization", Namespace: "apps", Name: "owner"}
	other := manifest.NamedResource{Kind: "Kustomization", Namespace: "apps", Name: "other"}
	doc := comparisonDocument("config", "old")
	for _, tc := range []struct {
		name, want string
		producer   manifest.NamedResource
		note       string
	}{
		{name: "matching", producer: owner, note: `"current"`},
		{name: "wrong producer", producer: other, note: `"current"`, want: "unexplained suppression"},
		{name: "wrong side", producer: owner, note: `"orig"`, want: "unexplained suppression"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var row diff.Suppression
			if err := decodeJSON(`{"side":`+tc.note+`,"count":1}`, &row); err != nil {
				t.Fatal(err)
			}
			row.Parent.NamedResource = tc.producer
			evidence := diffEvidence{suppressed: map[suppressionID]suppressedDocuments{
				{cluster: ".", side: "current", producer: owner}: {
					count: 1,
					sides: [2][]occurrence{{{objectIdentity(".", doc), doc}}},
				},
			}}
			renders := [2][]renderGroup[document]{{{Cluster: ".", Payload: []document{doc}}}}
			reports := []changeGroup{{Cluster: ".", Suppressed: []diff.Suppression{row}}}
			expectComparison(t, compareInventories(renders, reports, &diffInvocation{}, evidence), tc.want)
		})
	}
}

func TestCompareInventories_APIVersionTransition(t *testing.T) {
	t.Parallel()
	old := comparisonDocument("config", "old")
	old["apiVersion"] = "example.test/v1alpha1"
	current := comparisonDocument("config", "new")
	current["apiVersion"] = "example.test/v1"
	renders := [2][]renderGroup[document]{{{Payload: []document{old}}}, {{Payload: []document{current}}}}
	row := reportedChange{
		APIVersion: "example.test/v1", Kind: "ConfigMap", Name: "config", Status: "changed", Old: old, New: current,
	}
	reports := []changeGroup{{Changes: []reportedChange{row}}}
	expectComparison(t, compareInventories(renders, reports, &diffInvocation{}, diffEvidence{}), "")
}

func TestSnapshots_UnexpectedFullRenderFailure(t *testing.T) {
	t.Parallel()
	full := [2]Result{{Code: 1, Stdout: "[]"}, {Stdout: "[]"}}
	t.Run("manifest", func(t *testing.T) {
		t.Parallel()
		report := Result{Stdout: `{"changes":[],"suppressed":[]}`}
		_, _, err := manifestSnapshots(&full, report, [2]int{})
		expectComparison(t, err, "snapshot 0) exited 1, want 0")
	})
	t.Run("images", func(t *testing.T) {
		t.Parallel()
		invocation := diffInvocation{step: &testfixture.Step{Invoke: &testfixture.Invocation{}}}
		err := invocation.compareImages(t, &full, Result{Stdout: "[]"}, "")
		expectComparison(t, err, "snapshot 0) exited 1, want 0")
	})
}

func TestImageSnapshots_EmptyImageList(t *testing.T) {
	t.Parallel()
	full := [2]Result{{Stdout: "null"}, {Stdout: "[]"}}
	_, err := imageSnapshots(&full, Result{Stdout: "[]"}, [2]int{})
	expectComparison(t, err, "")
	_, err = imageSnapshots(&full, Result{Stdout: "null"}, [2]int{})
	expectComparison(t, err, "CLI output is not a JSON array")
}

func TestRenderedDocuments_ManifestWithGroupFields(t *testing.T) {
	t.Parallel()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "example.test", Version: "v1", Kind: "Catalog"})
	obj.SetName("example")
	obj.Object["cluster"], obj.Object["documents"] = "user-defined", []any{}
	groups, err := renderedDocuments(string(manifesttest.JSON([]*unstructured.Unstructured{obj}).Raw))
	expectComparison(t, err, "")
	if len(groups) != 1 || groups[0].Cluster != "" || len(groups[0].Payload) != 1 {
		t.Fatalf("expected one ungrouped manifest, got %+v", groups)
	}
}

func TestReportedGroups_InvalidEnvelope(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"null", "{}", `[{"cluster":"west"}]`} {
		t.Run(input, func(t *testing.T) {
			t.Parallel()
			_, err := reportedGroups(input)
			expectComparison(t, err, "invalid diff report envelope")
		})
	}
}

func TestPreferRenderedOwner_ResourceSetBesideOwnerless(t *testing.T) {
	t.Parallel()
	ownerless := comparisonDocument("shared", "direct")
	ownerless["metadata"].(document)["labels"] = document{}
	ownerless["metadata"].(document)["namespace"] = "apps"
	owned := comparisonDocument("shared", "generated")
	keys := new(manifest.ResourceSet).EmissionPolicy().OwnerKeys
	owned["metadata"].(document)["labels"] = document{keys[0]: "generator", keys[1]: "apps"}
	owned["metadata"].(document)["namespace"] = "apps"
	docs := preferRenderedOwner([]document{ownerless, owned})
	if len(docs) != 1 || renderedOwner(docs[0]).Kind != manifest.KindResourceSet {
		t.Fatalf("expected ResourceSet winner, got %+v", docs)
	}
	if _, ok := diff.WithoutOwnerLabels(ownerless)["metadata"].(document)["labels"]; ok {
		t.Fatal("empty labels remain in the comparison document")
	}
}

func TestLabelSingletons_UsesFixtureMembership(t *testing.T) {
	t.Parallel()
	doc := comparisonDocument("config", "value")
	snapshots := [2][]renderGroup[document]{
		{{Cluster: "west", Payload: []document{doc}}, {Cluster: "east", Payload: []document{doc}}},
		{{Payload: []document{doc}}},
	}
	expectComparison(t, labelSingletons(snapshots[:], [2]string{"", "east"}), "")
	if got := snapshots[1][0].Cluster; got != "east" {
		t.Fatalf("singleton cluster = %q, want east", got)
	}
}

func TestSuppressionClaims_GroupedIdenticalProducer(t *testing.T) {
	t.Parallel()
	stderr := "[DiffSuppressed] east: HelmRelease apps/shared: 0 objects withheld; diff suppressed (failed)\n" +
		"[DiffSuppressed] HelmRelease west: apps/shared: 0 objects withheld; diff suppressed (failed)"
	invocation := &diffInvocation{}
	notes, err := invocation.suppressionEvidence(t, stderr, [2][]renderGroup[document]{})
	expectComparison(t, err, "")
	if len(notes) != 2 {
		t.Fatalf("expected two cluster suppression claims, got %+v", notes)
	}
	for _, cluster := range []string{"east", "west"} {
		key := suppressionID{cluster: cluster, side: "both", producer: manifest.NamedResource{
			Group: manifest.GroupForKind(manifest.KindHelmRelease), Kind: manifest.KindHelmRelease,
			Namespace: "apps", Name: "shared",
		}}
		if _, ok := notes[key]; !ok {
			t.Errorf("missing suppression for %s", cluster)
		}
	}
}

func TestSuppressionEvidence_CrossNamespace(t *testing.T) {
	t.Parallel()
	owned := manifesttest.Document(manifesttest.ConfigMap("apps", "settings", nil))
	foreign := manifesttest.Document(manifesttest.Kustomization("fleet", "child", "./child"))
	cluster := manifesttest.Document(&corev1.Namespace{Name: "apps"})
	docs := []renderGroup[document]{{Payload: []document{owned, foreign, cluster}}}
	inv := diffInvocation{namespace: "apps"}
	got := inv.suppressedOccurrences(docs, "", "fleet")
	if len(got) != 2 || got[0].id != objectIdentity("", owned) || got[1].id != objectIdentity("", cluster) {
		t.Fatalf("cross-namespace owner returned the wrong documents: %v", got)
	}
	inv.namespace = ""
	if got := inv.suppressedOccurrences(docs, "", "fleet"); len(got) != 3 {
		t.Fatalf("unrestricted owner returned %d documents, want 3", len(got))
	}
}

func TestSuppressionEvidence_UnsupportedCount(t *testing.T) {
	t.Parallel()
	invocation := &diffInvocation{fixture: &testfixture.Fixture{}}
	stderr := `[DiffSuppressed] entry path "flux": 1 object not rendered on the current side; diff suppressed`
	_, err := invocation.suppressionEvidence(t, stderr, [2][]renderGroup[document]{})
	expectComparison(t, err, "0 documents, want 1")
}

func TestCorrespondingProducer_ScopesMoveToCluster(t *testing.T) {
	t.Parallel()
	producer := func(name string) testfixture.Producer {
		id := manifest.NamedResource{
			Group:     manifest.GroupForKind(manifest.KindHelmRelease),
			Kind:      manifest.KindHelmRelease,
			Namespace: "apps",
			Name:      name,
		}
		return testfixture.Producer{NamedResource: id}
	}
	shared := producer("shared")
	moves := []testfixture.ProducerMove{
		{Cluster: "east", From: producer("old-east"), To: shared},
		{Cluster: "west", From: producer("old-west"), To: shared},
	}
	for _, cluster := range []string{"east", "west"} {
		want := producer("old-" + cluster).NamedResource
		if got := correspondingProducer(moves, 0, cluster, shared.NamedResource); got != want {
			t.Errorf("producer in %s = %s, want %s", cluster, got, want)
		}
	}
}

func comparisonDocument(name, value string) document {
	return manifesttest.Document(manifesttest.ConfigMap("", name, map[string]string{"value": value}))
}

func expectComparison(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" && err == nil {
		return
	}
	if want == "" || err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

func TestDiffInvocation_NamedSourceFailures(t *testing.T) {
	t.Parallel()
	missing := Result{Code: 1, Stderr: "no match"}
	probe := Result{Code: 1, Stdout: "[]\n", Stderr: "source unavailable"}
	invocation := testfixture.Invocation{
		Code:       new(1),
		ProbeExits: [2]int{1, 1},
		RejectionBuilds: [2]testfixture.BuildReport{
			{Stdout: probe.Stdout, Stderr: probe.Stderr},
			{Stdout: probe.Stdout, Stderr: probe.Stderr},
		},
	}
	d := diffInvocation{
		step: &testfixture.Step{
			Invoke: &invocation,
		},
		kind:      manifest.KindKustomization,
		name:      "member",
		rejection: missing,
	}
	for _, tc := range []struct {
		name                      string
		original, report, current Result
		ok                        bool
	}{
		{"known rejection", missing, missing, probe, true},
		{"different rejection", Result{Code: 1, Stderr: "other"}, missing, probe, false},
		{"invalid report", missing, Result{Code: 1, Stdout: "{", Stderr: missing.Stderr}, probe, false},
		{"unrelated failure", missing, missing, Result{Code: 1, Stdout: probe.Stdout, Stderr: "other"}, false},
		{"invalid build", missing, missing, Result{Code: 1, Stdout: "[", Stderr: probe.Stderr}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := d.compareRejection(t, tc.original, tc.report, &[2]Result{probe, tc.current})
			if (err == nil) != tc.ok {
				t.Fatalf("wanted accepted=%t, got error %v", tc.ok, err)
			}
		})
	}
}
