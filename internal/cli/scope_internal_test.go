package cli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/orchestrator"
	"github.com/home-operations/flate/internal/engine/selection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func writeNamedScopeFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	testutil.GitInit(t, root)
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("cluster/ks.yaml", "cluster/hr.yaml", "cluster/unrelated.yaml", "outside.yaml"),
	)
	testutil.WriteFile(t, root, "charts/app/Chart.yaml", manifesttest.ChartMetadata("app", "0.1.0"))
	testutil.WriteFile(
		t,
		root,
		"charts/app/templates/cm.yaml",
		manifesttest.YAML(manifesttest.ConfigMap("apps", "selected-rendered", map[string]string{"greeting": "hello"})),
	)
	testutil.WriteFile(t, root, "cluster/hr.yaml", manifesttest.Manifests(scopeRelease("apps", "selected")))
	for _, tc := range []struct{ name, file, dependency string }{
		{"selected", "cluster/ks.yaml", ""},
		{"unrelated", "cluster/unrelated.yaml", "outside"},
		{"outside", "outside.yaml", ""},
	} {
		owner := manifesttest.KustomizationFrom(
			"flux-system",
			tc.name,
			"./"+tc.name,
			manifesttest.GitSource("flux-system", "flux-system"),
		)
		owner.Spec.Interval.Duration = 10 * time.Minute
		if tc.dependency != "" {
			owner.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: tc.dependency}}
		}
		testutil.WriteFile(t, root, tc.file, manifesttest.Manifests(owner))
		testutil.WriteFile(t, root, tc.name+"/kustomization.yaml", manifesttest.Resources("cm.yaml"))
		testutil.WriteFile(t, root, tc.name+"/cm.yaml", manifesttest.Manifests(
			manifesttest.ConfigMap("apps", tc.name, map[string]string{"greeting": "hello"}),
		))
	}
	return root
}

func scopeRelease(namespace, name string) *helmv2.HelmRelease {
	hr := testutil.HelmRelease(name, namespace, "./charts/app", manifest.BootstrapSourceID)
	hr.Spec.Interval.Duration = 10 * time.Minute
	return hr
}

func editScopeObject[T any, O interface {
	*T
	runtime.Object
}](
	t *testing.T, root, file string, change func(O),
) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(root, file))
	assert.NoError(t, err)
	docs, err := testutil.SplitDocs(body)
	assert.NoError(t, err)
	objects := make([]runtime.Object, len(docs))
	last := len(docs) - 1
	for i, doc := range docs[:last] {
		objects[i] = &unstructured.Unstructured{Object: doc}
	}
	owner := O(new(T))
	assert.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(docs[last], owner))
	change(owner)
	objects[last] = owner
	testutil.WriteFile(t, root, file, manifesttest.Manifests(objects...))
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_NamedScope_FailedDataOwner(t *testing.T) {
	var selectedYAML string
	for _, tc := range []struct {
		name, kind, extra               string
		optional, broken, absent, chain bool
	}{
		{name: "required", kind: "ConfigMap", broken: true},
		{name: "required-chain", kind: "ConfigMap", broken: true, chain: true},
		{name: "healthy", kind: "ConfigMap"},
		{name: "optional", kind: "ConfigMap", optional: true, broken: true},
		{name: "tolerated", kind: "Secret", extra: "--allow-missing-kinds=Secret,ConfigMap", absent: true, broken: true},
		{name: "producer-backed", kind: "Secret", absent: true, broken: true},
		{name: "absent-healthy", kind: "Secret", absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) { runNamedScopeFailedDataOwnerName(t, &tc, &selectedYAML) })
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_NamedScope_SubstituteOwners(t *testing.T) {
	for _, tc := range []struct {
		name                                   string
		secret, self, broken, absent, required bool
	}{
		{name: "secret-producer", secret: true, broken: true},
		{name: "optional-configmap", broken: true},
		{name: "required-configmap", broken: true, required: true},
		{name: "self-produced", self: true, broken: true},
		{name: "healthy-self-produced", self: true},
		{name: "absent-no-owner", absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) { runNamedScopeSubstituteOwnersName(t, &tc) })
	}
}

func TestScopedFailures_WarningsPreserveFatalErrors(t *testing.T) {
	t.Parallel()
	o, err := completedOrchestrator(t)
	assert.NoError(t, err)
	selected := &manifest.Kustomization{Name: "selected", Namespace: "apps"}
	o.Store().AddObject(selected)
	other := testutil.KustomizationID("apps", "other")
	res := &orchestrator.Result{
		Manifests: []manifest.DocumentBatch{
			testutil.DocumentBatch(
				selected,
				[]map[string]any{manifesttest.Document(manifesttest.ConfigMap("", "partial", nil))},
			),
		},
		Failed: map[manifest.NamedResource]store.StatusInfo{
			other: {Status: store.StatusFailed, Message: "unrelated failure"},
		},
	}
	cleanupErr := errors.New("backing close failed")
	for _, fatal := range []error{context.Canceled, errors.New("unattributed panic"), errors.New("output write failed"), cleanupErr, errors.Join(context.Canceled, cleanupErr)} {
		t.Run(fatal.Error(), func(t *testing.T) {
			t.Parallel()
			runErr := errors.Join(&selection.FailuresError{Message: "raw reconcile failures"}, fatal)
			projectedResults0, projectionErrors0 := orchestrator.Select(
				[]orchestrator.Rendered{{Orchestrator: o, Result: res}},
				runErr,
				[]manifest.NamedResource{testutil.KustomizationID("", selected.Name)},
				nil,
			)
			selectedResults, selectedErr, remainder := projectedResults0, projectionErrors0.Selected, projectionErrors0.Remaining
			assert.FatalIf(
				t,
				len(selectedResults) != 1 || len(outputByParent(selectedResults[0].Manifests)[selected.Named()]) != 1,
				"selection failed: %v",
				selectedErr,
			)
			var out bytes.Buffer
			got := finishSelected(
				&selectedRequest{roots: []manifest.NamedResource{{Name: "selected"}}, stderr: &out},
				&selectedInvocation{
					groups: []selectedGroup{
						{cluster: ".", sides: selectedResults, err: selectedErr, remainder: remainder},
					},
				},
				&selectedPayload{},
			)
			assert.FatalIf(t, !errors.Is(got, fatal) || !strings.Contains(out.String(), fatal.Error()) ||
				!strings.Contains(
					out.String(),
					"unrelated failure",
				), "warning-only footer hid fatal cause: %v %s", got, out.String())
			assert.FatalIf(t, errors.Is(fatal, cleanupErr) &&
				(!errors.Is(got, cleanupErr) || strings.Count(out.String(), cleanupErr.Error()) != 1), "cleanup failure lost or duplicated: %v %s", got, out.String())
		})
	}
}

//nolint:paralleltest // CLI invocations call setLogLevel, which replaces slog.Default and log output.
func TestRun_NamedScope_WarningWriteErrors(t *testing.T) {
	for _, verb := range []string{"build", "diff"} {
		t.Run(verb, func(t *testing.T) {
			root := writeNamedScopeFixture(t)
			editScopeObject(t, root, "cluster/hr.yaml", func(hr *helmv2.HelmRelease) {
				hr.Spec.Values = manifesttest.JSON(map[string]string{"unused": "selected"})
			})
			args := []string{
				verb,
				"hr",
				"selected",
				"--path",
				filepath.Join(root, "cluster"),
				"--cache-dir",
				t.TempDir(),
				"--concurrency",
				"2",
			}
			if verb == "diff" {
				orig := writeNamedScopeFixture(t)
				testutil.WriteFile(
					t,
					root,
					"charts/app/templates/cm.yaml",
					manifesttest.YAML(
						manifesttest.ConfigMap("apps", "selected-rendered", map[string]string{"greeting": "changed"}),
					),
				)
				editScopeObject(t, root, "cluster/ks.yaml", func(owner *kustomizev1.Kustomization) {
					owner.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{"GREETING": "changed"}}
				})

				args = append(args, "--path-orig", filepath.Join(orig, "cluster"))
			}
			want := errors.New("warning write failed")
			cmd := New("test", RunConfig{})
			cmd.SetContext(t.Context())
			cmd.SetArgs(args)
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(failingWriter{err: want})
			{
				got := cmd.Execute()
				assert.FatalIf(t, !errors.Is(got, want), "warning write failure discarded: %v", got)
			}
		})
	}
}

func TestReportFailures_FatalCycleWithWarnings(t *testing.T) {
	t.Parallel()
	o, err := completedOrchestrator(t)
	assert.NoError(t, err)
	id := func(name string) manifest.NamedResource {
		return testutil.KustomizationID("apps", name)
	}
	a, b, other := id("a"), id("b"), id("other")
	for _, pair := range [][2]manifest.NamedResource{{a, b}, {b, a}} {
		o.Store().AddObject(&manifest.Kustomization{Name: pair[0].Name, Namespace: pair[0].Namespace})
		reads := new(store.ReadSet)
		reads.Init(o.Store(), pair[0], nil)
		reads.GetObject(pair[0])
		reads.RequireData(pair[1])
		reads.Accept(store.AssessmentReconciled)
		t.Cleanup(reads.Retire)
	}
	res := &orchestrator.Result{
		Failed: map[manifest.NamedResource]store.StatusInfo{
			a:     {Status: store.StatusFailed, Message: "cycle a"},
			b:     {Status: store.StatusFailed, Message: "cycle b"},
			other: {Status: store.StatusFailed, Message: "unrelated failure"},
		},
		Blocked: map[manifest.NamedResource][]manifest.NamedResource{a: {b}, b: {a}},
	}
	projectedResults1, projectionErrors1 := orchestrator.Select(
		[]orchestrator.Rendered{{Orchestrator: o, Result: res}},
		&selection.FailuresError{
			Message: "raw reconcile failures",
		},
		[]manifest.NamedResource{{Group: a.Group, Kind: a.Kind, Name: a.Name}},
		nil,
	)
	selectedResults, selectedErr, remainder := projectedResults1, projectionErrors1.Selected, projectionErrors1.Remaining
	assert.FatalIf(t, len(selectedResults) != 1, "selection failed: %v", selectedErr)
	var out bytes.Buffer
	{
		got := finishSelected(
			&selectedRequest{roots: []manifest.NamedResource{{Name: "selected"}}, stderr: &out},
			&selectedInvocation{
				groups: []selectedGroup{{cluster: ".", sides: selectedResults, err: selectedErr, remainder: remainder}},
			},
			&selectedPayload{},
		)
		assert.FatalIf(t, got == nil, "%v", "fatal cycle became successful")
	}
	for _, want := range []string{"blocked by " + b.String(), "blocked by " + a.String(), "unrelated failure", "2 failed"} {
		assert.FatalIf(t, !strings.Contains(out.String(), want), "fatal cycle hidden by warnings: %s", out.String())
	}
}
