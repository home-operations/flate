package diff

import (
	"cmp"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

// ncm builds a fully-formed (apiVersion-bearing) ConfigMap so dyff's
// Kubernetes entity detection can derive its native identity label.
func ncm(name, key, val string) Doc {
	return Doc{Manifest: manifesttest.Document(manifesttest.ConfigMap("apps", name, map[string]string{key: val}))}
}

// TestComparison_NativeLabels pins that the dyff text styles render the
// whole set through dyff with its native apiVersion/kind/namespace/name
// label — and never the flate parent header. (A second, unchanged
// resource is present so dyff emits the document-root label.)
func TestComparison_NativeLabels(t *testing.T) {
	t.Parallel()
	left := []Doc{ncm("hello", "greeting", "hola"), ncm("other", "k", "v")}
	right := []Doc{ncm("hello", "greeting", "hi"), ncm("other", "k", "v")}

	cases := []struct {
		format   Format
		contains []string
	}{
		{FormatGitHub, []string{"@@ data.greeting @@", "# v1/ConfigMap/apps/hello", "- hola", "+ hi"}},
		{FormatGitea, []string{"@@ data.greeting @@", "= v1/ConfigMap/apps/hello"}},
		{FormatGitLab, []string{"= data.greeting", "= v1/ConfigMap/apps/hello"}},
		{FormatHuman, []string{"v1/ConfigMap/apps/hello", "data.greeting"}},
		{FormatBrief, []string{"detected"}},
		{"", []string{"v1/ConfigMap/apps/hello", "data.greeting"}}, // default = human
	}
	for _, tc := range cases {
		name := cmp.Or(string(tc.format), "default")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, _, err := renderDocuments(left, right, new(Options{Format: tc.format}))
			assert.FatalIf(t, err != nil, "renderDocuments: %v", err)
			s := string(out)
			assert.ErrorIf(
				t,
				strings.Contains(s, "Child:") || strings.Contains(s, "HelmRelease:"),
				"native output must not carry the flate parent header:\n%s",
				s,
			)
			for _, want := range tc.contains {
				assert.ErrorIf(t, !strings.Contains(s, want), "%s output missing %q:\n%s", tc.format, want, s)
			}
		})
	}
}

func TestComparison_NoChange(t *testing.T) {
	t.Parallel()
	d := ncm("hello", "k", "v")
	out, _, err := renderDocuments([]Doc{d}, []Doc{d}, new(Options{Format: FormatGitHub}))
	assert.FatalIf(t, err != nil, "renderDocuments: %v", err)
	assert.ErrorIf(t, len(out) != 0, "no-change should render empty, got:\n%s", out)
}

func TestComparison_UnsupportedFormat(t *testing.T) {
	t.Parallel()
	d := ncm("hello", "k", "v")
	out, _, err := renderDocuments([]Doc{d}, nil, new(Options{Format: "bogus"}))
	assert.ErrorIf(
		t,
		err == nil || err.Error() != `unsupported diff format "bogus"` || out != nil,
		"renderDocuments = %q, %v; want nil bytes and exact unsupported-format error",
		out,
		err,
	)
	d.Manifest["bad"] = func() {}
	for _, tc := range []struct {
		format Format
		prefix string
	}{
		{FormatHuman, "marshal from: "},
		{FormatGitHub, "marshal from: "},
		{FormatBrief, "marshal from: "},
		{FormatGitLab, "marshal from: "},
		{FormatGitea, "marshal from: "},
		{FormatDiff, "marshal: "},
		{FormatHTML, "marshal: "},
		{FormatJSON, "marshal: "},
		{Format("bogus"), "unsupported diff format"},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			t.Parallel()
			out, warnings, err := renderDocuments([]Doc{d, d}, nil, new(Options{
				Format:     tc.format,
				Suppressed: []Suppression{{Parent: helmReleaseParent(), Side: sideCurrent, Reason: "chart not ready"}},
			}))
			assert.FatalIf(t, len(warnings) != 1, "formatter error lost discovered warnings: %+v", warnings)
			categories := map[string]bool{}
			for _, warning := range warnings {
				categories[warning.Category] = true
			}
			assert.Diff(t, categories, map[string]bool{manifest.WarnDuplicateDocument: true})
			assert.FatalIf(
				t,
				err == nil || !strings.HasPrefix(err.Error(), tc.prefix) || out != nil,
				"renderDocuments = %q, %v; want nil bytes and %s error",
				out,
				err,
				tc.prefix,
			)
			if tc.format != Format("bogus") {
				_, wrapped := errors.AsType[*json.UnsupportedTypeError](err)
				assert.FatalIf(t, !wrapped, "%s error lost its JSON cause: %v", tc.format, err)
			}
		})
	}
}

// ndeploy builds an apiVersion-bearing Deployment whose pod template lists
// the named containers in order, so dyff's K8s entity detection matches
// list entries by container name.
func ndeploy(order ...string) []Doc {
	img := map[string]string{"nginx": "nginx:1.20", "sidecar": "envoy:1.30", "init": "busybox:1.36"}
	containers := make([]corev1.Container, 0, len(order))
	for _, n := range order {
		containers = append(containers, corev1.Container{Name: n, Image: img[n]})
	}
	return []Doc{
		{
			Manifest: manifesttest.Document(
				&appsv1.Deployment{
					Name:      "x",
					Namespace: "ns",
					Spec: appsv1.DeploymentSpec{
						Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: containers}},
					},
				},
			),
		},
	}
}

// TestComparison_ContainerReorder locks the K8s-aware payoff: reordering
// containers by name yields an `⇆ order changed` marker, NOT a wall of
// per-line value churn like a text diff would.
func TestComparison_ContainerReorder(t *testing.T) {
	t.Parallel()
	out, _, err := renderDocuments(
		ndeploy("nginx", "sidecar", "init"),
		ndeploy("init", "nginx", "sidecar"),
		new(Options{Format: FormatGitHub}),
	)
	assert.NoError(t, err)
	s := string(out)
	assert.ErrorIf(t, !strings.Contains(s, "order changed"), "expected 'order changed' marker; got:\n%s", s)
	// dyff matched by container name and saw the values were identical,
	// so no image-value churn should appear.
	assert.ErrorIf(t, strings.Contains(s, "image:"), "reorder produced spurious image-value churn:\n%s", s)
}

// TestComparison_ContainerByNameImageChange complements the reorder test:
// a named container's image change is reported at the by-name path, not
// by array index.
func TestComparison_ContainerByNameImageChange(t *testing.T) {
	t.Parallel()
	mk := func(image string) []Doc {
		return []Doc{
			{
				Manifest: manifesttest.Document(
					&appsv1.Deployment{
						Name:      "x",
						Namespace: "ns",
						Spec: appsv1.DeploymentSpec{
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{
										{Image: image, Name: "nginx"},
										{Image: "envoy:1.30", Name: "sidecar"},
									},
								},
							},
						},
					},
				),
			},
		}
	}
	out, _, err := renderDocuments(mk("nginx:1.20"), mk("nginx:1.21"), new(Options{Format: FormatGitHub}))
	assert.NoError(t, err)
	s := string(out)
	assert.ErrorIf(
		t,
		!strings.Contains(s, "containers.nginx.image"),
		"expected by-name path (containers.nginx.image); got:\n%s",
		s,
	)
	assert.ErrorIf(
		t,
		!strings.Contains(s, "- nginx:1.20") || !strings.Contains(s, "+ nginx:1.21"),
		"expected image value change lines; got:\n%s",
		s,
	)
}

// TestComparison_RenameNoFileLevelOrderChange locks the changeset fix: renaming
// ONE resource (a remove of the old identity + an add of the new) keeps the
// document COUNT equal, which makes dyff raise a file-level "order changed" note
// listing every document — dragging untouched neighbors into a localized diff.
// flate emits documents in a deterministic sorted order, so that note is always
// an artifact of the add/remove (already reported) and is filtered out. The
// rename itself must still surface; the unchanged neighbors must not.
func TestComparison_RenameNoFileLevelOrderChange(t *testing.T) {
	t.Parallel()
	// Equal count on both sides (3 == 3) is what arms dyff's order check; the
	// middle doc is renamed, the neighbors are byte-identical.
	left := []Doc{ncm("aaa", "k", "v"), ncm("plex", "k", "v"), ncm("zzz", "k", "v")}
	right := []Doc{ncm("aaa", "k", "v"), ncm("plex2", "k", "v"), ncm("zzz", "k", "v")}
	for _, style := range []Format{FormatHuman, FormatGitHub} {
		out, _, err := renderDocuments(left, right, new(Options{Format: style}))
		assert.FatalIf(t, err != nil, "%s: %v", style, err)
		s := string(out)
		assert.ErrorIf(
			t,
			!strings.Contains(s, "plex2"),
			"%s: the rename must surface (added plex2); got:\n%s",
			style,
			s,
		)
		assert.ErrorIf(
			t,
			strings.Contains(s, "order changed"),
			"%s: a localized rename must not emit a file-level 'order changed':\n%s",
			style,
			s,
		)
		assert.ErrorIf(
			t,
			strings.Contains(s, "aaa") || strings.Contains(s, "zzz"),
			"%s: untouched neighbors must not be dragged into the diff:\n%s",
			style,
			s,
		)
	}
}
