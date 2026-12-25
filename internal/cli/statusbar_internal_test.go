package cli

import (
	"regexp"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	tea "charm.land/bubbletea/v2"

	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

var ansiRE = regexp.MustCompile("\x1b\\[[0-9;]*m")

// visibleLen counts the runes a frame actually occupies on screen — ANSI color
// codes are zero-width and must not count against the terminal budget.
func visibleLen(s string) int { return len([]rune(ansiRE.ReplaceAllString(s, ""))) }

func inflightModel(color bool, names ...string) barModel {
	m := newBarModel(color)
	for _, n := range names {
		m.events.publish(
			testutil.KustomizationID("ns", n),
			store.StatusPending,
			time.Now(),
			testutil.KustomizationID("ns", n).Name,
		)
	}
	m.drainEvents()
	return m
}

// TestView_FitsWidth: the frame never exceeds the terminal width at any size, so
// Bubble Tea's inline renderer never wraps (a wrap would break the sticky line).
func TestView_FitsWidth(t *testing.T) {
	t.Parallel()
	for _, width := range []int{1, 3, 8, 20, 40, 80, 200} {
		for _, color := range []bool{false, true} {
			m := inflightModel(color, "alpha", "bravo", "charlie", "delta", "echo")
			m.done, m.total, m.width = 42, 86, width
			got := m.View().Content
			{
				vl := visibleLen(got)
				assert.ErrorIf(t, vl > width, "width=%d color=%v: visible len %d > width (%q)", width, color, vl, got)
			}
		}
	}
}

// TestView_PlainNoColor: with color off the frame carries no escape codes and
// shows the counts + in-flight names.
func TestView_PlainNoColor(t *testing.T) {
	t.Parallel()
	m := inflightModel(false, "plex")
	m.done, m.total, m.width = 3, 10, 80
	got := m.View().Content
	assert.ErrorIf(t, strings.Contains(got, "\x1b"), "color=false leaked an escape code: %q", got)
	for _, want := range []string{"[3/10]", "plex"} {
		assert.ErrorIf(t, !strings.Contains(got, want), "frame %q missing %q", got, want)
	}
}

// TestView_ColorInvisibleToWidth: the same content fits the same width whether
// colorized or not — codes don't consume columns.
func TestView_ColorInvisibleToWidth(t *testing.T) {
	t.Parallel()
	plain := inflightModel(false, "plex")
	plain.done, plain.total, plain.width = 3, 10, 40
	color := inflightModel(true, "plex")
	color.done, color.total, color.width = 3, 10, 40

	pc, cc := plain.View().Content, color.View().Content
	if visibleLen(pc) != visibleLen(cc) {
		t.Errorf("visible lengths differ: plain=%d color=%d", visibleLen(pc), visibleLen(cc))
	}
	assert.ErrorIf(t, !strings.Contains(cc, "\x1b"), "color frame carries no ANSI styling: %q", cc)
}

// TestModel_FinishVanishes: finishMsg sets the bar to render an empty frame
// (clearing the line so it vanishes) and returns the quit command.
func TestModel_FinishVanishes(t *testing.T) {
	t.Parallel()
	m := inflightModel(false, "a")
	m.done, m.total = 1, 1
	updated, cmd := m.Update(finishMsg{})
	{
		c := updated.View().Content
		assert.ErrorIf(t, c != "", "finished view should be empty, got %q", c)
	}
	assert.FatalIf(t, cmd == nil, "%v", "finishMsg should return a quit command")
	if _, ok := cmd().(tea.QuitMsg); !ok {
		t.Errorf("finishMsg should quit; got cmd msg %T", cmd())
	}
}

// TestModel_InitTicks: Init kicks off the spinner animation.
func TestModel_InitTicks(t *testing.T) {
	t.Parallel()
	assert.ErrorIf(t, newBarModel(false).Init() == nil, "%v", "Init should return the spinner tick command")
}

// TestModel_WindowSize: a resize updates the width used for truncation.
func TestModel_WindowSize(t *testing.T) {
	t.Parallel()
	m := newBarModel(false)
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120})
	{
		w := updated.(barModel).width
		assert.ErrorIf(t, w != 120, "width = %d, want 120", w)
	}
}

func TestSummarizeInflight(t *testing.T) {
	t.Parallel()
	cases := []struct {
		names []string
		max   int
		want  string
	}{
		{nil, 2, ""},
		{[]string{"a"}, 2, "a"},
		{[]string{"a", "b"}, 2, "a, b"},
		{[]string{"a", "b", "c"}, 2, "a, b +1"},
		{[]string{"a", "b", "c", "d", "e"}, 2, "a, b +3"},
	}
	for _, c := range cases {
		{
			got := summarizeInflight(c.names, c.max)
			assert.ErrorIf(t, got != c.want, "summarizeInflight(%v, %d) = %q, want %q", c.names, c.max, got, c.want)
		}
	}
}

func TestModel_Counts(t *testing.T) {
	t.Parallel()
	m := newBarModel(false)
	a, b, s := testutil.KustomizationID(
		"ns",
		"a",
	), testutil.KustomizationID(
		"ns",
		"b",
	), testutil.KustomizationID(
		"ns",
		"suspended",
	)
	m.events.publish(a, store.StatusPending, time.Now(), a.Name)
	m.events.publish(b, store.StatusPending, time.Now(), b.Name)
	m.events.publish(a, store.StatusReady, time.Now(), a.Name)
	m.events.publish(b, store.StatusFailed, time.Now(), b.Name)
	m.events.publish(s, store.StatusReady, time.Now(), s.Name)

	m.drainEvents()
	assert.ErrorIf(t, m.done != 3 || m.total != 3, "counts: done=%d total=%d; want 3/3", m.done, m.total)
	m.drainEvents()
	{
		got := m.inflightLabels()
		assert.ErrorIf(t, len(got) != 0, "all resources terminal but still in-flight: %v", got)
	}
}

func TestModel_DedupAndInflight(t *testing.T) {
	t.Parallel()
	m := newBarModel(false)
	a := testutil.KustomizationID("ns", "a")
	first := time.Unix(10, 0)
	m.events.publish(a, store.StatusPending, first, a.Name)
	updated, _ := m.Update(m.spinner.Tick())
	m = updated.(barModel)
	assert.Diff(t, m.inflightLabels(), []string{"a"})
	m.events.publish(a, store.StatusPending, first.Add(-time.Second), a.Name)
	m.events.publish(a, store.StatusReady, first.Add(time.Second), a.Name)
	m.events.publish(a, store.StatusReady, first.Add(2*time.Second), a.Name)
	updated, _ = m.Update(m.spinner.Tick())
	m = updated.(barModel)
	assert.Equal(t, m.first[a], first.Add(-time.Second))
	assert.Equal(t, m.total, 1)
	assert.Equal(t, m.done, 1)
	assert.Equal(t, len(m.inflight), 0)
	assert.FatalIf(t, m.events.head.Load() != nil, "%v", "spinner left pending statuses")
}

func TestModel_InflightLabelsFirstSeenOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		names []string
	}{
		{"later first", []string{"alpha", "charlie", "bravo"}},
		{"later last", []string{"bravo", "charlie", "alpha"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := newBarModel(false)
			first := time.Unix(1, 0)
			for _, name := range tc.names {
				observedAt := first
				if name == "alpha" {
					observedAt = first.Add(time.Second)
				}
				m.events.publish(
					testutil.KustomizationID("ns", name),
					store.StatusPending,
					observedAt,
					testutil.KustomizationID("ns", name).Name,
				)
			}
			m.drainEvents()
			assert.Diff(t, m.inflightLabels(), []string{"bravo", "charlie", "alpha"})
		})
	}
}

func TestModel_TracksAdmittedEvents(t *testing.T) {
	t.Parallel()
	m := newBarModel(false)
	boot := manifest.BootstrapSourceID
	chart := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      manifest.KindHelmChart,
		Namespace: "ns",
		Name:      "repo-app-abc1234",
	}
	declared := []manifest.NamedResource{
		testutil.KustomizationID("ns", "declared"),
		{Group: "foreign.example", Kind: chart.Kind, Namespace: chart.Namespace, Name: chart.Name},
		{Group: manifest.SourceDomain, Kind: manifest.KindGitRepository, Namespace: "ns", Name: "ordinary"},
		{Group: boot.Group, Kind: boot.Kind, Namespace: "other", Name: boot.Name},
	}
	ids := append([]manifest.NamedResource{boot, chart}, declared...)

	for _, id := range ids {
		m.events.publish(id, store.StatusPending, time.Now(), id.Name)
	}
	m.drainEvents()
	{
		got := m.inflightLabels()
		assert.FatalIf(t, len(got) != len(ids), "in-flight labels = %v, want %d admitted resources", got, len(ids))
	}
	for _, id := range ids {
		m.events.publish(id, store.StatusReady, time.Now(), id.Name)
	}
	m.drainEvents()
	assert.ErrorIf(
		t,
		m.done != len(ids) || m.total != len(ids),
		"live counts: done=%d total=%d; want %d/%d",
		m.done,
		m.total,
		len(ids),
		len(ids),
	)

	m2 := newBarModel(false)
	m2.events.publish(boot, store.StatusPending, time.Now(), boot.Name)
	m2.events.publish(chart, store.StatusPending, time.Now(), chart.Name)
	m2.drainEvents()
	{
		got := m2.inflightLabels()
		assert.ErrorIf(t, len(got) != 2, "admitted events missing in-flight: %v", got)
	}
}

func TestModel_Elapsed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := newBarModel(false)
		m.drainEvents()
		time.Sleep(500 * time.Millisecond)
		{
			got := m.View().Content
			assert.FatalIf(t, !strings.Contains(got, "0.5s"), "elapsed duration: %q", got)
		}
	})
}
