package harness

import (
	"slices"
	"testing"
)

// Check returns the first replay for cross-case assertions after both replays pass.
func (c *Case) Check(t *testing.T, flags ...string) []Result {
	t.Helper()
	return c.check(t, flags, nil)
}

// CheckWithSparseGit requires byte-identical results across the two Git transports.
func (c *Case) CheckWithSparseGit(t *testing.T, endpoint string, witnesses map[string]string) []Result {
	t.Helper()
	return c.check(t, nil, func() { c.UseSparseGit(t, endpoint, witnesses) })
}

func (c *Case) check(t *testing.T, flags []string, between func()) []Result {
	t.Helper()
	first := c.run(t, flags, firstReplay)
	if between != nil {
		between()
	}
	second := c.run(t, flags, deterministicReplay)
	if !slices.Equal(first, second) {
		t.Fatalf("fixture %q case %q: complete replay results differ\nfirst %#v\nsecond %#v",
			c.scenario, c.fixture.Plan.Name, first, second)
	}
	want := c.expectations(t)
	streams := !c.fixture.Generated()
	checkResults(t, want, first, streams)
	checkResults(t, want, second, streams)
	t.Logf("fixture replay pair %s/%s", c.scenario, c.fixture.Plan.Name)
	return first
}

// CheckResults compares every declared result in order.
func CheckResults(t *testing.T, want, got []Result) {
	t.Helper()
	checkResults(t, want, got, true)
}

func checkResults(t *testing.T, want, got []Result, streams bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("result count: want %d, got %d", len(want), len(got))
	}
	for i, result := range got {
		if result.Step != want[i].Step || result.Code != want[i].Code {
			t.Fatalf("result %d: want step %q exit %d, got step %q exit %d\nstdout %q\nstderr %q",
				i, want[i].Step, want[i].Code, result.Step, result.Code, result.Stdout, result.Stderr)
		}
		if streams {
			assertStream(t, result.Step+" stdout", want[i].Stdout, result.Stdout)
			assertStream(t, result.Step+" stderr", want[i].Stderr, result.Stderr)
		}
	}
}

func assertStream(t *testing.T, stream, want, got string) {
	t.Helper()
	if want == got {
		return
	}
	offset := 0
	for offset < min(len(want), len(got)) && want[offset] == got[offset] {
		offset++
	}
	const before, after = 80, 400
	start := max(0, offset-before)
	t.Fatalf("%s differs at byte %d (lengths %d/%d):\nwant %q\ngot  %q",
		stream, offset, len(want), len(got),
		want[start:min(len(want), offset+after)], got[start:min(len(got), offset+after)])
}
