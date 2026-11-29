package harness

import (
	"slices"
	"testing"
)

// Check compares both complete replays with the authored result and with each other.
func (c *Case) Check(t *testing.T) {
	t.Helper()
	want := c.Want(t)
	first, second := c.Run(t), c.Run(t)
	CheckResults(t, want, first)
	CheckResults(t, want, second)
	if !slices.Equal(first, second) {
		t.Fatal("complete result sequences differ")
	}
}

// CheckResults compares every declared result in order.
func CheckResults(t *testing.T, want, got []Result) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("result count: want %d, got %d", len(want), len(got))
	}
	for i, result := range got {
		if result.Step != want[i].Step || result.Code != want[i].Code {
			t.Fatalf("result %d: want step %q exit %d, got step %q exit %d\nstdout %q\nstderr %q",
				i, want[i].Step, want[i].Code, result.Step, result.Code, result.Stdout, result.Stderr)
		}
		assertStream(t, result.Step+" stdout", want[i].Stdout, result.Stdout)
		assertStream(t, result.Step+" stderr", want[i].Stderr, result.Stderr)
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
