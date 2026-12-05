package fluxgen

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

func TestSpec_WriteHistory(t *testing.T) {
	t.Parallel()
	single, pair := SingleSeeds(), PairSeeds()
	catalogs := []struct {
		name  string
		tier  Tier
		seeds []uint64
	}{
		{name: "single", tier: Single, seeds: single[:]},
		{name: "pair", tier: Pair, seeds: pair[:]},
	}
	for _, catalog := range catalogs {
		t.Run(catalog.name, func(t *testing.T) {
			t.Parallel()
			for _, seed := range catalog.seeds {
				t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
					t.Parallel()
					spec := Generate(seed, catalog.tier)
					checkHistory(t, &spec)
				})
			}
		})
	}
}

func checkHistory(t *testing.T, spec *Spec) {
	t.Helper()
	dir := spec.Write(t)
	_, err := os.Stat(filepath.Join(dir, "expect"))
	assert.FatalIf(t, !errors.Is(err, fs.ErrNotExist), "expect directory exists or is inaccessible: %v", err)
	scenario := testfixture.PrepareGenerated(t, dir)
	fixture := scenario.Materialize(t, CaseName)
	trees := fixtureTrees{
		base:  spec.Files(Base),
		head:  spec.Files(Head),
		mode:  spec.Mode,
		exits: spec.Exits,
	}
	if spec.Tier == Pair {
		owner := spec.Owners[spec.Edit.Owner]
		ref := "  name: " + owner.Name + "\n  namespace: " + owner.Namespace + "\n"
		for _, files := range []map[string]string{trees.base, trees.head} {
			assert.ErrorIf(t, !slices.ContainsFunc(slices.Collect(maps.Values(files)), func(body string) bool {
				return strings.HasPrefix(body, "apiVersion: kustomize.toolkit.fluxcd.io/v1\nkind: Kustomization\n") &&
					strings.Contains(body, ref)
			}), "scoped owner %s is absent", owner.identity())
		}
	}
	want := []string{"build", "test", "diff", "images", "noop"}
	if spec.Tier == Pair {
		want = slices.Insert(want, 4, "scoped")
	}
	for range 2 {
		fixture.StartReplay(t)
		steps := replayTrees(t, spec, fixture, trees)
		if diff := cmp.Diff(want, steps); diff != "" {
			t.Fatalf("unexpected invocation order (-want +got):\n%s", diff)
		}
	}
}

type fixtureTrees struct {
	base, head map[string]string
	mode       Mode
	exits      Exits
}

func replayTrees(t *testing.T, spec *Spec, fixture *testfixture.Fixture, trees fixtureTrees) []string {
	t.Helper()
	var steps []string
	for _, step := range fixture.Plan.Steps {
		if step.Edit != nil {
			fixture.Edit(t, step)
			continue
		}
		steps = append(steps, step.ID)
		inv := step.Invoke
		assert.Equal(t, inv.Expect.Stdout, "")
		assert.Equal(t, inv.Expect.Stderr, "")
		switch step.ID {
		case "diff", "scoped", "images", "noop":
			expected := trees
			if step.ID == "scoped" {
				owner := spec.Owners[spec.Edit.Owner]
				assert.Diff(
					t,
					inv.Argv[:6],
					[]string{"diff", "ks", owner.Name, "--namespace=" + owner.Namespace, "-o", "json"},
				)
				expected.exits = spec.scopedExits(spec.Edit.Owner)
			}
			assert.Equal(t, inv.Cache.Reset, step.ID == "diff" || step.ID == "noop")
			compareTrees(t, fixture, &step, expected)
		default:
			checkTree(t, fixture.Repo, trees.head)
			assert.Equal(t, *inv.Expect.Code, spec.Exits.ProbeExits[1])
		}
	}
	return steps
}

func compareTrees(t *testing.T, fixture *testfixture.Fixture, step *testfixture.Step, trees fixtureTrees) {
	t.Helper()
	inv := step.Invoke
	input := testfixture.DiffInput{Implicit: inv.ImplicitBase}
	for _, arg := range inv.Argv {
		if entry, ok := strings.CutPrefix(arg, "--path="); ok {
			input.Entry = fixture.Resolve(t, entry, "")
		}
		if revision, ok := strings.CutPrefix(arg, "--base="); ok {
			input.Revision = fixture.Resolve(t, revision, "")
		}
		if original, ok := strings.CutPrefix(arg, "--path-orig="); ok {
			input.Original = fixture.Resolve(t, original, "")
		}
	}
	switch trees.mode {
	case Committed:
		assert.Equal(t, input.Revision, fixture.Resolve(t, "@@commit:base@@", ""))
	case Directories:
		assert.Equal(t, input.Original, fixture.Resolve(t, "@@baseline@@/cluster", ""))
	case Dirty:
		assert.Equal(t, input.Revision+input.Original, "")
		assert.Equal(t, input.Implicit, baseCommit)
	}
	snapshot, err := fixture.DiffSnapshots(t, &input)
	assert.NoError(t, err)
	if step.ID == "noop" {
		trees.head, trees.exits = trees.base, Exits{}
	}
	assert.Equal(t, inv.ProbeExits, trees.exits.ProbeExits)
	assert.Equal(t, *inv.Expect.Code, trees.exits.Diff)
	checkTree(t, filepath.Dir(snapshot.Paths[0]), trees.base)
	checkTree(t, filepath.Dir(snapshot.Paths[1]), trees.head)
}

func checkTree(t *testing.T, root string, want map[string]string) {
	t.Helper()
	got := make(map[string]string)
	err := fs.WalkDir(os.DirFS(root), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if entry.Name() == ".git" {
				return fs.SkipDir
			}
			return nil
		}
		data, err := os.ReadFile(filepath.Join(root, name))
		got[name] = string(data)
		return err
	})
	assert.NoError(t, err)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("tree differs from spec (-want +got):\n%s", diff)
	}
}

func TestSpec_ComponentInputEdit(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		seed  uint64
		exits Exits
	}{
		{name: "changed", seed: 105},
		{name: "removed", seed: 174, exits: Exits{ProbeExits: [2]int{0, 1}, Diff: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := Generate(tc.seed, Single)
			assert.Equal(t, spec.Placements[0].Feature, Component)
			assert.Equal(t, spec.Edit.Kind, EditInput)
			assert.Equal(t, spec.Exits, tc.exits)

			input := componentDir + "/input.yaml"
			base, head := spec.Files(Base), spec.Files(Head)
			before, inBase := base[input]
			after, inHead := head[input]
			assert.Equal(t, inBase, true)
			assert.Equal(t, inHead, tc.exits.Diff == 0)
			assert.FatalIf(t, before == after, "component input did not change")
			delete(base, input)
			delete(head, input)
			if diff := cmp.Diff(base, head); diff != "" {
				t.Fatalf("files other than %s changed (-base +head):\n%s", input, diff)
			}
		})
	}
}
