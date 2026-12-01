package fluxgen

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

func TestSpec_WriteHistory(t *testing.T) {
	t.Parallel()
	for _, seed := range SingleSeeds() {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			spec := Generate(seed, Single)
			dir := spec.Write(t)
			_, err := os.Stat(filepath.Join(dir, "expect"))
			assert.FatalIf(
				t,
				!errors.Is(err, fs.ErrNotExist),
				"expect directory exists or is inaccessible: %v",
				err,
			)
			scenario := testfixture.PrepareGenerated(t, dir)
			fixture := scenario.Materialize(t, CaseName)
			trees := fixtureTrees{
				base:  spec.Files(Base),
				head:  spec.Files(Head),
				mode:  spec.Mode,
				exits: spec.Exits,
			}
			want := []string{"build", "test", "diff", "images", "noop"}
			for range 2 {
				fixture.StartReplay(t)
				steps := replayTrees(t, &spec, fixture, trees)
				if diff := cmp.Diff(want, steps); diff != "" {
					t.Fatalf("unexpected invocation order (-want +got):\n%s", diff)
				}
			}
		})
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
		case "diff", "images", "noop":
			compareTrees(t, fixture, &step, trees)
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

	for seed := range uint64(256) {
		spec := Generate(seed, Single)
		if spec.Feature != Component || spec.Edit.Kind != EditInput || spec.Edit.MissingInput {
			continue
		}
		const input = "components/shared/input.yaml"
		before, inBase := spec.Files(Base)[input]
		after, inHead := spec.Files(Head)[input]
		assert.FatalIf(t, !inBase || !inHead, "seed %d: component input missing from base or head", seed)
		assert.FatalIf(t, before == after, "seed %d: component input did not change", seed)
		assert.Equal(t, spec.Exits, Exits{})
		return
	}
	t.Fatal("no successful Single Component input edit found")
}

func TestSpec_ComponentOwnerFailure(t *testing.T) {
	t.Parallel()
	spec := Generate(174, Single)
	owner := spec.Owners[spec.Subject]
	base, head := spec.Files(Base), spec.Files(Head)
	input := "components/shared/input.yaml"
	assert.FatalIf(t, base[input] == "", "component input is missing from base")
	_, exists := head[input]
	assert.FatalIf(t, exists, "component input is still present in head")
	assert.Equal(t, head[owner.Path+"/"+kustFile], base[owner.Path+"/"+kustFile])
	peer := spec.Owners[spec.Peer]
	assert.Equal(t, head[peer.Path+"/"+peer.Workload.File], base[peer.Path+"/"+peer.Workload.File])
}
