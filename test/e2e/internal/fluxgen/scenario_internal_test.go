package fluxgen

import (
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestGenerate_ColdDiffWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		seed     uint64
		generate func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty)
		phase    manifest.WorkPhase
		attempts [2]uint64
	}{
		{"removed-import", 9069386350218294856, GenerateEntryReads, manifest.WorkKustomize, [2]uint64{3, 2}},
		{"emitted-chart", 3042844421064424726, GenerateChartReads, manifest.WorkHelm, [2]uint64{1, 1}},
		{"mounted-chart", 3042844421064424730, GenerateChartReads, manifest.WorkHelm, [2]uint64{1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan, want := tc.generate(t, tc.seed)
			steps := plan.Schema.Case.Steps
			diff := steps[len(steps)-1]
			assert.Equal(t, diff.Invoke.Argv[0], diffVerb)
			// Stamped builds can otherwise serve the preceding full builds from disk.
			assert.Equal(t, diff.Invoke.Cache.Reset, true)
			work := want[len(want)-1].Work
			var attempts [2]uint64
			for _, counts := range work.Attempts[tc.phase] {
				for side, n := range counts {
					attempts[side] += n
				}
			}
			assert.Equal(t, attempts, tc.attempts)
		})
	}
}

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
	scenario := testfixture.PrepareGenerated(t, spec.Write(t))
	fixture := scenario.Materialize(t)
	trees := fixtureTrees{
		base:  spec.Files(Base),
		head:  spec.Files(Head),
		entry: spec.Entry,
		mode:  spec.Mode,
		exits: spec.Exits,
	}
	if spec.Tier == Pair {
		owner := spec.Owners[spec.Edit.Owner]
		for _, files := range []map[string]string{trees.base, trees.head} {
			assert.ErrorIf(t, !slices.ContainsFunc(slices.Collect(maps.Values(files)), func(body string) bool {
				var object metav1.PartialObjectMetadata
				return yaml.Unmarshal([]byte(body), &object) == nil && object.Kind == manifest.KindKustomization &&
					object.Name == owner.Name && object.Namespace == owner.Namespace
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
	entry      string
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
		assert.FatalIf(t, inv.Code == nil, "missing exit code for %s", step.ID)
		switch step.ID {
		case "diff", "scoped", "images", "noop":
			expected := trees
			if step.ID == "scoped" {
				owner := spec.Owners[spec.Edit.Owner]
				assert.Diff(
					t,
					inv.Argv[:5],
					[]string{"diff", "ks", owner.Name, "--namespace", owner.Namespace},
				)
				expected.exits = spec.scopedExits(spec.Edit.Owner)
			}
			assert.Equal(t, inv.Cache.Reset, step.ID == "diff" || step.ID == "noop")
			compareTrees(t, fixture, &step, expected)
		default:
			checkTree(t, fixture.Repo, trees.head)
			assert.Equal(t, *inv.Code, spec.Exits.ProbeExits[1])
		}
	}
	return steps
}

func compareTrees(t *testing.T, fixture *testfixture.Fixture, step *testfixture.Step, trees fixtureTrees) {
	t.Helper()
	inv := step.Invoke
	assert.Equal(t, inv.Argv[slices.Index(inv.Argv, "--output")+1], "json")
	assert.Equal(t, slices.Contains(inv.Argv, "--include-removed"), step.ID == "images")
	input := testfixture.DiffInput{
		Implicit: inv.ImplicitBase,
		Entry:    fixture.Resolve(t, inv.Argv[slices.Index(inv.Argv, "--path")+1], ""),
	}
	for _, arg := range inv.Argv {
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
		assert.Equal(t, input.Original, fixture.Resolve(t, path.Join("@@baseline@@", trees.entry), ""))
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
	assert.Equal(t, *inv.Code, trees.exits.Diff)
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

			owner := spec.Owners[spec.Placements[0].Subject]
			base, head := spec.Files(Base), spec.Files(Head)
			var recipe types.Kustomization
			assert.NoError(t, recipe.Unmarshal([]byte(base[path.Join(owner.Path, kustFile)])))
			assert.FatalIf(t, len(recipe.Components) != 1, "expected one component, got %v", recipe.Components)
			dir := path.Join(owner.Path, recipe.Components[0])
			var component types.Kustomization
			assert.NoError(t, component.Unmarshal([]byte(base[path.Join(dir, kustFile)])))
			assert.FatalIf(t, len(component.Resources) != 1, "expected one input, got %v", component.Resources)
			input := path.Join(dir, component.Resources[0])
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
