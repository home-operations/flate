package change

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/fstest"

	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6/plumbing"
	"golang.org/x/sync/errgroup"

	"github.com/home-operations/flate/internal/engine/source/gittree"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func admitTestSource(t *testing.T, input *store.SourceArtifact) *store.SourceArtifact {
	t.Helper()
	view, _, err := gittree.New(t.Context(), nil, plumbing.ZeroHash,
		gittree.ViewOptions{Mode: gittree.Source, Current: input.FS})
	assert.NoError(t, err)
	return input.WithSourceView(view)
}

//nolint:paralleltest // The test calls a helper that changes process-global state.
func TestDetect_FluxIgnoreRules(t *testing.T) {
	t.Setenv("PATH", "")
	cases := []struct {
		name                      string
		before, after             map[string]string
		want                      []string
		nestedBefore, nestedAfter bool
	}{
		{
			name:   "file_to_directory",
			before: map[string]string{"entry": "old"},
			after:  map[string]string{"entry/child": "new"},
			want:   []string{"entry", "entry/child"},
		},
		{
			name:   "dot_file",
			before: map[string]string{".envrc": "old"},
			after:  map[string]string{".envrc": "new"},
			want:   []string{".envrc"},
		},
		{
			name:   "dot_directory",
			before: map[string]string{"apps/.overlays/patch.yaml": "old"},
			after:  map[string]string{"apps/.overlays/patch.yaml": "new"},
			want:   []string{"apps/.overlays/patch.yaml"},
		},
		{
			name:   "vendor",
			before: map[string]string{"vendor/file.yaml": "old"},
			after:  map[string]string{"vendor/file.yaml": "new"},
			want:   []string{"vendor/file.yaml"},
		},
		{
			name:   "node_modules",
			before: map[string]string{"node_modules/file.yaml": "old"},
			after:  map[string]string{"node_modules/file.yaml": "new"},
			want:   []string{"node_modules/file.yaml"},
		},
		{
			name:   "sops_defaults",
			before: map[string]string{"apps/.sops.yaml": "old"},
			after:  map[string]string{"apps/.sops.yaml": "new"},
		},
		{
			name:   "ci_defaults",
			before: map[string]string{".github/workflows/ci.yaml": "old"},
			after:  map[string]string{".github/workflows/ci.yaml": "new"},
		},
		{
			name:   "extension_defaults",
			before: map[string]string{"image.png": "old"},
			after:  map[string]string{"image.png": "new"},
		},
		{
			name:   "vcs_defaults",
			before: map[string]string{".gitignore": "old", ".gitmodules": "old", ".gitattributes": "old"},
			after:  map[string]string{".gitignore": "new", ".gitmodules": "new", ".gitattributes": "new"},
		},
		{
			name:   "sourceignore_edit",
			before: map[string]string{".sourceignore": "# old\n"},
			after:  map[string]string{".sourceignore": "# new\n"},
			want:   []string{".sourceignore"},
		},
		{
			name:   "excluded_on_both_sides",
			before: map[string]string{".sourceignore": "skip.yaml\n", "skip.yaml": "old"},
			after:  map[string]string{".sourceignore": "skip.yaml\n", "skip.yaml": "new"},
		},
		{
			name:   "one_sided_pattern",
			before: map[string]string{"file.yaml": "same"},
			after:  map[string]string{".sourceignore": "file.yaml\n", "file.yaml": "same"},
			want:   []string{".sourceignore", "file.yaml"},
		},
		{
			name:   "one_sided_pattern_edit",
			before: map[string]string{"file.yaml": "old"},
			after:  map[string]string{".sourceignore": "file.yaml\n", "file.yaml": "new"},
			want:   []string{".sourceignore", "file.yaml"},
		},
		{
			name:   "pattern_only_before_file_absent_after",
			before: map[string]string{".sourceignore": "x.yaml\n", "x.yaml": "old"},
			after:  map[string]string{},
			want:   []string{".sourceignore"},
		},
		{
			name:   "pattern_removed_file_kept",
			before: map[string]string{".sourceignore": "x.yaml\n", "x.yaml": "same"},
			after:  map[string]string{"x.yaml": "same"},
			want:   []string{".sourceignore", "x.yaml"},
		},
		{
			name: "nested_reinclude",
			before: map[string]string{
				".sourceignore":  "apps/*\n!apps/keep.yaml\n",
				"apps/drop.yaml": "old",
				"apps/keep.yaml": "old",
			},
			after: map[string]string{
				".sourceignore":  "apps/*\n!apps/keep.yaml\n",
				"apps/drop.yaml": "new",
				"apps/keep.yaml": "new",
			},
			want: []string{"apps/keep.yaml"},
		},
		{
			name: "reinclude_under_excluded_dir",
			before: map[string]string{
				".sourceignore":    "vendor/\n!vendor/keep.yaml\n",
				"vendor/drop.yaml": "old",
				"vendor/keep.yaml": "old",
			},
			after: map[string]string{
				".sourceignore":    "vendor/\n!vendor/keep.yaml\n",
				"vendor/drop.yaml": "new",
				"vendor/keep.yaml": "new",
			},
			want: []string{"vendor/keep.yaml"},
		},
		{
			name: "reinclude_via_nested_sourceignore",
			before: map[string]string{
				".sourceignore":     "sub/\n",
				"sub/.sourceignore": "!keep.yaml\n",
				"sub/drop.yaml":     "old",
				"sub/keep.yaml":     "old",
			},
			after: map[string]string{
				".sourceignore":     "sub/\n",
				"sub/.sourceignore": "!keep.yaml\n",
				"sub/drop.yaml":     "new",
				"sub/keep.yaml":     "new",
			},
			want: []string{"sub/keep.yaml"},
		},
		{
			name:   "nested_sourceignore",
			before: map[string]string{"apps/.sourceignore": "skip.yaml\n", "apps/skip.yaml": "old"},
			after:  map[string]string{"apps/.sourceignore": "skip.yaml\n", "apps/skip.yaml": "new"},
		},
		{
			name:   "user_patterns_replace_defaults",
			before: map[string]string{".sourceignore": "skip.yaml\n", ".sops.yaml": "old"},
			after:  map[string]string{".sourceignore": "skip.yaml\n", ".sops.yaml": "new"},
			want:   []string{".sops.yaml"},
		},
		{
			name:         "baseline_nested_ignore_rules",
			nestedBefore: true,
			before:       map[string]string{".sourceignore": "*.tmp\n"},
			after:        map[string]string{"image.png": "current"},
			want:         []string{".sourceignore"},
		},
		{
			name:        "current_nested_ignore_rules",
			nestedAfter: true,
			before:      map[string]string{"image.png": "baseline"},
			after:       map[string]string{".sourceignore": "*.tmp\n"},
			want:        []string{".sourceignore"},
		},
		{
			name:   "excluded_add_delete",
			before: map[string]string{".github/old.yaml": "old"},
			after:  map[string]string{".github/new.yaml": "new"},
		},
	}
	for _, tc := range cases {
		t.Run(
			tc.name,
			func(t *testing.T) { testDetectFluxIgnoreRulesCase(t, &tc) },
		)
	}
}

func TestDetect_GitlinkFile(t *testing.T) {
	t.Setenv("PATH", "")
	before, after := t.TempDir(), t.TempDir()
	for _, rel := range []string{".git", "apps/.git", "apps/nested/.git/config"} {
		testutil.WriteFile(t, before, rel, "old")
		testutil.WriteFile(t, after, rel, "new")
	}
	testutil.WriteFile(t, before, "links/keep.yaml", "same")
	testutil.WriteFile(t, after, "links/keep.yaml", "same")

	{
		err := os.Symlink("old", filepath.Join(before, "links", ".git"))
		assert.FatalIf(t, err != nil, "%v", err)
	}

	{
		err := os.Symlink("new", filepath.Join(after, "links", ".git"))
		assert.FatalIf(t, err != nil, "%v", err)
	}

	for _, roots := range [][2]string{{before, after}, {after, before}} {
		for _, wrapped := range []bool{false, true} {
			inputs := []*store.SourceArtifact{testInput(roots[0]), testInput(roots[1])}
			if wrapped {
				for _, input := range inputs {
					view, _, err := gittree.New(
						t.Context(),
						nil,
						plumbing.ZeroHash,
						gittree.ViewOptions{Mode: gittree.Direct, Current: input.FS},
					)
					assert.NoError(t, err)
					input.FS = view
				}
			}
			got, err := Detect(
				t.Context(),
				admitTestSource(t, inputs[0]),
				admitTestSource(t, inputs[1]),
				DetectConfig{},
			)

			assert.FatalIf(t, err != nil, "%v", err)

			assert.Equal(t, got.Len(), 0)
		}
	}
}

func TestDetect_NestedOppositeRoot(t *testing.T) {
	t.Setenv("PATH", "")
	outer := t.TempDir()
	inner := filepath.Join(outer, "baseline")
	testutil.WriteFile(t, outer, "same.yaml", "same")
	testutil.WriteFile(t, inner, "same.yaml", "same")
	testutil.WriteFile(t, outer, "mod.yaml", "old")
	testutil.WriteFile(t, inner, "mod.yaml", "new")
	for _, roots := range [][2]string{{outer, inner}, {inner, outer}} {
		got, err := Detect(t.Context(), testInput(roots[0]), testInput(roots[1]), DetectConfig{})

		assert.FatalIf(t, err != nil, "%v", err)

		assert.Diff(t, got.Paths(), []string{"mod.yaml"})
	}
}

func TestQualify_CheckoutAlias(t *testing.T) {
	t.Parallel()
	changed := []string{"mod.yaml"}
	both := []string{"baseline/extra.yaml", "mod.yaml"}
	for _, tc := range []struct {
		name                 string
		visible, nestedAlias bool
		raw, qualified       []string
	}{
		{name: "absent nested checkout", raw: changed, qualified: changed},
		{name: "alias exposes checkout", visible: true, raw: changed, qualified: both},
		{name: "alias excludes checkout", visible: true, nestedAlias: true, raw: both, qualified: changed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			alias := (&manifest.GitRepository{Namespace: "apps", Name: "cluster"}).Named()
			pair := SourcePair{Stores: [2]*store.Store{store.New(), store.New()}}
			var inputs [2]*store.SourceArtifact
			for side, mount := range []string{root, filepath.Join(root, "baseline")} {
				aliasRoot := t.TempDir()
				if tc.nestedAlias {
					mount, aliasRoot = aliasRoot, mount
				}
				files := fstest.MapFS{"mod.yaml": {Data: []byte(strconv.Itoa(side))}}
				if side == 0 && tc.visible {
					files["baseline/extra.yaml"] = &fstest.MapFile{}
				}
				input := admitTestSource(t, &store.SourceArtifact{
					Provider: store.ProviderInput, LocalPath: mount, FS: files,
				})
				inputs[side] = input
				pair.Stores[side].SetArtifact(manifest.BootstrapSourceID, input)
				pair.Stores[side].SetArtifact(alias, &store.SourceArtifact{
					Provider: store.ProviderAlias, LocalPath: aliasRoot, FS: input.FS,
				})
			}
			raw, err := Detect(t.Context(), inputs[0], inputs[1], DetectConfig{})
			assert.NoError(t, err)
			assert.Diff(t, raw.Paths(), tc.raw)
			work := &manifest.WorkRecorder{}
			qualified, err := Qualify(t.Context(), raw, pair, work.Scope())
			assert.NoError(t, err)
			delta, _, _ := qualified.ForSource(alias)
			assert.Diff(t, delta.Paths(), tc.qualified)
			var visits uint64
			for _, record := range work.Scope().Snapshot(0).Normalize() {
				visits += record.Counts.FileEntries
			}
			assert.Equal(t, visits != 0, tc.visible)
		})
	}
}

func TestDetect_Concurrent(t *testing.T) {
	t.Parallel()
	for _, concurrency := range []int{2, 4} {
		t.Run(strconv.Itoa(concurrency), func(t *testing.T) {
			t.Parallel()
			testDetectConcurrentCase(t, &concurrency)
		},
		)
	}
}

func TestDetect_CapturedSidePolicies(t *testing.T) {
	t.Parallel()
	var inputs [2]*store.SourceArtifact
	var counts [2]*countedPolicyFS
	for i, rules := range []string{"*.tmp\n", "discard.tmp\n"} {
		files := fstest.MapFS{
			".sourceignore":        {Data: []byte(rules)},
			"discard.tmp":          {Data: []byte("same")},
			"keep.tmp":             {Data: []byte("same")},
			"nested/.sourceignore": {Data: []byte("hidden.yaml\n")},
			"nested/hidden.yaml":   {Data: []byte("same")},
		}
		counts[i] = &countedPolicyFS{FS: files}
		input, _, err := gittree.New(
			t.Context(),
			nil,
			plumbing.ZeroHash,
			gittree.ViewOptions{Mode: gittree.Direct, Current: counts[i]},
		)
		assert.NoError(t, err)
		assert.Equal(t, counts[i].reads.Load(), int64(0))
		inputs[i] = admitTestSource(t, &store.SourceArtifact{LocalPath: t.TempDir(), FS: input})
		assert.Equal(t, counts[i].reads.Load(), int64(2))
	}
	var g errgroup.Group
	for i := range 2 {
		g.Go(func() error {
			config := DetectConfig{}
			if i == 1 {
				config.Candidates = map[string]bool{".sourceignore": false}
			}
			got, err := Detect(t.Context(), inputs[0], inputs[1], config)
			if err != nil {
				return err
			}
			if !slices.Equal(got.Paths(), []string{".sourceignore", "keep.tmp"}) {
				return fmt.Errorf("changed paths = %v", got.Paths())
			}
			return nil
		})
	}
	assert.NoError(t, g.Wait())
	for i, input := range inputs {
		assert.Equal(t, counts[i].reads.Load(), int64(2))
		_, err := fs.Stat(input.FS, "keep.tmp")
		assert.Equal(t, err == nil, i == 1)
		assert.Equal(t, counts[i].reads.Load(), int64(2))
	}
}

type countedPolicyFS struct {
	fs.FS

	reads atomic.Int64
}

func (f *countedPolicyFS) ReadFile(name string) ([]byte, error) {
	if filepath.Base(name) == ".sourceignore" {
		f.reads.Add(1)
	}
	return fs.ReadFile(f.FS, name)
}

func testDetectFluxIgnoreRulesCase(t *testing.T, testCaseInput *struct {
	name string

	before       map[string]string
	after        map[string]string
	want         []string
	nestedBefore bool
	nestedAfter  bool
},
) {
	t.Helper()
	before, after := t.TempDir(), t.TempDir()
	if testCaseInput.nestedBefore {
		before = filepath.Join(after, "baseline")
	}
	if testCaseInput.nestedAfter {
		after = filepath.Join(before, "current")
	}
	for rel, body := range testCaseInput.before {
		testutil.WriteFile(t, before, rel, body)
	}
	for rel, body := range testCaseInput.after {
		testutil.WriteFile(t, after, rel, body)
	}
	for _, reverse := range []bool{false, true} {
		left, right := before, after
		if reverse {
			left, right = after, before
		}
		for _, admitted := range []bool{false, true} {
			inputs := []*store.SourceArtifact{testInput(left), testInput(right)}
			if admitted {
				for _, input := range inputs {
					view, _, err := gittree.New(
						t.Context(),
						nil,
						plumbing.ZeroHash,
						gittree.ViewOptions{
							Mode:     gittree.Direct,
							Worktree: osfs.New(input.LocalPath, osfs.WithBoundOS()),
						},
					)
					assert.NoError(t, err)
					input.FS = view
				}
			}
			inputs[0] = gittree.ExcludeDirectory(inputs[0], inputs[1].LocalPath)
			inputs[1] = gittree.ExcludeDirectory(inputs[1], inputs[0].LocalPath)
			got, err := Detect(
				t.Context(),
				admitTestSource(t, inputs[0]),
				admitTestSource(t, inputs[1]),
				DetectConfig{},
			)

			assert.FatalIf(t, err != nil, "%v", err)

			assert.Diff(t, got.Paths(), testCaseInput.want)
		}
	}
}

func testDetectConcurrentCase(t *testing.T, testCaseInput *int,
) {
	t.Helper()

	before, after := t.TempDir(), t.TempDir()
	want := make([]string, 0, 100)
	for i := range 100 {
		rel := fmt.Sprintf("apps/app-%03d/config.yaml", i)
		testutil.WriteFile(t, before, rel, "old")
		testutil.WriteFile(t, after, rel, "new")
		want = append(want, rel)
	}
	var g errgroup.Group
	for range *testCaseInput {
		g.Go(func() error {
			got, err := Detect(t.Context(), testInput(before), testInput(after), DetectConfig{})
			if err != nil {
				return err
			}
			if paths := got.Paths(); !slices.Equal(paths, want) {
				return fmt.Errorf("paths = %v, want %v", paths, want)
			}
			return nil
		})
	}

	{
		err := g.Wait()
		assert.FatalIf(t, err != nil, "%v", err)
	}
}
