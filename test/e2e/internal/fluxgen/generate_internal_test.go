package fluxgen

import (
	"encoding/json"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestGenerate_SingleMatrix(t *testing.T) {
	t.Parallel()

	features := make(map[Feature]bool)
	seeds := make(map[uint64]bool)
	var cells [NoOp + 1][Dirty + 1]int
	for _, seed := range SingleSeeds() {
		spec := Generate(seed, Single)
		assert.FatalIf(t, seeds[seed], "duplicate seed %d", seed)
		seeds[seed] = true
		assert.Equal(t, len(spec.Placements), 1)
		features[spec.Placements[0].Feature] = true
		cells[spec.Edit.Kind][spec.Mode]++

		owners := len(spec.Owners)
		if spec.Placements[0].Feature.addsOwner() {
			owners++
		}
		assert.FatalIf(t, owners < 3 || owners > 10, "seed %d: %d owners outside the tier bounds", seed, owners)
	}
	assert.Equal(t, len(seeds), 37)
	for edit := Add; edit <= NoOp; edit++ {
		for mode := Committed; mode <= Dirty; mode++ {
			count := cells[edit][mode]
			want := 2
			if edit == EditInput && mode == Directories {
				want++
			}
			assert.FatalIf(t, count != want, "edit %d and mode %d: got %d seeds, want %d", edit, mode, count, want)
		}
	}
	for feature := RootKS; feature <= Conflict; feature++ {
		assert.FatalIf(t, !features[feature], "uncovered feature %d", feature)
	}
}

func TestGenerate_PairMatrix(t *testing.T) {
	t.Parallel()

	seeds := make(map[uint64]bool)
	features := make(map[Feature]bool)
	edits := make(map[EditKind]bool)
	modes := make(map[Mode]bool)
	for _, seed := range PairSeeds() {
		spec := Generate(seed, Pair)
		assert.FatalIf(t, seeds[seed], "duplicate seed %d", seed)
		seeds[seed] = true
		assert.Equal(t, len(spec.Placements), 2)
		first, second := spec.Placements[0], spec.Placements[1]
		assert.FatalIf(
			t,
			!first.Feature.compatibleWith(second.Feature),
			"seed %d: incompatible placements %v",
			seed,
			spec.Placements,
		)
		edits[spec.Edit.Kind] = true
		modes[spec.Mode] = true

		owners := len(spec.Owners)
		assigned := make(map[int]bool)
		for i, placement := range spec.Placements {
			features[placement.Feature] = true
			if placement.Feature.addsOwner() {
				owners++
			}
			fanoutThenNested := i == 1 && first.Feature == ArtifactFanout && placement.Feature == Nested
			sharedSubject := placement.Subject == first.Subject
			for _, index := range []int{placement.Subject, placement.Peer} {
				allowedOverlap := fanoutThenNested && sharedSubject && index == placement.Subject
				assert.FatalIf(t, index < 0 || index >= len(spec.Owners) || assigned[index] && !allowedOverlap,
					"seed %d: invalid or reused owner index %d", seed, index)
				assigned[index] = true
			}
		}
		assert.FatalIf(t, owners < 10 || owners > 40, "seed %d: %d owners outside the tier bounds", seed, owners)
		assert.FatalIf(t, spec.Edit.Owner < 0 || spec.Edit.Owner >= len(spec.Owners), "seed %d: no scoped owner", seed)
	}
	assert.Equal(t, len(seeds), 25)
	assert.Equal(t, len(features), int(Conflict))
	assert.Equal(t, len(edits), int(NoOp))
	assert.Equal(t, len(modes), int(Dirty))
}

func TestGenerate_PairSeedAllocation(t *testing.T) {
	t.Parallel()
	all, perPR := PairSeeds(), PerPRPairSeeds()
	retained := slices.Concat(perPR[:], NightlyPairSeeds())
	slices.Sort(retained)
	assert.Diff(t, retained, all[:])
	assert.Equal(t, slices.ContainsFunc(perPR[:], func(seed uint64) bool {
		spec := Generate(seed, Pair)
		return spec.Conflicts() > 0 && spec.Edit.Kind != NoOp
	}), true)
	const fanoutSeed = 445
	assert.Equal(t, slices.Contains(perPR[:], fanoutSeed), true)
	spec := Generate(fanoutSeed, Pair)
	child, unchanged := spec.UnchangedArtifactChild()
	assert.FatalIf(t, !unchanged, "seed %d has no unchanged artifact child", fanoutSeed)
	parent := &spec.Owners[spec.Edit.Owner]
	childFile := child.Name + ".yaml"
	base, head := spec.Files(Base), spec.Files(Head)
	declaration := path.Join(parent.Path, childFile)
	assert.Equal(t, child, declaredIdentity(t, base[declaration]))
	assert.Equal(t, head[declaration], base[declaration])
	var recipe types.Kustomization
	assert.NoError(t, recipe.Unmarshal([]byte(base[path.Join(parent.Path, kustFile)])))
	assert.Equal(t, slices.Contains(recipe.Resources, childFile), true)
}

func TestGenerate_WorkloadPaths(t *testing.T) {
	t.Parallel()
	//nolint:exhaustive // These edits change a workload path.
	routes := map[EditKind]map[int]bool{Add: {}, Remove: {}, Rename: {}}
	for seed := range uint64(128) {
		spec := Generate(seed, Single)
		depths := routes[spec.Edit.Kind]
		if depths == nil {
			continue
		}
		file := spec.Edit.Workload.File
		depth := strings.Count(file, "/")
		assert.FatalIf(t, !fs.ValidPath(file) || depth > 1, "seed %d has invalid edited path %q", seed, file)
		if depths[depth] {
			continue
		}
		side := Head
		if spec.Edit.Kind == Remove {
			side = Base
		}
		owner := spec.Owners[spec.Edit.Owner]
		files := spec.Files(side)
		assert.Equal(t, declaredIdentity(t, files[path.Join(owner.Path, file)]).Name, spec.Edit.Workload.Name)
		var recipe types.Kustomization
		assert.NoError(t, recipe.Unmarshal([]byte(files[path.Join(owner.Path, kustFile)])))
		assert.Equal(t, slices.Contains(recipe.Resources, file), true)
		depths[depth] = true
	}
	for edit, depths := range routes {
		assert.FatalIf(t, len(depths) != 2, "edit %v did not reach both resource depths", edit)
	}
}

func TestGenerate_RepositorySource(t *testing.T) {
	t.Parallel()

	single, pair := SingleSeeds(), PairSeeds()
	for _, catalog := range []struct {
		name  string
		tier  Tier
		seeds []uint64
	}{
		{name: "single", tier: Single, seeds: single[:]},
		{name: "pair", tier: Pair, seeds: pair[:]},
	} {
		t.Run(catalog.name, func(t *testing.T) {
			t.Parallel()
			var sawInstance, sawHelm bool
			for _, seed := range catalog.seeds {
				spec := Generate(seed, catalog.tier)
				files := spec.Files(Base)
				want := repositorySource(seed)
				wantChartSource := &helmv2.CrossNamespaceObjectReference{
					Kind:      want.Kind,
					Name:      want.Name,
					Namespace: want.Namespace,
				}
				body := files[path.Join(spec.Entry, want.Name+".yaml")]
				declared := spec.preparePlan(t).Schema.Repositories[0].Remotes[0].URL
				if slices.ContainsFunc(spec.Placements, func(p Placement) bool {
					return p.Feature == FluxInstanceRoot
				}) {
					sawInstance = true
					var instance fluxopv1.FluxInstance
					assert.NoError(t, yaml.Unmarshal([]byte(body), &instance))
					sync := instance.Spec.Sync
					assert.FatalIf(t, sync == nil, "seed %d: expected a FluxInstance sync", seed)
					assert.Equal(t, sync.URL, declared)
					got := manifest.NamedResource{
						Kind:      sync.Kind,
						Group:     manifest.SourceDomain,
						Name:      sync.Name,
						Namespace: instance.Namespace,
					}
					assert.ErrorIf(t, got != want, "seed %d: FluxInstance sync %s, want %s", seed, got, want)
				} else {
					var git sourcev1.GitRepository
					assert.NoError(t, yaml.Unmarshal([]byte(body), &git))
					assert.Equal(t, git.Spec.URL, declared)
					got := declaredIdentity(t, body)
					assert.ErrorIf(t, got != want, "seed %d: GitRepository declaration %s, want %s", seed, got, want)
				}
				for _, placement := range spec.Placements {
					if placement.Feature != HelmLocal && placement.Feature != ValuesFrom {
						continue
					}
					sawHelm = true
					owner := &spec.Owners[placement.Subject]
					var release helmv2.HelmRelease
					assert.NoError(
						t,
						yaml.Unmarshal([]byte(files[path.Join(owner.Path, owner.Name+".yaml")]), &release),
					)
					assert.FatalIf(t, release.Spec.Chart == nil, "seed %d: expected a local chart", seed)
					diff := cmp.Diff(wantChartSource, release.Spec.Chart.Spec.SourceRef)
					assert.ErrorIf(t, diff != "", "seed %d: Helm chart source (-want +got):\n%s", seed, diff)
				}
			}
			assert.Equal(t, sawInstance, true)
			assert.Equal(t, sawHelm, true)
		})
	}
}

func declaredIdentity(t *testing.T, body string) manifest.NamedResource {
	t.Helper()
	var object metav1.PartialObjectMetadata
	assert.NoError(t, yaml.Unmarshal([]byte(body), &object))
	return manifest.NamedResource{
		Group: object.GroupVersionKind().Group, Kind: object.Kind, Namespace: object.Namespace, Name: object.Name,
	}
}

func TestGenerate_SingleSeedAllocation(t *testing.T) {
	t.Parallel()

	all, perPR := SingleSeeds(), PerPRSingleSeeds()
	remaining := make(map[uint64]bool, len(all))
	for _, seed := range all {
		remaining[seed] = true
	}
	nightly := NightlySingleSeeds()
	assert.FatalIf(t, len(nightly) == 0, "nightly list is empty")
	for _, seed := range slices.Concat(perPR[:], nightly) {
		assert.ErrorIf(t, !remaining[seed], "seed %d is duplicated or outside the catalogue", seed)
		delete(remaining, seed)
	}
	assert.Equal(t, len(remaining), 0)

	features := make(map[Feature]bool)
	edits := make(map[EditKind]bool)
	modes := make(map[Mode]bool)
	var successfulComponent, failingComponent bool
	for _, seed := range perPR {
		spec := Generate(seed, Single)
		features[spec.Placements[0].Feature] = true
		edits[spec.Edit.Kind] = true
		modes[spec.Mode] = true
		if spec.Placements[0].Feature == Component && spec.Edit.Kind == EditInput {
			successfulComponent = successfulComponent || spec.Exits.Diff == 0
			failingComponent = failingComponent || spec.Exits.Diff == 1
		}
	}
	assert.Equal(t, len(features), len(perPR)-1)
	assert.Equal(t, successfulComponent && failingComponent, true)
	assert.Equal(t, len(edits), int(NoOp))
	assert.Equal(t, len(modes), int(Dirty))
}

func TestGenerate_RepeatAndRoundTrip(t *testing.T) {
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
				spec := Generate(seed, catalog.tier)
				checkRoundTrip(t, &spec)
			}
		})
	}
}

func checkRoundTrip(t *testing.T, spec *Spec) {
	t.Helper()
	if diff := cmp.Diff(*spec, Generate(spec.Seed, spec.Tier)); diff != "" {
		t.Fatalf("seed %d changed between draws (-want +got):\n%s", spec.Seed, diff)
	}
	body, err := json.Marshal(spec)
	assert.NoError(t, err)
	var restored Spec
	assert.NoError(t, json.Unmarshal(body, &restored))
	base, head := spec.Files(Base), spec.Files(Head)
	assert.Equal(t, maps.Equal(base, head), spec.Edit.Kind == NoOp)
	for _, side := range []Side{Base, Head, DirtyTree} {
		if diff := cmp.Diff(spec.Files(side), restored.Files(side)); diff != "" {
			t.Fatalf("seed %d, side %d changed after JSON round trip (-want +got):\n%s", spec.Seed, side, diff)
		}
		assert.Diff(t, spec.MayRender(side), restored.MayRender(side))
	}
	assert.Equal(t, spec.Conflicts(), restored.Conflicts())
	assert.Equal(t, maps.Equal(head, spec.Files(DirtyTree)), true)
}
