package generated_test

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/home-operations/flate/test/e2e/internal/fluxgen"
	"github.com/home-operations/flate/test/e2e/internal/harness"
)

//nolint:paralleltest // CLI invocations replace the process-wide loggers.
func TestE2E_Substitution(t *testing.T) {
	for _, seed := range []uint64{
		1, 2, 3, 4, 5, 6, 8, 9, 11, 13, 20, 28, 29, 35, 61, 77, 112, 129, 159, harness.FreshFixtureSeed(t),
	} {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			harness.CheckRepository(t, seed, harness.GeneratedCutoff(t), fluxgen.GenerateSubstitution)
		})
	}
}

type configMapMembershipEdit struct {
	kind         fluxgen.ConfigMapEdit
	seed         uint64
	needsMissing bool
}

func configMapMembershipEdits() []configMapMembershipEdit {
	return []configMapMembershipEdit{
		{fluxgen.AddConfigMap, 1000, true},
		{fluxgen.DeleteConfigMap, 1004, true},
		{fluxgen.MoveConfigMap, 1008, true},
		{fluxgen.RenameConfigMap, 1012, false},
		{fluxgen.EditConfigMap, 1016, false},
	}
}

//nolint:paralleltest // CLI invocations replace the process-wide loggers.
func TestE2E_ConfigMapMembership(t *testing.T) {
	replay, pinned := harness.ReplayFixtureSeed(t)
	for _, edit := range configMapMembershipEdits() {
		modes := []bool{true}
		if !edit.needsMissing {
			modes = append(modes, false)
		}
		for k, optional := range modes {
			if pinned {
				for _, placement := range []string{"sibling", "under-parent"} {
					name := string(edit.kind) + "/" + placement
					if !optional {
						name += "-required"
					}
					t.Run(name, func(t *testing.T) {
						model := fluxgen.GenerateConfigMapMembership(edit.kind, optional, true, replay)
						model.UnderParent = placement == "under-parent"
						checkConfigMapMembership(t, &model)
					})
				}
			}
			for j, source := range []string{"root", "emitted"} {
				seed := edit.seed + uint64(2*j+k)
				name := fmt.Sprintf("%s/%s/optional-%t/seed-%d", edit.kind, source, optional, seed)
				t.Run(name, func(t *testing.T) {
					model := fluxgen.GenerateConfigMapMembership(edit.kind, optional, source == "emitted", seed)
					checkConfigMapMembership(t, &model)
				})
			}
		}
	}
}

func FuzzConfigMapMembership(f *testing.F) {
	edits := configMapMembershipEdits()
	for index, edit := range edits {
		f.Add(edit.seed, uint8(index), edit.needsMissing, true, false)
		if edit.kind == fluxgen.RenameConfigMap {
			f.Add(edit.seed, uint8(index), false, true, true)
			f.Add(edit.seed, uint8(index), true, true, true)
			f.Add(uint64(978), uint8(index), false, true, true)
			f.Add(uint64(1014), uint8(index), true, true, true)
		}
	}
	f.Fuzz(func(t *testing.T, seed uint64, index uint8, optional, nested, underParent bool) {
		edit := edits[int(index)%len(edits)]
		model := fluxgen.GenerateConfigMapMembership(edit.kind, optional || edit.needsMissing, nested, seed)
		model.UnderParent = nested && underParent
		checkConfigMapMembership(t, &model)
	})
}

func checkConfigMapMembership(t *testing.T, model *fluxgen.ConfigMapMembership) {
	t.Helper()
	cutoff := harness.ExplorationCutoff(t)
	for i, mode := range []fluxgen.Mode{fluxgen.Directories, fluxgen.Dirty} {
		t.Run([]string{"directory", "dirty"}[i], func(t *testing.T) {
			plan, want := fluxgen.ConfigMapMembershipPlan(model, mode)

			fixture := harness.OpenGenerated(t, plan, cutoff)
			fixture.ForbidGit(t)
			harness.CheckModelDocuments(t, fixture.Check(t), want)
		})
	}
}
