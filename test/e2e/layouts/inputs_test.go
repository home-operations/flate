package layouts_test

import "testing"

//nolint:paralleltest // The shared CLI harness changes process-wide state.
func TestE2E_DiffKustomizeEscapedInputs(t *testing.T) {
	for _, name := range []string{
		"escaped-implicit-shallow",
		"escaped-implicit-deep",
		"escaped-mixed",
		"escaped-explicit",
		"escaped-patch-only",
	} {
		t.Run(name, func(t *testing.T) {
			testLayoutCase(t, "scope-inputs-"+name, name)
		})
	}
}

//nolint:paralleltest // The shared CLI harness changes process-wide state.
func TestE2E_DiffKustomizeInputLifecycle(t *testing.T) {
	for _, name := range []string{
		"input-lifecycle-add",
		"input-lifecycle-delete",
		"input-lifecycle-dangling",
	} {
		t.Run(name, func(t *testing.T) {
			testLayoutCase(t, "scope-inputs-"+name, name)
		})
	}
}

//nolint:paralleltest // The shared CLI harness changes process-wide state.
func TestE2E_DiffSelectedKustomizeInputs(t *testing.T) {
	for _, name := range []string{
		"selected-input-builder",
		"selected-input-patch",
		"selected-input-unrelated",
	} {
		t.Run(name, func(t *testing.T) {
			testLayoutCase(t, "scope-inputs-"+name, name)
		})
	}
}
