package base

import (
	"context"
	"errors"
	"slices"

	"github.com/home-operations/flate/internal/engine/selection"

	"github.com/google/go-cmp/cmp"

	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/values"
	"github.com/home-operations/flate/pkg/manifest"
)

type indexedOrderingDeps map[manifest.NamedResource]bool

func (i indexedOrderingDeps) IsFileIndexed(id manifest.NamedResource) bool { return i[id] }
func (indexedOrderingDeps) Promote(context.Context, selection.PrepareRequest, manifest.NamedResource) (bool, error) {
	return false, nil
}

func parentIndexForTest(parents map[manifest.NamedResource]manifest.NamedResource) *manifest.DiscoveryIndex {
	index := &manifest.DiscoveryIndex{Records: make(map[manifest.NamedResource]manifest.DiscoveryRecord, len(parents))}
	for id, parent := range parents {
		index.Records[id] = manifest.DiscoveryRecord{
			Parent:      parent,
			Productions: []manifest.Production{{Owner: parent}},
		}
	}
	return index
}

func (e *Execution) dependenciesForTest(obj manifest.BaseManifest) []manifest.DependencyRef {
	c := gateExecution(e.Controller, obj.Named())
	defer c.Reads.Retire()
	deps := collectGates(c, obj, manifest.GateInputs)
	provider := values.NewStoreProvider(&c.Reads, c.Reads.ID())
	inputs, _ := c.DataInputs(context.TODO(), obj, provider)
	inputs = slices.DeleteFunc(inputs, func(input depwait.DataDependency) bool { return input.Optional })
	for itemIndex := range inputs {
		input := inputs[itemIndex]

		allowed := c.Missing.Admission(new(input.Reference), new(input.Input)) == selection.OptionalInput
		if !allowed && !input.Input.Private && !input.Input.Generated &&
			!slices.Contains(input.Input.Materializers, obj.Named()) {
			deps = append(deps, input.DependencyRef)
		}
	}
	err := c.AwaitData(
		context.TODO(),
		DataWait{
			Inputs: inputs,
			Resume: func(context.Context, manifest.DrainLevel, []values.Result) error { return nil },
		},
		manifest.DrainNone,
	)
	if blocked, ok := errors.AsType[*depwait.BlockedError](err); ok {
		for _, id := range blocked.Deps {
			if !slices.ContainsFunc(deps, func(dep manifest.DependencyRef) bool { return dep.NamedResource == id }) {
				deps = append(deps, manifest.DependencyRef{NamedResource: id})
			}
		}
	}

	artifacts := collectGates(c, obj, manifest.GateArtifacts)
	for _, dep := range artifacts {
		dep.Artifact, dep.ChartSource = false, false
		if !slices.ContainsFunc(deps, func(existing manifest.DependencyRef) bool {
			return existing.NamedResource == dep.NamedResource && cmp.Equal(existing.ReadyExpr, dep.ReadyExpr)
		}) {
			deps = append(deps, dep)
		}
	}
	for i := range deps {
		deps[i].Artifact, deps[i].ChartSource = false, false
	}
	return deps
}

func sortedDependencies(deps []manifest.DependencyRef) []manifest.DependencyRef {
	deps = slices.Clone(deps)
	slices.SortStableFunc(deps, func(a, b manifest.DependencyRef) int { return a.Compare(b.NamedResource) })
	return deps
}

func gateExecution(c *Controller, id manifest.NamedResource) *Execution {
	e := &Execution{}
	e.Init(c, id)
	return e
}

func (e *Execution) authoredDependenciesForTest(obj manifest.BaseManifest) []manifest.DependencyRef {
	deps := collectGates(e, obj, manifest.GateInputs)
	for ref := range manifest.References(obj, manifest.ReferenceAll) {
		if ref.Use == "" && ref.Artifact {
			deps = slices.DeleteFunc(
				deps,
				func(dep manifest.DependencyRef) bool { return dep.NamedResource == ref.NamedResource && dep.Artifact },
			)
		}
	}
	slices.SortStableFunc(deps, func(a, b manifest.DependencyRef) int {
		if a.Artifact == b.Artifact {
			return 0
		}
		if a.Artifact {
			return 1
		}
		return -1
	})
	for i := range deps {
		deps[i].Artifact, deps[i].ChartSource = false, false
	}
	return deps
}

func collectGates(_ *Execution, obj manifest.BaseManifest, stage manifest.GateStage) []manifest.DependencyRef {
	return store.SelectGates(
		manifest.References(obj, manifest.ReferenceAll),
		stage,
		obj.ReferenceCapacity().References,
		nil,
	)
}
