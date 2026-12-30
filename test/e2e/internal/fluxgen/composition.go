package fluxgen

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"path"
	"slices"
	"strconv"
	"testing"

	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	deploymentKind       = "Deployment"
	compositionDataKinds = 3
	compositionLayouts   = compositionDataKinds * int(Dirty)
)

// CompositionSeeds selects each data edge and revision layout, then each remaining chart origin.
func CompositionSeeds() []uint64 {
	var seeds []uint64
	for seed := range uint64(compositionDataKinds * (chartOrigins + 1)) {
		if seed < uint64(compositionLayouts) || seed%compositionDataKinds == 1 {
			seeds = append(seeds, seed)
		}
	}
	return seeds
}

// CompositionModel predicts the CLI documents and the chart blobs fetched from a remote Git revision.
type CompositionModel struct {
	Documents []CLIProperty
	GitURL    string
	Witnesses map[string]string
}

// CompositionCheck selects the comparison and the source of the reader's package.
type CompositionCheck uint8

// CompareCheckout and CompareValue use checkout packages to isolate the artifact edge.
const (
	InspectComposition CompositionCheck = iota
	CompareWorkloads
	CompareCheckout
	CompareValue
)

type composition struct {
	cache     string
	Graph     Spec   `json:"graph"`
	Inventory int    `json:"inventory"`
	Format    string `json:"format"`
	Kind      string `json:"kind"`
}

// Compose generates related inputs and their modeled CLI results from a bounded repository graph.
func Compose(
	tb testing.TB, seed uint64, declareProvider bool, check CompositionCheck,
) (*testfixture.Generated, CompositionModel) {
	tb.Helper()
	c := generateComposition(seed)
	input := c.Graph.Placements[0]
	if check >= CompareCheckout {
		c.Graph.Placements = slices.DeleteFunc(c.Graph.Placements, func(p Placement) bool {
			return p.Feature == ArtifactFanout
		})
	}
	if check == CompareValue {
		c.Graph.Edit = Edit{Kind: EditInput, Owner: input.Peer, Value: "changed-" + c.Graph.Value}
		if input.Providers != nil {
			input.Providers.Edit = providerValue
		}
	}
	if declareProvider {
		c.Graph.Placements = append(c.Graph.Placements, Placement{
			Feature: DependsOn, Subject: input.Subject, Peer: input.Peer,
		})
	}
	plan := c.Graph.preparePlan(tb)
	plan.Schema.Source.Choices = manifesttest.JSON(c).Raw
	comparison := writeComparison(plan, c.Graph.Mode, c.Graph.Entry, c.Graph.Files)
	var scenario testfixture.Case
	baseRepo := repoToken
	if c.Graph.Mode == Directories {
		baseRepo = baselineToken
	} else {
		scenario.Setup = []testfixture.Operation{{Commit: baseCommit}}
	}
	const before, after, inventory = "build-base", "build-head", "get-head"
	scenario.Steps = append(scenario.Steps, c.build(before, baseRepo))
	if comparison.prepare != nil {
		scenario.Steps = append(scenario.Steps, testfixture.Step{ID: "prepare-head", Edit: comparison.prepare})
	}
	scenario.Steps = append(scenario.Steps, c.build(after, repoToken), c.inventory(inventory))
	model := CompositionModel{Documents: []CLIProperty{
		{Step: before, Format: c.Format, Documents: c.Graph.renderedWorkloads(c.Kind, false, true)},
		{Step: after, Format: c.Format, Documents: c.Graph.renderedWorkloads(c.Kind, true, true)},
		{Step: inventory, Format: c.Format, Documents: []map[string]any{c.inventoryDocument()}},
	}}
	if chart := input.Chart; chart != nil {
		owner := &c.Graph.Owners[input.Subject]
		const release = "get-release"
		scenario.Steps = append(scenario.Steps, c.invoke(release, repoToken, getVerb, "hr"))
		model.Documents = append(
			model.Documents,
			CLIProperty{Step: release, Format: c.Format, Documents: []map[string]any{chart.inventory(owner)}},
		)
		for _, p := range c.Graph.Placements {
			if p.Feature != ArtifactFanout || p.Subject != input.Subject {
				continue
			}
			command := cliChoice{
				Entry:  c.Graph.Entry,
				Target: "hr",
				Scope:  cliScope{Name: owner.Name, Namespace: owner.Namespace},
				Format: c.Format,
			}
			scenario.Steps = append(scenario.Steps, command.build(), command.step(testVerb, cliScope{}))
			roster := fmt.Sprintf("\n  ✓  HelmRelease  %s/%s\n\n  ✓ 1 passed   <DUR>\n", owner.Namespace, owner.Name)
			model.Documents = append(
				model.Documents,
				CLIProperty{Step: buildVerb, Format: c.Format, Documents: []map[string]any{
					chartOutput(owner, chart, cmp.Or(c.Graph.Edit.Value, c.Graph.Value), true),
				}},
				CLIProperty{Step: testVerb, Stdout: &roster},
			)
		}
		if chart.Source.Kind == manifest.KindOCIRepository {
			step := c.build("build-untracked", repoToken)
			step.Invoke.Argv = append(step.Invoke.Argv, "--disable-chart-digest-tracking")
			scenario.Steps = append(scenario.Steps, step)
			model.Documents = append(
				model.Documents,
				CLIProperty{Step: step.ID, Format: c.Format, Documents: c.Graph.renderedWorkloads(c.Kind, true, false)},
			)
		}
		if chart.Source.Kind == manifest.KindGitRepository {
			c.warmSource(plan, &scenario, &model)
			model.GitURL = chart.url()
			model.Witnesses = map[string]string{
				"v" + chart.Versions[chart.Selected]: path.Join(
					chartutil.ChartsDir,
					chart.Name,
					chartutil.ChartfileName,
				),
			}
		}
	}
	if check != InspectComposition {
		c.workloadDiff(comparison, &scenario, &model)
	}
	plan.Schema.Case = scenario
	c.Graph.supplyInputs(plan)
	return plan, model
}

func (c *composition) workloadDiff(comparison comparisonInput, scenario *testfixture.Case, model *CompositionModel) {
	command := cliChoice{Entry: c.Graph.Entry, Target: allTarget}
	step := command.diff(comparison, jsonFormat)
	// The diff covers both workload kinds even when the full builds select one.
	delta := c.Graph.workloadChanges()
	delta.Step = step.ID
	if c.Graph.Edit.Kind == NoOp {
		delta.Stderr = warningNotice(unchangedWarnings()...)
	}
	edge := c.Graph.Placements[0]
	if edge.Providers != nil && c.Graph.Edit.Value != "" {
		step.Invoke.Argv = append(step.Invoke.Argv, "--skip-kinds", manifest.KindResourceSetInputProvider)
	}
	if c.Graph.Edit.Kind == Rename && slices.ContainsFunc(c.Graph.Placements, func(p Placement) bool {
		return p.Feature == Patch && p.Subject == c.Graph.Edit.Owner
	}) {
		// A patch's target can follow the renamed Deployment in the owner's declaration.
		step.Invoke.Argv = append(step.Invoke.Argv, "--skip-kinds", manifest.KindKustomization)
	}
	scenario.Steps = append(scenario.Steps, step)
	model.Documents = append(model.Documents, delta)
}

func generateComposition(seed uint64) composition {
	const minOwners, maxOwners, stream = 4, 7, 3
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // The seed identifies a reproducible fixture.
	count := minOwners + rng.IntN(maxOwners-minOwners+1)
	order := rng.Perm(count)
	consumer, provider, enclosing, sibling := order[0], order[1], order[2], order[3]
	dataFeatures := [compositionDataKinds]Feature{SubstituteFromProduced, ValuesFrom, ResourceSetInputs}
	data := seed % uint64(len(dataFeatures))
	history := seed / uint64(len(dataFeatures)) % uint64(Dirty)
	dataFeature := dataFeatures[data]
	team := "team-" + strconv.FormatUint(rng.Uint64(), 36)
	names := namesFor(seed)
	owners := names.owners(count, map[int]string{
		consumer: team, provider: team, sibling: "side-" + strconv.FormatUint(rng.Uint64(), 36),
	}, rng)
	paths := [...]string{"applications", "packages", "services"}
	for i := range owners {
		owners[i].Path = path.Join(names.label(paths[rng.IntN(len(paths))]), owners[i].Name)
	}
	placements := []Placement{{
		Feature: dataFeature, Subject: consumer, Peer: provider, ValuesFromPeer: dataFeature == ValuesFrom,
	}}
	if dataFeature == ResourceSetInputs {
		placements[0].Providers = generatedProviders(rng, seed)
	}
	entryFeatures := [...]Feature{0, RootKS, FluxInstanceRoot}
	entry := (data + history + seed/uint64(compositionLayouts)) % uint64(len(entryFeatures))
	if feature := entryFeatures[entry]; feature != 0 {
		placements = append(placements, Placement{Feature: feature, Subject: enclosing})
	}
	if rng.Uint64()&1 == 0 {
		emitted := [...]int{consumer, provider}[rng.Uint64()&1]
		placements = append(placements, Placement{Feature: Nested, Subject: enclosing, Peer: emitted})
	}
	if rng.Uint64()&1 == 0 {
		reader := [...]int{consumer, provider}[rng.Uint64()&1]
		placements = append(placements, Placement{Feature: ArtifactFanout, Subject: reader, Peer: sibling})
	}
	if rng.Uint64()&1 == 0 {
		placements = append(placements, Placement{Feature: DependsOnXNS, Subject: consumer, Peer: sibling})
	}
	if rng.Uint64()&1 == 0 {
		placements = append(placements, Placement{Feature: Component, Subject: enclosing, Peer: -1})
	}
	if rng.Uint64()&1 == 0 {
		placements = append(placements, Placement{Feature: Patch, Subject: sibling})
	}
	spec := Spec{
		Seed: seed, Tier: Pair, Mode: Committed + Mode(history), Owners: owners, Placements: placements,
		Entry: [...]string{names.label("cluster"), path.Join(names.label("clusters"), team)}[rng.Uint64()&1],
		Value: "value-" + strconv.FormatUint(rng.Uint64(), 36),
	}
	edits := [...]EditKind{EditInput, EditValues, EditInput, Add, Remove, Rename, NoOp}
	kind := edits[seed%uint64(len(edits))]
	spec.Edit = generateEdit(&spec, kind, rng, nil)
	if kind == EditInput || kind == EditValues {
		spec.Edit.Owner = provider
	}
	witnessKind := manifest.KindConfigMap
	if dataFeature == SubstituteFromProduced {
		witnessKind = deploymentKind
	}
	if dataFeature == ValuesFrom {
		rotation := seed / uint64(compositionLayouts) / uint64(len(entryFeatures))
		origin := (seed/compositionDataKinds + rotation) % chartOrigins
		if origin == 0 && seed/compositionDataKinds/chartOrigins%2 != 0 {
			origin = chartOrigins
		}
		placements[0].Chart = chooseChart(rng, origin, &owners[consumer], &owners[provider])
	}
	return composition{
		Graph: spec, Inventory: order[rng.IntN(count)],
		Format: [...]string{jsonFormat, yamlFormat}[seed&1],
		Kind:   [...]string{"", witnessKind}[rng.Uint64()&1],
	}
}

func (c *composition) invoke(id, root string, argv ...string) testfixture.Step {
	argv = append(argv, pathFlag, path.Join(root, c.Graph.Entry), concurrencyFlag, "2",
		cacheDirFlag, c.cache, noProgressFlag, "--output", c.Format)
	return testfixture.Step{ID: id, Invoke: &testfixture.Invocation{
		Argv: argv, Code: new(0),
	}}
}

func (c *composition) build(id, root string) testfixture.Step {
	kinds := c.Kind
	if kinds == "" {
		kinds = deploymentKind + "," + manifest.KindConfigMap
	}
	return c.invoke(id, root, buildVerb, "all", "--only-kinds", kinds)
}

func (c *composition) inventory(id string) testfixture.Step {
	owner := c.Graph.Owners[c.Inventory]
	return c.invoke(id, repoToken, getVerb, "ks", owner.Name, "--namespace", owner.Namespace)
}

func (c *composition) inventoryDocument() map[string]any {
	owner := c.Graph.Owners[c.Inventory]
	source := repositorySource(c.Graph.Seed)
	for _, edge := range c.Graph.Placements {
		if edge.Feature == ArtifactFanout && (edge.Subject == c.Inventory || edge.Peer == c.Inventory) {
			source = artifactSource(&c.Graph.Owners[edge.Subject])
		}
	}
	return owner.inventory(source)
}
