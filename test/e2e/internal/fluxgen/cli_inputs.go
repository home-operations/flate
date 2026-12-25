package fluxgen

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-git/go-git/v6/plumbing"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

type kustomizeInputs struct {
	App                                  Owner
	Entry, Package, Input, Patch, Output string
	Edit                                 EditKind
	Depth                                int
	Sibling, Missing                     bool
}

type packageState struct {
	files    map[string]string
	docs     []map[string]any
	resource map[string]any
}

func chooseInputs(seed uint64) kustomizeInputs {
	const (
		external = iota
		patchLifecycle
		standalone
		layouts
	)
	const stream, maxDepth = 4, 3
	rng := rand.New(rand.NewPCG(seed, stream)) //nolint:gosec // Seeded test choices.
	apps := cliApps(rng)
	app, peer := apps[0], apps[1]
	app.Path = app.Name
	choices := kustomizeInputs{
		App:    app,
		Entry:  chooseCLI(seed, rng, apps).Entry,
		Output: "result-" + app.Name,
		Input:  peer.Name,
	}
	switch seed % layouts {
	case external:
		choices.Package = "package-" + peer.Name
		choices.Depth = rng.IntN(maxDepth)
		choices.Sibling = choices.Depth > 0 && rng.Uint64()&1 == 0
		choices.Edit = EditInput
		if rng.Uint64()&1 == 0 {
			choices.Edit = EditValues
		}
	case patchLifecycle:
		changes := [...]EditKind{Add, Remove, Remove}
		i := rng.IntN(len(changes))
		choices.Edit, choices.Missing = changes[i], i == len(changes)-1
		choices.Package = app.Path
	case standalone:
		choices.App.Path, choices.Entry, choices.Package = ".", ".", "."
		changes := [...]EditKind{Rename, EditValues, NoOp}
		choices.Edit = changes[rng.IntN(len(changes))]
	}
	choices.Patch = path.Join(peer.Name, app.Role)
	if choices.Package == "." {
		choices.Patch = peer.Name + ".yaml"
	}
	return choices
}

func relativeTo(tb testing.TB, dir, target string) string {
	tb.Helper()
	rel, err := filepath.Rel(dir, target)
	assert.NoError(tb, err)
	return filepath.ToSlash(rel)
}

func (k *kustomizeInputs) entryDocuments(tb testing.TB, files map[string]string) []map[string]any {
	tb.Helper()
	app := k.App
	var docs []map[string]any
	if k.Entry != "." {
		decl := app.declaration(manifest.BootstrapSourceID)
		files[path.Join(k.Entry, app.Name+".yaml")] = manifesttest.Manifests(decl)
		files[path.Join(k.Entry, kustFile)] = kustResources([]string{app.Name + ".yaml"})
		docs = append(docs, modeledObject(decl))
	}
	if k.Package != app.Path {
		dir := app.Path
		for range k.Depth {
			dir = path.Join(dir, k.Input)
		}
		files[path.Join(dir, kustFile)] = kustResources([]string{relativeTo(tb, dir, k.Package)})
		if k.Sibling {
			sibling := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: app.Role})
			files[path.Join(app.Path, app.Name+".yaml")] = manifesttest.Manifests(sibling)
			docs = append(docs, app.ownedDocument(tb, sibling))
		}
	}
	return docs
}

func (k *kustomizeInputs) state(tb testing.TB, side Side) packageState {
	tb.Helper()
	app := k.App
	files := make(map[string]string)
	docs := k.entryDocuments(tb, files)
	value := app.Name
	if k.Edit == EditInput {
		value += "-" + strconv.Itoa(int(side))
	}
	object := manifesttest.ConfigMap("", k.Output, map[string]string{providerValue: value})
	config := nativeKustomization([]string{k.Output + ".yaml"})
	files[path.Join(k.Package, config.Resources[0])] = manifesttest.Manifests(object)
	patch := k.Edit != EditInput && (k.Edit != Add || side != Base) && (k.Edit != Remove || side != Head || k.Missing)
	if patch {
		config.Patches = []types.Patch{{Path: relativeTo(tb, k.Package, k.Patch)}}
		object.Data[providerValue] = k.Input
		if k.Edit == EditValues {
			object.Data[providerValue] += "-" + strconv.Itoa(int(side))
		}
		if !k.Missing || side == Base {
			files[k.Patch] = manifesttest.Manifests(object)
		}
	}
	var result map[string]any
	if k.Package == "." {
		config.NameSuffix = "-" + app.Role
		if k.Edit == Rename {
			config.NameSuffix += "-" + strconv.Itoa(int(side))
		}
		object.Name += config.NameSuffix
		result = modeledObject(object)
		decoy := manifesttest.ConfigMap("", app.Name, map[string]string{providerValue: app.Role})
		if k.Edit == NoOp && side == Head {
			decoy.Data[providerValue] = k.Input
		}
		files[app.Name+".yaml"] = manifesttest.Manifests(decoy)
	} else {
		result = app.ownedDocument(tb, object)
	}
	files[path.Join(k.Package, kustFile)] = manifesttest.YAML(config)
	docs = append(docs, result)
	slices.SortFunc(
		docs,
		func(a, b map[string]any) int { return manifest.DocIdentity(a).Compare(manifest.DocIdentity(b)) },
	)
	return packageState{files: files, docs: docs, resource: result}
}

func (k *kustomizeInputs) missingPatchDiagnostic() string {
	name := k.App.Namespace + "/" + k.App.Name
	file := "../" + k.Patch
	config := strings.TrimSpace(manifesttest.YAML(types.Patch{Path: file}))
	reason := fmt.Sprintf(
		"kustomize build ./%s: trouble configuring builtin PatchTransformer with config: %s: failed to get the patch file from path(%s): resolve %s: stat %s: file does not exist",
		k.App.Path,
		"`\n         "+config+"\n         `",
		file,
		k.Patch,
		path.Dir(k.Patch),
	)
	warning := fmt.Sprintf("[%s] %s %s: 1 object not rendered on the current side; diff suppressed (%s)",
		manifest.WarnDiffSuppressed, manifest.KindKustomization, name, strings.Join(strings.Fields(reason), " "))
	return fmt.Sprintf(
		"\n  ✗  current snapshot: %s  %s  %s\n%s\n  ✗ 1 failed\n",
		manifest.KindKustomization,
		name,
		reason,
		persistenceNotice(warning),
	)
}

func emptyScanWarnings() []string {
	warnings := []string{sideOrig, sideCurrent}
	for i, side := range warnings {
		warnings[i] = strings.Replace(emptyScanMessage(), "] ", fmt.Sprintf("] %s snapshot: ", side), 1)
	}
	return warnings
}

func emptyScanMessage() string {
	return fmt.Sprintf(
		"[%s] no Flux Kustomization or HelmRelease objects found under the input path",
		manifest.WarnEmptyScan,
	)
}

// GenerateKustomizeInputs changes an input file or its reference while preserving unrelated workload identities.
func GenerateKustomizeInputs(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	k := chooseInputs(seed)
	run := newCLIRun(
		generatedRepository(seed, repositorySource(seed)),
		k,
		&cliChoice{Entry: k.Entry, Target: allTarget, Format: jsonFormat, cache: k.App.Name},
	)
	plan, c, cmd := run.plan, &run.plan.Schema.Case, &run.command
	before, after := k.state(tb, Base), k.state(tb, Head)
	var routes []comparisonInput
	build := func(root string, snapshot *packageState) {
		cmd.root = root
		step := cmd.build()

		notice := persistenceNotice()
		if k.Entry == "." {
			notice = persistenceNotice(emptyScanMessage())
		}
		run.invoke(step, &CLIProperty{Stdout: jsonOutput(tb, snapshot.docs), Stderr: notice})
		cmd.root = repoToken
	}
	compare := func(state *packageState) {
		for _, route := range routes {
			step := cmd.diff(route, diffVerb)

			property := CLIProperty{Stderr: persistenceNotice()}
			if k.Missing {
				property.Code, property.Stdout, property.Stderr = 1, new(""), k.missingPatchDiagnostic()
				step.Invoke.ProbeExits = [2]int{0, 1}
			} else {
				property.Stdout = new(testutil.UnifiedResource(tb, k.App.Path, before.resource, state.resource))
			}
			run.invoke(step, &property)
		}
	}
	if k.Package != k.App.Path {
		other := path.Join(k.Input, k.App.Name)
		before.files[other] = k.App.Name
		after.files[other] = k.Input
		routes = append(routes, directoryComparison(plan, k.Entry, before.files, before.files))
		changed := maps.Clone(before.files)
		changed[other] = k.Input
		plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
		plan.Schema.Overlays = []testfixture.Overlay{
			writeOverlay(plan.Files, "decoy", before.files, changed),
			writeOverlay(plan.Files, "edit", changed, after.files),
		}
		c.Setup = []testfixture.Operation{{Commit: baseCommit}}
		routes = append(routes, comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()})
		build(repoToken, &before)
		c.Steps = append(c.Steps, overlayStep("unrelated", "decoy"))
		compare(&before)
		c.Steps = append(c.Steps, overlayStep("consumed", "edit"))
	} else {
		routes = append(routes, directoryComparison(plan, k.Entry, before.files, after.files))
		build(baselineToken, &before)
	}
	if !k.Missing {
		build(repoToken, &after)
	}
	compare(&after)
	return plan, run.want
}
