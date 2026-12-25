package fluxgen

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	apix "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kyaml "sigs.k8s.io/kustomize/kyaml/yaml"
	"sigs.k8s.io/yaml"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	onlyKindsFlag   = "only-kinds"
	skipKindsFlag   = "skip-kinds"
	cliRoleLabel    = "test.example/role"
	cliNamespaceKey = "namespace"
	cliNameKey      = "name"
	cliPathKey      = "path"
	cliPruneKey     = "prune"
	cliLabelsKey    = "labels"
	cliSourceRefKey = "sourceRef"
)

// CLIProperty describes the complete expected documents of one invocation.
type CLIProperty struct {
	Step, Format string
	HTML         []ChangeGroup
	Help         []string
	Code         int
	Documents    []map[string]any
	Before       []map[string]any
	Parents      map[manifest.NamedResource]manifest.NamedResource
	Moves        []testfixture.ProducerMove
	Stdout       *string
	Stderr       string
	Debug        map[string]bool
	Work         *PackageWork
}

// PackageWork identifies expected package visits on a separate debug replay.
type PackageWork struct {
	Kustomizations int
	Cached         manifest.NamedResource
	Idle           []manifest.NamedResource
	// Attempts lists all owners in each observed phase, indexed by snapshot side.
	Attempts    map[manifest.WorkPhase]map[manifest.NamedResource][2]uint64
	CacheKind   string
	Bootstrap   manifest.NamedResource
	Discovered  int
	TotalBuilds *int
	Builds      map[string]int
	Excluded    string
	Accepted    manifest.NamedResource
	FIFO        string
}

type cliScope struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

type cliChoice struct {
	workingDirectory bool
	root             string
	cache            string
	cachePath        string
	Sweep            cacheSweep    `json:"sweep"`
	Entry            string        `json:"entry"`
	Selector         string        `json:"selector"`
	Target           string        `json:"target"`
	Format           string        `json:"format"`
	Only             cliListOption `json:"only"`
	Skip             cliListOption `json:"skip"`
	Scope            cliScope      `json:"scope"`
	Missing          cliScope      `json:"missing"`
}

type optionBinding uint64

const (
	fromArgument optionBinding = iota
	fromEnvironment
	overrideEnvironment
	optionBindings
)

func optionKey(flag string) string {
	return "FLATE_" + strings.ToUpper(strings.ReplaceAll(strings.TrimPrefix(flag, "--"), "-", "_"))
}

func (b optionBinding) set(inv *testfixture.Invocation, flag string, values ...string) {
	if b != fromArgument {
		value := strings.Join(values, string(os.PathListSeparator))
		if b == overrideEnvironment {
			value = "invalid-" + strings.TrimPrefix(flag, "--")
		}
		inv.Env[optionKey(flag)] = value
		if b == fromEnvironment {
			return
		}
	}
	if b == fromArgument {
		switch flag {
		case pathFlag:
			flag = "-p"
		case "--path-orig":
			flag = "-P"
		case "--namespace":
			flag = "-n"
		case "--api-versions":
			flag = "-a"
		case "--selector":
			flag = "-l"
		case "--output":
			flag = "-o"
		}
	}
	for _, value := range values {
		inv.Argv = append(inv.Argv, flag+"="+value)
	}
}

type cliListOption struct {
	Argument    *string `json:"argument"`
	Environment *string `json:"environment"`
}

func (o cliListOption) value() *string {
	if o.Argument != nil {
		return o.Argument
	}
	return o.Environment
}

// GenerateCLI exercises legal command, scope, encoding, and output filter combinations.
func GenerateCLI(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	const cliSeedStream = 2
	rng := rand.New(rand.NewPCG(seed, cliSeedStream)) //nolint:gosec // Fixed local stream for repeatable scenarios.
	apps := cliApps(rng)
	choices := chooseCLI(seed, rng, apps)
	choices.Sweep = chooseSweep(seed, choices.Entry)
	source := repositorySource(seed)
	plan := generatedCheckout(seed, source)
	r := newCLIRun(
		plan,
		choices,
		&choices,
	)
	plan.Schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
	selected := make([]map[string]any, 0)
	inventory := make([]map[string]any, 0)
	passed := make([]manifest.NamedResource, 0, len(apps))

	entry := make([]string, 1, 1+len(apps))
	entry[0] = source.Name + ".yaml"
	plan.Files[path.Join(repository, choices.Entry, entry[0])] = manifesttest.YAML(localGitRepository(source))
	for _, app := range apps {
		file := app.Name + ".yaml"
		entry = append(entry, file)
		declaration := app.declaration(source)
		plan.Files[path.Join(repository, choices.Entry, file)] = manifesttest.Manifests(declaration)
		documents := app.workload()
		app.writePackage(tb, plan, documents)
		if !choices.includes(&app) {
			continue
		}
		passed = append(passed, app.identity())
		if choices.Scope.Name == "" && choices.prints(manifest.KindKustomization) {
			selected = append(selected, modeledObject(declaration))
		}
		for _, object := range documents {
			if choices.prints(manifest.DocKind(modeledObject(object))) {
				selected = append(selected, app.ownedDocument(tb, object))
			}
		}
		if choices.Selector == "" || choices.Selector == app.Role {
			inventory = append(inventory, app.inventory(source))
		}
	}
	plan.Files[path.Join(repository, choices.Entry, kustFile)] = kustResources(entry)
	maintenance, wantMaintenance := choices.Sweep.command()
	variant, wantVariant := choices.buildVariant(tb, plan, apps, source)
	build := CLIProperty{Documents: selected}
	if choices.Scope.Name != "" && choices.Format == yamlFormat {
		build.Stdout = new(cliModelYAML(tb, selected))
	}
	inv := r.invoke(choices.build(), &build)
	for _, name := range retiredBindings() {
		inv.Env[optionKey(name)] = choices.Missing.Name
	}
	r.invoke(choices.get(), &CLIProperty{Documents: inventory})
	r.invoke(variant, &wantVariant)
	r.invoke(maintenance, &wantMaintenance)
	r.invoke(choices.step(testVerb, choices.Scope), &CLIProperty{Stdout: passedTests(passed...)})
	r.rejectInputs(seed)
	r.retiredFlags(seed)
	r.usage(seed)
	return plan, r.want
}

// GenerateCLIFilter keeps the build projection when exercising filter precedence in isolation.
func GenerateCLIFilter(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	plan, want := GenerateCLI(tb, seed)
	c := &plan.Schema.Case
	c.Steps = c.Steps[:1]
	return plan, want[:1]
}

func cliModelYAML(tb testing.TB, docs []map[string]any) string {
	tb.Helper()
	ordered := slices.Clone(docs)
	slices.SortFunc(ordered, func(a, b map[string]any) int {
		return cmp.Compare(manifest.DocKind(a), manifest.DocKind(b))
	})
	return documentStream(tb, ordered)
}

func documentStream(tb testing.TB, docs []map[string]any) string {
	tb.Helper()
	var stream strings.Builder
	for _, doc := range docs {
		content, err := yaml.Marshal(doc)
		assert.NoError(tb, err)
		stream.WriteString("---\n")
		stream.Write(content)
	}
	return stream.String()
}

func cliApps(rng *rand.Rand) []Owner {
	const minApps, maxApps = 2, 3
	apps := make([]Owner, minApps+rng.IntN(maxApps-minApps+1))
	token := strconv.FormatUint(uint64(rng.Uint32()), 16)
	for i := range apps {
		ns := fmt.Sprintf("ns-%s-%d", token, rng.IntN(minApps)+1)
		id := fmt.Sprintf("app-%s-%d", token, i)
		apps[i] = Owner{
			Name: id, Namespace: ns, Path: path.Join("workloads", id),
			Role: fmt.Sprintf("role-%d", rng.IntN(minApps)),
		}
	}
	return apps
}

func chooseCLI(seed uint64, rng *rand.Rand, apps []Owner) cliChoice {
	const optionSources, scopeModes = 4, 3
	names := namesFor(seed)
	entries := [...]string{names.label("cluster"), path.Join(names.label("clusters"), apps[0].Name)}
	targets := [...]string{"ks", "kustomization", "kustomizations"}
	formats := [...]string{jsonFormat, yamlFormat}
	options := cliChoice{
		Entry:  entries[rng.IntN(len(entries))],
		Only:   chooseCLIList(rng, seed%optionSources),
		Skip:   chooseCLIList(rng, seed/optionSources%optionSources),
		Target: targets[rng.IntN(len(targets))],
		Format: formats[rng.IntN(len(formats))],
	}
	app := apps[rng.IntN(len(apps))]
	switch rng.IntN(scopeModes) {
	case 0:
		options.Scope = cliScope{Name: app.Name, Namespace: app.Namespace}
	case 1:
		options.Scope.Namespace = app.Namespace
	}
	selectors := [...]string{"", app.Role, "absent"}
	options.Selector = selectors[rng.IntN(len(selectors))]
	options.Missing = cliScope{Name: app.Name, Namespace: "missing-" + app.Namespace}
	const missingContexts = 8
	if seed/missingContexts&1 == 0 {
		options.Missing = cliScope{Name: "missing-" + app.Name, Namespace: app.Namespace}
	}
	return options
}

func chooseCLIList(rng *rand.Rand, source uint64) cliListOption {
	kinds := [...]string{
		manifest.KindConfigMap, manifest.KindSecret, manifest.KindCustomResourceDefinition,
		"configmap", "secret", "customresourcedefinition",
	}
	sample := func() *string {
		order := rng.Perm(len(kinds))
		size := rng.IntN(len(kinds) + 1)
		values := make([]string, 0, size)
		for _, i := range order[:size] {
			values = append(values, kinds[i])
		}
		return new(strings.Join(values, ","))
	}
	var option cliListOption
	if source&1 != 0 {
		option.Argument = sample()
	}
	if source&2 != 0 {
		option.Environment = sample()
	}
	return option
}

func (c *cliChoice) includes(owner *Owner) bool {
	return (c.Scope.Namespace == "" || c.Scope.Namespace == owner.Namespace) &&
		(c.Scope.Name == "" || c.Scope.Name == owner.Name)
}

func (c *cliChoice) prints(kind string) bool {
	var include []string
	if only := c.Only.value(); only != nil && *only != "" {
		include = strings.Split(*only, ",")
	}
	included := slices.Contains(include, kind)
	if len(include) != 0 && !included {
		return false
	}
	if skip := c.Skip.value(); skip != nil {
		return !slices.Contains(strings.Split(*skip, ","), kind)
	}
	return included || (kind != manifest.KindSecret && kind != manifest.KindCustomResourceDefinition)
}

func (c *cliChoice) invocation(verb string, scope cliScope) testfixture.Step {
	argv := []string{verb}
	if c.Target != "" {
		argv = append(argv, c.Target)
	}
	if scope.Name != "" {
		argv = append(argv, scope.Name)
	}
	step := testfixture.Step{ID: verb, Invoke: &testfixture.Invocation{
		Argv: argv, Env: make(map[string]string),
		Code: new(0),
	}}
	return step
}

func (c *cliChoice) step(verb string, scope cliScope) testfixture.Step {
	step := c.invocation(verb, scope)
	argv := step.Invoke.Argv
	if scope.Namespace != "" {
		argv = append(argv, "--namespace", scope.Namespace)
	}
	cache := c.cachePath
	if c.cache != "" {
		cache = cacheToken
	}
	if !c.workingDirectory {
		argv = append(argv, pathFlag, path.Join(cmp.Or(c.root, repoToken), c.Entry))
	}
	argv = append(
		argv,
		concurrencyFlag,
		"2",
		cacheDirFlag,
		cache,
		noProgressFlag,
	)
	step.Invoke.Argv = argv
	step.Invoke.Cache.Name = c.cache
	return step
}

func (c *cliChoice) build() testfixture.Step {
	step := c.step(buildVerb, c.Scope)
	step.Invoke.Argv = append(step.Invoke.Argv, "--output", c.Format)
	c.Only.apply(step.Invoke, onlyKindsFlag)
	c.Skip.apply(step.Invoke, skipKindsFlag)
	return step
}

func (c *cliChoice) get() testfixture.Step {
	step := c.step(getVerb, c.Scope)
	step.Invoke.Argv = append(step.Invoke.Argv, "--output", c.Format)
	if c.Selector != "" {
		c.Sweep.Binding.set(step.Invoke, "--selector", cliRoleLabel+"="+c.Selector)
	}
	return step
}

func (c *cliChoice) diff(comparison comparisonInput, format string) testfixture.Step {
	step := c.step(diffVerb, c.Scope)
	if format != "" {
		step.Invoke.Argv = append(step.Invoke.Argv, "--output", format)
	}
	step.Invoke.ImplicitBase = comparison.implicitBase
	if comparison.flag != "" {
		step.Invoke.Argv = append(step.Invoke.Argv, comparison.flag)
	}
	return step
}

func (o cliListOption) apply(inv *testfixture.Invocation, flag string) {
	if o.Environment != nil {
		inv.Env[optionKey(flag)] = *o.Environment
	}
	if o.Argument != nil {
		inv.Argv = append(inv.Argv, "--"+flag, *o.Argument)
	}
}

func (a *Owner) declaration(source manifest.NamedResource) *kustomizev1.Kustomization {
	object := fluxKustomization(a, source)
	object.Labels = map[string]string{cliRoleLabel: a.Role}
	return object
}

func (a *Owner) inventory(source manifest.NamedResource) map[string]any {
	return map[string]any{
		"kind": manifest.KindKustomization, cliNameKey: a.Name, cliNamespaceKey: a.Namespace,
		cliPathKey: "./" + a.Path, cliSourceRefKey: cliSourceRef(source), cliPruneKey: true, "wait": false,
	}
}

func cliSourceRef(source manifest.NamedResource) map[string]any {
	return map[string]any{"kind": source.Kind, cliNameKey: source.Name, cliNamespaceKey: source.Namespace}
}

func (a *Owner) ownedDocuments(tb testing.TB, objects ...runtime.Object) []map[string]any {
	tb.Helper()
	docs := make([]map[string]any, len(objects))
	for i, obj := range objects {
		docs[i] = a.ownedDocument(tb, obj)
	}
	return docs
}

func (a *Owner) ownedDocument(tb testing.TB, object runtime.Object) map[string]any {
	tb.Helper()
	owned := object.DeepCopyObject()
	metadata, err := meta.Accessor(owned)
	assert.NoError(tb, err)
	metadata.SetLabels(ownerLabels(a.identity()))
	var document map[string]any
	assert.NoError(tb, json.Unmarshal(manifesttest.JSON(owned).Raw, &document))
	return document
}

func (a *Owner) workload() []runtime.Object {
	lines := a.foldedLines()
	expression := lines[0] + "\n\n" + strings.Join(lines[1:], "\n") + "\n"
	return []runtime.Object{
		manifesttest.ConfigMap(a.Namespace, a.Name, map[string]string{"token": a.Name, "expr": expression}),
		a.secret(),
		a.customDefinition(),
	}
}

func (a *Owner) secret() *corev1.Secret {
	return &corev1.Secret{
		Name: a.Name, Namespace: a.Namespace,
		Type: corev1.SecretTypeOpaque, Data: map[string][]byte{"token": []byte(a.Name)},
	}
}

func (a *Owner) customDefinition() *apix.CustomResourceDefinition {
	parts := strings.Split(a.Name, "-")
	return definitionFor(schema.GroupVersionKind{
		Group:   a.Name + ".invalid",
		Version: corev1.SchemeGroupVersion.Version,
		Kind:    "Type" + strings.Join(parts[1:], ""),
	})
}

func definitionFor(kind schema.GroupVersionKind) *apix.CustomResourceDefinition {
	plural, singular := meta.UnsafeGuessKindToResource(kind)
	return &apix.CustomResourceDefinition{
		APIVersion: apix.SchemeGroupVersion.String(), Kind: manifest.KindCustomResourceDefinition,
		Name: plural.Resource + "." + kind.Group,
		Spec: apix.CustomResourceDefinitionSpec{
			Group: kind.Group,
			Scope: apix.NamespaceScoped,
			Names: apix.CustomResourceDefinitionNames{
				Kind:     kind.Kind,
				Plural:   plural.Resource,
				Singular: singular.Resource,
			},
			Versions: []apix.CustomResourceDefinitionVersion{{
				Name: kind.Version, Served: true, Storage: true,
				Schema: &apix.CustomResourceValidation{OpenAPIV3Schema: &apix.JSONSchemaProps{Type: schemaObject}},
			}},
		},
	}
}

func (a *Owner) customObject(name string) *unstructured.Unstructured {
	crd := a.customDefinition()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(
		schema.GroupVersionKind{Group: crd.Spec.Group, Version: crd.Spec.Versions[0].Name, Kind: crd.Spec.Names.Kind},
	)
	obj.SetName(name)
	return obj
}

func (a *Owner) foldedLines() []string {
	indent := "  "
	if strings.HasSuffix(a.Role, "1") {
		indent = "    "
	}
	return []string{
		"dyn(results).all(pod,",
		"",
		fmt.Sprintf("%spod.metadata.name == %q &&", indent, a.Name),
		fmt.Sprintf("%spod.status.phase == %q", indent, corev1.PodRunning),
		")",
	}
}

func (a *Owner) writePackage(tb testing.TB, plan *testfixture.Generated, objects []runtime.Object) {
	tb.Helper()
	members := make([]string, 0, len(objects))
	for _, object := range objects {
		kind := manifest.DocKind(modeledObject(object))
		member := strings.ToLower(kind) + ".yaml"
		members = append(members, member)
		body := manifesttest.Manifests(object)
		if config, ok := object.(*corev1.ConfigMap); ok {
			node, err := kyaml.Parse(body)
			assert.NoError(tb, err)
			node.Field("data").Value.Field("expr").Value.YNode().Style = kyaml.FoldedStyle
			body, err = node.String()
			assert.NoError(tb, err)
			config.Data = foldedConfigMap(tb, body).Data
		}
		plan.Files[path.Join(repository, a.Path, member)] = body
	}
	plan.Files[path.Join(repository, a.Path, kustFile)] = kustResources(members)
}

func foldedConfigMap(tb testing.TB, body string) *corev1.ConfigMap {
	tb.Helper()
	decoded, err := kyaml.Parse(body)
	assert.NoError(tb, err)
	// Kustomize serializes folded scalars once more when converting a resource to JSON.
	raw, err := decoded.MarshalJSON()
	assert.NoError(tb, err)
	var object corev1.ConfigMap
	assert.NoError(tb, json.Unmarshal(raw, &object))
	return &object
}
