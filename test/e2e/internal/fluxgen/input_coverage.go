package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/kustomize/api/builtins" //nolint:staticcheck // Kustomize exposes the plugin types only here.
	"sigs.k8s.io/kustomize/api/hasher"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/yaml"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	transformedNamespace = iota
	changedConsumer
	changedInterval
	sharedComponent
	localComponent
	readVariable
	unusedVariable
	readerInterval
	standaloneConfig
	standaloneSecret
	chartGenerators
	expandedGenerators
	detachedReader
	dependentGenerator
	// InputCoverageLayouts counts independent package and consumer changes.
	InputCoverageLayouts
)

// GenerateInputCoverage varies the consumer, a shared input and unrelated files.
func GenerateInputCoverage(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	mode := seed % InputCoverageLayouts
	r := newEntryScope(seed, mode)
	switch mode {
	case standaloneConfig, standaloneSecret, chartGenerators, expandedGenerators:
		r.generatorEdits(tb, mode)
	case sharedComponent, localComponent:
		r.componentReach(tb, mode == sharedComponent)
	case dependentGenerator:
		r.generatedDependents(tb, seed)
	case readVariable, unusedVariable, readerInterval, detachedReader:
		r.settingsReach(tb, mode)
	default:
		r.transformedInputs(tb, mode)
	}
	return r.plan, r.want
}

func (r *entryScope) transformedInputs(tb testing.TB, mode uint64) {
	tb.Helper()
	r.peer.Namespace = r.peer.Name
	app, peer := &r.app, &r.peer
	source := manifest.BootstrapSourceID
	declaration := fluxKustomization(app, source)
	original := fluxKustomization(peer, source)
	selected := original.DeepCopy()
	cm := manifesttest.ConfigMap("", peer.Name, map[string]string{providerValue: r.value})
	file, second := app.Name+".yaml", peer.Name+".yaml"
	files := map[string]string{
		path.Join(r.command.Entry, kustFile): manifesttest.Resources(file, second),
		path.Join(r.command.Entry, file):     manifesttest.YAML(declaration),
		path.Join(r.command.Entry, second):   manifesttest.YAML(original),
		path.Join(peer.Path, kustFile):       manifesttest.Resources(second),
		path.Join(peer.Path, second):         manifesttest.YAML(cm),
	}
	if mode == transformedNamespace {
		plugin := manifesttest.Builtin(app.Name, &builtins.NamespaceTransformerPlugin{Namespace: app.Namespace})
		config := nativeKustomization([]string{file})
		config.Images = []types.Image{{Name: app.Workload.Name, NewTag: r.value}}
		entry := nativeKustomization([]string{file})
		entry.Transformers = []string{relativeTo(tb, app.Path, r.value)}
		files[path.Join(app.Path, kustFile)] = manifesttest.YAML(entry)
		files[path.Join(app.Path, file)] = manifesttest.YAML(manifesttest.ConfigMap("", app.Name, nil))
		files[path.Join(r.value, file)] = manifesttest.YAML(plugin)
		files[path.Join(r.value, kustFile)] = manifesttest.YAML(config)
		copyFiles(r.plan.Files, repository, files)
		r.invoke(
			r.command.step(testVerb, cliScope{}),
			&CLIProperty{Stdout: passedTests(app.identity(), peer.identity())},
		)
		return
	}
	generated := r.transformedFile(tb, files)
	edited := maps.Clone(files)
	selected.Spec.Interval.Duration += time.Minute
	if mode == changedConsumer {
		selected.Spec.Interval = original.Spec.Interval
		selected.Spec.PostBuild = &kustomizev1.PostBuild{Substitute: map[string]string{substitutionKey: r.value}}
	}
	edited[path.Join(r.command.Entry, second)] = manifesttest.YAML(selected)
	route := directoryComparison(r.plan, r.command.Entry, files, edited)
	sequence := []map[string]any{modeledObject(selected), peer.ownedDocument(tb, cm)}
	all := append([]map[string]any{modeledObject(declaration), generated}, sequence...)
	r.build(nil, "", &CLIProperty{Documents: all})
	warning := func(prefix string) string {
		return coverageWarning(prefix, app.identity(), source, path.Join(r.value, kustFile))
	}
	if mode == changedConsumer {
		notice := persistenceNotice(warning(""))
		inv := r.build(nil, "", &CLIProperty{Documents: sequence, Stderr: notice})
		inv.Argv = append(inv.Argv, route.flag)
		inv = r.invoke(
			r.command.step(testVerb, cliScope{}),
			&CLIProperty{Stdout: passedTests(peer.identity()), Stderr: notice},
		)
		inv.Argv = append(inv.Argv, route.flag)
	} else {
		base := presentation{documents: []map[string]any{modeledObject(original)}}
		head := presentation{documents: sequence[:1]}
		delta := base.nativeReport(tb, diff.FormatHuman, &head, false)
		for _, ns := range []string{"", peer.Namespace} {
			notice := persistenceNotice()
			if ns == "" {
				notice = persistenceNotice(warning(origSnapshot), warning(currentSnapshot))
			}
			cmd := r.command
			cmd.Scope.Namespace = ns
			r.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: delta, Stderr: notice})
			cmd.Target = imagesTarget
			r.invoke(cmd.diff(route, ""), &CLIProperty{Stdout: new(""), Stderr: notice})
		}
	}
}

func (r *entryScope) transformedFile(tb testing.TB, files map[string]string) map[string]any {
	tb.Helper()
	app := &r.app
	file, first, edited := app.Name+".yaml", app.Name+".txt", r.peer.Name+".txt"
	generator := manifesttest.Builtin(app.Name, &builtins.ConfigMapGeneratorPlugin{FileSources: []string{first}})
	config := nativeKustomization([]string{file})
	config.Patches = []types.Patch{
		{
			Target: &types.Selector{Kind: generator.GetKind()},
			Patch:  manifesttest.JSONPatch("replace", "/files/0", edited),
		},
	}
	entry := nativeKustomization(nil)
	entry.Generators = []string{relativeTo(tb, app.Path, r.value)}
	files[path.Join(r.value, file)] = manifesttest.YAML(generator)
	files[path.Join(r.value, kustFile)] = manifesttest.YAML(config)
	files[path.Join(app.Path, kustFile)] = manifesttest.YAML(entry)
	files[path.Join(app.Path, first)] = app.Name
	files[path.Join(app.Path, edited)] = r.value
	cm := manifesttest.ConfigMap("", app.Name, map[string]string{edited: r.value})
	appendGeneratorHash(tb, cm)
	cm.Annotations = generatorOrigin(tb, relativeTo(tb, app.Path, path.Join(r.value, file)), generator)
	return app.ownedDocument(tb, cm)
}

func coverageWarning(prefix string, owner, source manifest.NamedResource, file string) string {
	return fmt.Sprintf(
		"[%s] %s%s %s: changed-only input coverage is incomplete; render the full tree to inspect all inputs\n      %s:%s: configuration transformations may rewrite plugin file operands",
		manifest.WarnIncompleteInputCoverage,
		prefix,
		manifest.KindKustomization,
		owner.NamespacedName(),
		source,
		file,
	)
}

func appendGeneratorHash(tb testing.TB, cm *corev1.ConfigMap) {
	tb.Helper()
	node, err := yaml.FromMap(manifesttest.Document(cm))
	assert.NoError(tb, err)
	cm.Name = generatorName(tb, node)
}

func generatorName(tb testing.TB, node *yaml.RNode) string {
	tb.Helper()
	suffix, err := new(hasher.Hasher).Hash(node)
	assert.NoError(tb, err)
	return node.GetName() + "-" + suffix
}

// Kustomize wraps long base64 values before hashing and emitting Secret data.
func generatorSecretDocument(tb testing.TB, secret *corev1.Secret, data map[string]string) map[string]any {
	tb.Helper()
	node, err := yaml.FromMap(manifesttest.Document(secret))
	assert.NoError(tb, err)
	assert.NoError(tb, node.LoadMapIntoSecretData(data))
	assert.NoError(tb, node.SetName(generatorName(tb, node)))
	doc, err := node.Map()
	assert.NoError(tb, err)
	return doc
}
