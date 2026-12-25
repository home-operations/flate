package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

// GenerateSyncSkip keeps unreadable input diagnostics while a chart installs a new source view.
func GenerateSyncSkip(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	c := generateComposition(seed)
	edge := c.Graph.Placements[0]
	app, child := c.Graph.Owners[edge.Subject], c.Graph.Owners[edge.Peer]
	source := repositorySource(seed)
	plan := generatedCheckout(seed, source)
	chart := source.Name
	source.Name = system
	installer := Owner{Name: chart, Namespace: source.Namespace, Path: chart}
	app.Namespace, child.Namespace = source.Namespace, child.Name
	entry := Owner{Name: source.Name, Namespace: source.Namespace, Path: c.Graph.Entry}
	instance := syncInstance(plan, source, "./"+entry.Path)
	release := syncInstaller(plan, source, instance, installer.Name)
	release.Namespace = source.Namespace
	reader := fluxKustomization(&child, source)
	reader.Spec.PostBuild = &kustomizev1.PostBuild{
		SubstituteFrom: []kustomizev1.SubstituteReference{{Kind: manifest.KindSecret, Name: app.Name}},
	}
	input := encryptedInput(child.Namespace, app.Name, c.Graph.Value, app.Name)
	oci := source
	oci.Name, oci.Kind, oci.Namespace = child.Name, sourcev1.OCIRepositoryKind, child.Namespace
	registry := ChartOrigin{Source: oci, Name: app.Name, Versions: []string{installer.Name}}
	unreachable := testutil.HelmRelease(child.Name, child.Namespace, "", oci)
	invalid := manifesttest.ConfigMap(child.Namespace, "${"+substitutionKey+"}", nil)
	copyFiles(plan.Files, repository, map[string]string{
		path.Join(source.Name, app.Name+".yaml"):    manifesttest.YAML(fluxKustomization(&app, source)),
		path.Join(app.Path, installer.Name+".yaml"): manifesttest.YAML(fluxKustomization(&installer, source)),
		path.Join(app.Path, child.Name+".yaml"): manifesttest.Manifests(
			reader,
			input,
		),
		path.Join(installer.Path, installer.Name+".yaml"): manifesttest.YAML(release),
		path.Join(entry.Path, app.Name+".yaml"): manifesttest.YAML(
			manifesttest.ConfigMap(app.Namespace, app.Name, nil),
		),
		path.Join(child.Path, child.Name+".yaml"): manifesttest.Manifests(
			invalid,
			unreachable,
			registry.ociRepository(),
		),
	})
	registryCredentials(tb, plan, registry.host())
	command := cliChoice{Entry: ".", Target: allTarget}
	r := newCLIRun(plan, []any{instance, reader, registry}, &command)
	plan.Schema.Case = syncCase()
	owners := []string{
		app.identity().NamespacedName(),
		entry.identity().NamespacedName(),
		installer.identity().NamespacedName(),
	}
	slices.Sort(owners)
	report := fmt.Sprintf(
		"\n  ‒  Kustomization  %s  cannot render offline: unreadable inputs substituteFrom Secret %s/%s key %q (reference 1): document 1: ConfigMap missing metadata.name\n",
		child.identity().NamespacedName(),
		input.GetNamespace(),
		input.GetName(),
		substitutionKey,
	)
	const row = "  ✓  Kustomization  "
	report += row + strings.Join(owners, "\n"+row) + "\n"
	report += fmt.Sprintf(
		"  ✓  HelmRelease    %s/%s\n\n  ✓ 4 passed · 1 skipped   <DUR>\n",
		release.Namespace,
		release.Name,
	)
	warning := warningNotice(unreadableVariable(manifest.DocIdentity(input.Object), ""))
	r.invoke(command.step(testVerb, cliScope{}), &CLIProperty{Stdout: &report, Stderr: warning})
	r.configureRegistry()
	return plan, r.want
}

func encryptedInput(namespace, name, value, mac string) *unstructured.Unstructured {
	input := &corev1.Secret{
		Name: name, Namespace: namespace,
		StringData: map[string]string{substitutionKey: encryptedValue([]byte(value), namespace, name)},
	}
	return opaqueDocument(input, mac)
}
