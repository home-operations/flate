package fluxgen

import (
	"encoding/base64"
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"strconv"
	"testing"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"
	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"

	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"
	"sigs.k8s.io/kustomize/kyaml/resid"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

const (
	fluxVersion    = "2.x"
	instanceValues = "instance"
)

type patchedSelfSync struct {
	Entry            string `json:"entry"`
	Sync             string `json:"sync"`
	Installer        string `json:"installer"`
	App              string `json:"app"`
	Namespace        string `json:"namespace"`
	InlineReferences bool   `json:"inlineReferences"`
	Workload         string `json:"workload"`
	Key              string `json:"key"`
	Before           string `json:"before"`
	After            string `json:"after"`
}

// GeneratePatchedSelfSync pairs one package member edit with an excluded sibling edit.
func GeneratePatchedSelfSync(payload []byte) func(testing.TB, uint64) (*testfixture.Generated, []CLIProperty) {
	return func(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
		tb.Helper()

		const nested, limit = 2, 48
		rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // Stable per-seed layout.
		name := func(role string) string { return fmt.Sprintf("%s-%x", role, rng.Uint32()) }
		s := patchedSelfSync{
			Entry:            "./",
			Installer:        name("installer"),
			App:              name("app"),
			Namespace:        name("apps"),
			InlineReferences: seed&1 != 0,
			Workload:         name("workload"),
			Key:              name("key"),
			Before:           name("base"),
			After:            name("head") + base64.StdEncoding.EncodeToString(payload[:min(len(payload), limit)]),
		}
		if seed&nested != 0 {
			s.Entry = "./" + path.Join(name("clusters"), name("site")) + "/"
		}
		source := repositorySource(seed)
		s.Sync = source.Name
		plan := generatedCheckout(seed, source)
		schema := &plan.Schema
		base := s.syncOwners(tb, source)
		const maxMinutes = 15
		retry := fmt.Sprintf("%dm", 1+rng.IntN(maxMinutes))
		instance := syncInstance(plan, source, s.Entry)
		instance.Spec.Distribution = fluxopv1.Distribution{
			Version:  fluxVersion,
			Registry: name("registry") + ".invalid/" + s.Installer,
		}
		instance.Spec.Kustomize = &fluxopv1.Kustomize{Patches: []fluxpatch.Patch{{
			Target: &fluxpatch.Selector{Kind: kustomizev1.KustomizationKind, Name: source.Name},
			Patch:  addPatch("/spec/retryInterval", retry),
		}}}
		release := syncInstaller(plan, source, instance, s.Installer)
		installer := nativeKustomization([]string{release.Name + ".yaml"})
		installer.Namespace = source.Namespace
		base[path.Join(s.Entry, s.Installer, installer.Resources[0])] = manifesttest.Manifests(release)
		base[path.Join(s.Entry, s.Installer, kustFile)] = manifesttest.YAML(installer)
		app := nativeKustomization([]string{s.Workload + ".yaml"})
		app.Namespace = s.Namespace
		base[path.Join(s.Entry, s.App, kustFile)] = manifesttest.YAML(app)
		workload := path.Join(s.Entry, s.App, app.Resources[0])
		other := name("excluded")
		decoy := path.Join(path.Dir(workload), other+".yaml")
		snapshot := func(files map[string]string, value, excluded string) {
			files[workload] = manifesttest.YAML(manifesttest.ConfigMap("", s.Workload, map[string]string{s.Key: value}))
			files[decoy] = manifesttest.YAML(
				manifesttest.ConfigMap(other, s.Workload, map[string]string{s.Key: excluded}),
			)
		}
		snapshot(base, s.Before, name("base"))
		copyFiles(plan.Files, repository, base)
		head := maps.Clone(base)
		snapshot(head, s.After, name("head"))
		schema.Overlays = []testfixture.Overlay{writeOverlay(plan.Files, s.Workload, base, head)}
		command := cliChoice{Target: allTarget, Entry: s.Entry}
		run := newCLIRun(plan, s, &command)
		schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
		schema.Case.Steps = []testfixture.Step{overlayStep(s.Workload, s.Workload)}
		invoke := func(verb string, args ...string) testfixture.Step {
			step := command.step(verb, cliScope{})
			step.Invoke.Argv = append(step.Invoke.Argv, baseFlag, "@@commit:"+baseCommit+"@@")
			step.Invoke.Argv = append(step.Invoke.Argv, args...)
			return step
		}
		run.invoke(invoke(testVerb), &CLIProperty{Stdout: passedTests(
			testutil.KustomizationID(source.Namespace, s.App),
			testutil.KustomizationID(source.Namespace, s.Installer),
			testutil.KustomizationID(source.Namespace, s.Sync),
			testutil.HelmReleaseID(source.Namespace, s.Installer), source)})
		text := fmt.Sprintf(
			"\ndata.%s  (v1/ConfigMap/%s/%s)\n  ± value change\n    - %s\n    + %s\n\n",
			s.Key,
			s.Namespace,
			s.Workload,
			s.Before,
			s.After,
		)
		run.invoke(invoke(diffVerb), &CLIProperty{Stdout: &text})
		owner := testutil.KustomizationID(source.Namespace, s.App)
		inventory := func(value string) []map[string]any {
			cm := manifesttest.ConfigMap(s.Namespace, s.Workload, map[string]string{s.Key: value})
			cm.Labels = ownerLabels(owner)
			return []map[string]any{modeledObject(cm)}
		}
		run.invoke(
			invoke(diffVerb, "-o", jsonFormat),
			&CLIProperty{Before: inventory(s.Before), Documents: inventory(s.After)},
		)
		return plan, run.want
	}
}

const patchAdd = "add"

func addPatch(pointer string, value any) string {
	return manifesttest.JSONPatch(patchAdd, pointer, value)
}

func (s *patchedSelfSync) syncOwners(tb testing.TB, source manifest.NamedResource) map[string]string {
	tb.Helper()
	files := make(map[string]string)
	root := nativeKustomization(nil)
	gvk := resid.NewGvk(kustomizev1.GroupVersion.Group, kustomizev1.GroupVersion.Version, kustomizev1.KustomizationKind)
	patch := types.Patch{
		Target: &types.Selector{ResId: resid.NewResId(gvk, "")},
		Patch: addPatch(
			"/spec/sourceRef",
			kustomizev1.CrossNamespaceSourceReference{Kind: source.Kind, Name: source.Name},
		),
	}
	if s.InlineReferences {
		patch.Target.Name = s.App
		patch.Patch = addPatch(objectLabelsPath, map[string]string{s.App: s.Workload})
	}
	root.Patches = []types.Patch{patch}
	for _, name := range []string{s.Installer, s.App} {
		file := path.Join(name, source.Name+"-"+name+".yaml")
		root.Resources = append(root.Resources, file)
		owner := fluxKustomization(
			&Owner{Name: name, Namespace: source.Namespace, Path: path.Join(s.Entry, name)},
			source,
		)
		var object runtime.Object = owner
		if !s.InlineReferences {
			// The root patch supplies this required field, which the typed encoder cannot omit.
			raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(owner)
			assert.NoError(tb, err)
			unstructured.RemoveNestedField(raw, "spec", "sourceRef")
			object = &unstructured.Unstructured{Object: raw}
		}
		files[path.Join(s.Entry, file)] = manifesttest.Manifests(object)
	}
	files[path.Join(s.Entry, kustFile)] = manifesttest.YAML(root)
	return files
}

func syncInstance(plan *testfixture.Generated, source manifest.NamedResource, selected string) *fluxopv1.FluxInstance {
	return &fluxopv1.FluxInstance{
		Name:      fluxopv1.DefaultInstanceName,
		Namespace: source.Namespace,
		Spec: fluxopv1.FluxInstanceSpec{
			Sync: &fluxopv1.Sync{
				Name: source.Name,
				Kind: source.Kind,
				URL:  plan.Schema.Repositories[0].Remotes[0].URL,
				Ref:  plan.Schema.Commits[0].Refs[0],
				Path: selected,
			},
		},
	}
}

func syncInstaller(
	plan *testfixture.Generated,
	source manifest.NamedResource,
	instance *fluxopv1.FluxInstance,
	name string,
) *helmv2.HelmRelease {
	chartDir := path.Join(chartutil.ChartsDir, name)
	chart := valueChart(name, source.Namespace, "1.0."+strconv.FormatUint(*plan.Schema.Source.Seed, 10), false)
	chart.Templates[0].Data = []byte("{{ toYaml .Values." + instanceValues + " }}")
	writeChart(plan.Files, path.Join(repository, chartDir), chart)
	release := testutil.HelmRelease(name, "", chartDir, source)
	release.Spec.Chart.Spec.SourceRef.Namespace = ""
	release.Spec.Values = manifesttest.JSON(map[string]any{instanceValues: manifesttest.Document(instance)})
	return release
}
