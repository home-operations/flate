package fluxgen

import (
	"fmt"
	"path"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	fluxpatch "github.com/fluxcd/pkg/apis/kustomize"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/kustomize/api/types"

	"github.com/home-operations/flate/internal/cli/output"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (p *invalidPackage) authority(tb testing.TB, role uint64) {
	tb.Helper()
	r := p.entryScope
	if r.app.Name < r.peer.Name {
		r.app, r.peer = r.peer, r.app
	}
	if role == unownedBroken || role == unownedLink {
		r.app.Path = r.app.Name
	}
	cmd := r.command
	cmd.Format = yamlFormat
	control := manifesttest.ConfigMap("", r.peer.Name, nil)
	p.files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(p.input)
	p.files[path.Join(r.peer.Path, p.input)] = manifesttest.Manifests(control)
	peer := fluxKustomization(&r.peer, manifest.BootstrapSourceID)
	docs := r.peer.ownedDocuments(tb, control)
	if role >= incidentalSibling {
		p.incidental(tb, role, peer, docs)
		return
	}
	p.files[path.Join(cmd.Entry, kustFile)] = manifesttest.Resources(p.input)
	drivers := []runtime.Object{peer}
	if role < unownedBroken || role == ownedLink {
		drivers = append(drivers, fluxKustomization(&r.app, manifest.BootstrapSourceID))
	}
	p.files[path.Join(cmd.Entry, p.input)] = manifesttest.Manifests(drivers...)
	id := r.app.identity()
	if role >= unownedBroken {
		p.files[kustFile] = manifesttest.Resources(cmd.Entry)
		cmd.Entry, cmd.Format = ".", jsonFormat
		p.linkInput(role)
	} else {
		docs = append(docs, p.requiredInput(tb, role, &id)...)
	}
	for _, driver := range drivers {
		docs = append(docs, modeledObject(driver))
	}
	copyFiles(r.plan.Files, repository, p.files)
	want := &CLIProperty{Stdout: groupedDocuments(tb, cmd.Format, []output.DocumentGroup{{Documents: docs}})}
	if p.reason != "" && (role < unownedBroken || role == ownedLink) {
		want.Code = 1
		want.Stderr = fmt.Sprintf(
			"\n  ✗  %s  %s  %s\n",
			id.Kind,
			id.NamespacedName(),
			p.reason,
		) + persistenceNotice() + "\n  ✗ 1 failed\n"
	}
	r.cached(cmd.build(), want)
	if role == unownedBroken || role == unownedLink {
		cmd.Entry = r.app.Path
		body := jsonOutput(tb, []map[string]any{})
		msg := "\n" + failedEntry(
			cmd.Entry,
			missingEntryResource(cmd.Entry, p.input, false),
		) + persistenceNotice(
			emptyScanMessage(),
		) + "\n  ✗ 1 failed\n"
		if role == unownedBroken {
			body = new("")
			msg = fmt.Sprintf(
				"flate error: entry %s: document 1: yaml: line 2: did not find expected ',' or '}' (invalid YAML)\n",
				path.Join(cmd.Entry, p.input),
			) + persistenceNotice()
		}
		r.cached(cmd.build(), &CLIProperty{Code: 1, Stdout: body, Stderr: msg})
	}
}

func (p *invalidPackage) linkInput(role uint64) {
	filename := path.Join(p.app.Path, p.input)
	if role == unownedBroken {
		p.files[filename] = manifesttest.Truncated(manifesttest.ConfigMap("", p.app.Name, nil))
		return
	}
	p.files[path.Join(p.app.Path, kustFile)] = manifesttest.Resources(p.input)
	link := &testfixture.Symlink{Path: path.Join(repository, filename), Target: p.peer.Name + ".yaml"}
	p.plan.Schema.Overlays = append(
		p.plan.Schema.Overlays,
		testfixture.Overlay{Name: p.value, Operations: []testfixture.Operation{{Symlink: link}}},
	)
	c := &p.plan.Schema.Case
	c.Setup = append(c.Setup, testfixture.Operation{Overlay: p.value})
	p.reason = missingEntryResource("./"+p.app.Path, p.input, false)
}

func invalidIntervalMessage(id manifest.NamedResource) string {
	return fmt.Sprintf(
		"document 1 (%s): %s decode: json: cannot unmarshal array into Go value of type string",
		id,
		id.Kind,
	)
}

func (p *invalidPackage) requiredInput(tb testing.TB, role uint64, id *manifest.NamedResource) []map[string]any {
	tb.Helper()
	recipe := nativeKustomization([]string{p.input})
	dir := p.app.Path
	file := path.Join(dir, p.input)
	p.files[path.Join(dir, p.peer.Name+".yaml")] = manifesttest.Truncated(manifesttest.ConfigMap("", p.value, nil))
	p.files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	if role == requiredSyntax {
		recipe.Resources = []string{p.peer.Name + ".yaml"}
		p.files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
		p.reason = fmt.Sprintf(
			"kustomize build ./%s: accumulating resources: accumulating resources from '%s': %s in File: %[2]s",
			dir,
			recipe.Resources[0],
			decodeError,
		)
		return nil
	}
	if role == incidentalScalar {
		name := p.app.Name + ".yaml"
		value := p.value + "\n"
		p.files[path.Join(dir, name)] = value
		recipe.ConfigMapGenerator = []types.ConfigMapArgs{{Name: p.app.Name, FileSources: []string{name}}}
		p.files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
		selected := manifesttest.ConfigMap(system, p.value, nil)
		p.files[file] = manifesttest.Manifests(selected)
		cm := manifesttest.ConfigMap("", p.app.Name, map[string]string{name: value})
		appendGeneratorHash(tb, cm)
		return p.app.ownedDocuments(tb, cm, selected)
	}
	release := testutil.HelmRelease(p.value, system, p.value, manifest.BootstrapSourceID)
	release.Spec.Suspend = true
	bad := manifesttest.Document(release)
	if role == intervalKustomization {
		bad = manifesttest.Document(manifesttest.Kustomization(system, p.value, "./"+p.value))
	}
	assert.NoError(tb, unstructured.SetNestedStringSlice(bad, []string{}, "spec", "interval"))
	p.reason = invalidIntervalMessage(manifest.DocIdentity(bad))
	var obj runtime.Object = &unstructured.Unstructured{Object: bad}
	p.files[file] = manifesttest.Manifests(obj)
	switch role {
	case intervalGenerated:
		set := operatorSetObject(p.peer.Name, system)
		set.Spec.ResourcesTemplate = p.files[file]
		obj = set
		p.files[file] = manifesttest.Manifests(set)
		*id = manifest.DocIdentity(modeledObject(set))
	case intervalRepaired:
		recipe.Patches = []types.Patch{
			recipePatch(manifest.KindHelmRelease, p.value, replaceOperation("/spec/interval", release.Spec.Interval)),
		}
		obj = release
		p.reason = ""
	case intervalCreated:
		p.files[file] = manifesttest.Manifests(manifesttest.ConfigMap(system, p.value, nil))
		recipe.Patches = []types.Patch{recipePatch(manifest.KindConfigMap, p.value,
			replaceOperation("/apiVersion", manifest.DocAPIVersion(bad)),
			replaceOperation("/kind", manifest.KindHelmRelease),
			fluxpatch.JSON6902{Op: patchAdd, Path: objectSpecPath, Value: manifesttest.JSON(bad["spec"])},
		)}
		delete(bad, "status")
	}
	p.files[path.Join(dir, kustFile)] = manifesttest.YAML(recipe)
	return p.app.ownedDocuments(tb, obj)
}

func (p *invalidPackage) incidental(
	tb testing.TB,
	role uint64,
	owner *kustomizev1.Kustomization,
	docs []map[string]any,
) {
	tb.Helper()
	cmd := p.command
	cmd.Format, cmd.cache = yamlFormat, ""
	peer := &p.peer
	if role == brokenResourceIndex {
		p.files[path.Join(cmd.Entry, p.input)] = manifesttest.Manifests(owner)
		body := string(manifesttest.JSON(nativeKustomization([]string{p.input})).Raw)
		p.files[path.Join(peer.Path, kustFile)] = body[:strings.LastIndex(body, "]")]
		copyFiles(p.plan.Files, repository, p.files)
		reason := "flux kustomize generator: error converting YAML to JSON: yaml: line 1: did not find expected ',' or ']'"
		row := fmt.Sprintf("\n  ✗  %s  %s  %s\n", owner.Kind, peer.identity().NamespacedName(), reason)
		p.invoke(cmd.build(), &CLIProperty{Code: 1, Stdout: new(""), Stderr: row + "\n  ✗ 1 failed\n"})
		p.invoke(
			cmd.step(testVerb, cliScope{}),
			&CLIProperty{Code: 1, Stdout: new(row + "\n  ✗ 0 passed · 1 failed   <DUR>\n")},
		)
		return
	}
	cmd.Entry = "."
	p.files[p.input] = manifesttest.Manifests(owner)
	id := peer.identity()
	report := passedTests(id)
	bad := p.app.Name + ".yaml"
	dir := peer.Path
	if role == incidentalComponent {
		dir = p.app.Path
		component := fluxKustomization(&p.app, manifest.BootstrapSourceID)
		component.Spec.Suspend = true
		p.files[bad] = manifesttest.Manifests(component)
		p.files[kustFile] = manifesttest.Resources(p.input, bad)
		p.files[path.Join(dir, kustFile)] = manifesttest.YAML(
			&types.Kustomization{
				APIVersion: types.ComponentVersion,
				Kind:       types.ComponentKind,
				Resources:  []string{bad},
			},
		)
		docs = append(docs, modeledObject(owner), modeledObject(component))
		report = new(
			fmt.Sprintf(
				"\n%s  ‒  %s  %s  suspended\n\n  ✓ 1 passed · 1 skipped   <DUR>\n",
				passedRows(id),
				id.Kind,
				p.app.identity().NamespacedName(),
			),
		)
	}
	p.files[path.Join(dir, bad)] = manifesttest.Truncated(manifesttest.ConfigMap("", p.value, nil))
	copyFiles(p.plan.Files, repository, p.files)
	p.invoke(
		cmd.build(),
		&CLIProperty{Stdout: groupedDocuments(tb, cmd.Format, []output.DocumentGroup{{Documents: docs}})},
	)
	p.invoke(cmd.step(testVerb, cliScope{}), &CLIProperty{Stdout: report})
}
