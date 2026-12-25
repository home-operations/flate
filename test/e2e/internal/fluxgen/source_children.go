package fluxgen

import (
	"path"
	"strconv"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	chartutil "helm.sh/helm/v4/pkg/chart/v2/util"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
)

const (
	childRemoved = iota
	childReplaced
	childRenamed
	childRelocated
	childRebound
	childDeleted
	childRelease
	childModes
)

// GeneratePinnedChild contrasts a deleted or replaced consumer with what the tagged package still owns.
func GeneratePinnedChild(tb testing.TB, seed uint64) (*testfixture.Generated, []CLIProperty) {
	tb.Helper()
	r := newTaggedRun(seed)
	parent, child := r.app, r.peer
	file := child.Name + ".yaml"
	branch := path.Join(parent.Path, child.Name)
	config := manifesttest.ConfigMap(parent.Namespace, parent.Name, map[string]string{providerValue: r.value})
	retained := manifesttest.ConfigMap(parent.Namespace, child.Name, nil)
	sibling, childFile := path.Join(branch, parent.Name+".yaml"), path.Join(branch, file)
	files := map[string]string{
		path.Join(parent.Path, kustFile): manifesttest.Resources(file, path.Join(child.Name, file)),
		path.Join(parent.Path, file):     manifesttest.YAML(config),
		path.Join(child.Path, kustFile):  manifesttest.Resources(file),
		path.Join(child.Path, file):      manifesttest.YAML(retained),
	}
	docs := []map[string]any{parent.ownedDocument(tb, config)}
	dirty := map[string]string{}
	entry := path.Join(r.command.Entry, file)
	pinned := fluxKustomization(&parent, r.remote)
	holder := fluxKustomization(&child, r.remote)
	holder.Spec.Path = "./" + branch
	mode := seed % childModes
	switch mode {
	case childDeleted:
		files[entry] = manifesttest.Manifests(pinned, r.git)
		holder.Spec.Path = "./" + child.Path
		files[childFile] = manifesttest.YAML(holder)
		docs = append(docs, parent.ownedDocument(tb, holder), child.ownedDocument(tb, retained))
	case childRelease:
		files[entry] = manifesttest.Manifests(pinned, r.git)
		files[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(file)
		docs = append(docs, r.pinnedRelease(tb, files, dirty, childFile)...)
		docs = append(docs, modeledObject(r.git), modeledObject(pinned))
	default:
		suspended := pinned.DeepCopy()
		suspended.Name, suspended.Spec.SourceRef, suspended.Spec.Suspend = child.Name+"-"+parent.Name, manifesttest.GitSource(
			system,
			system,
		), true
		files[entry] = manifesttest.Manifests(suspended, pinned)
		pub := r.publishLater(files, manifesttest.YAML(r.git), "", true)
		stage := Owner{Namespace: parent.Namespace, Name: r.source.Name + "-" + child.Name}
		publisher := Owner{Namespace: parent.Namespace, Name: r.source.Name}
		docs = append(docs, publisher.ownedDocument(tb, r.git), stage.ownedDocument(tb, pub))
		files[path.Join(branch, kustFile)] = manifesttest.Resources(file, path.Base(sibling))
		files[sibling], dirty[sibling] = manifesttest.YAML(config), manifesttest.Truncated(config)
		var replacement runtime.Object = retained
		if mode != childRemoved {
			replacement = r.taggedChild(mode, holder)
		}
		if mode == childReplaced {
			docs = append(docs, child.ownedDocument(tb, retained))
		}
		files[childFile], dirty[childFile] = manifesttest.YAML(replacement), manifesttest.YAML(holder)
		docs = append(docs, parent.ownedDocument(tb, replacement))
	}
	r.checkout(files, dirty)
	if mode == childDeleted {
		r.plan.Schema.Case.Setup = append(
			r.plan.Schema.Case.Setup,
			testfixture.Operation{Delete: path.Join(repository, childFile)},
		)
	}
	r.build(nil, "", &CLIProperty{Documents: docs})
	r.plan.Schema.Source.Choices = manifesttest.JSON([]any{parent, holder, mode}).Raw
	return r.plan, r.want
}

func (r *sourceRun) taggedChild(mode uint64, holder *kustomizev1.Kustomization) *kustomizev1.Kustomization {
	if mode >= childRenamed {
		holder.Spec.SourceRef = manifesttest.GitSource("", r.app.Name)
	}
	control := holder.DeepCopy()
	control.Spec.Suspend = mode != childReplaced
	switch mode {
	case childReplaced, childRebound:
		control.Spec.SourceRef = manifesttest.GitSource(system, system)
	case childRenamed:
		control.Name += "-" + r.app.Name
	}
	if mode == childRelocated || mode == childReplaced {
		control.Spec.Path = "./" + r.peer.Path
	}
	return control
}

func (r *sourceRun) pinnedRelease(tb testing.TB, files, dirty map[string]string, childFile string) []map[string]any {
	tb.Helper()
	chartDir := path.Join(chartutil.ChartsDir, r.peer.Name)
	release := testutil.HelmRelease(r.peer.Name, r.peer.Namespace, chartDir, r.remote)
	values := map[string]string{providerValue: r.value}
	release.Spec.Values = manifesttest.JSON(values)
	chart := valueChart(r.peer.Name, r.peer.Namespace, "1.0."+strconv.FormatUint(*r.plan.Schema.Source.Seed, 10), false)
	writeChart(files, chartDir, chart)
	files[childFile] = manifesttest.YAML(release)
	docs := []map[string]any{
		r.app.ownedDocument(tb, release),
		configMapModel(testutil.HelmReleaseID(release.Namespace, release.Name), r.peer.Name, values),
	}
	release.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.source.Name})
	dirty[childFile] = manifesttest.YAML(release)
	release.Name = r.source.Name
	dirty[path.Join(r.app.Path, r.source.Name+".yaml")] = manifesttest.YAML(release)
	return docs
}
