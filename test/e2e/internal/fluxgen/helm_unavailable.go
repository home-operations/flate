package fluxgen

import (
	"fmt"
	"path"
	"strings"
	"testing"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *releaseRun) chartAvailability(tb testing.TB, mode uint64) {
	tb.Helper()
	id := r.id()
	r.plan.Schema.Repositories[0] = fixtureRepository(r.source)
	r.plan.Schema.Case.Setup = nil
	image := r.peer.Workload.Image
	const name = "{{ .Release.Name }}"
	pod := &corev1.Pod{Name: name + "-" + r.value, Namespace: id.Namespace}
	pod.Spec.Containers = []corev1.Container{{Name: r.peer.Name, Image: image}}
	cm := manifesttest.ConfigMap(id.Namespace, name, map[string]string{providerValue: valueExpression})
	resources := []runtime.Object{cm, pod}
	r.chart = manifestChart(r.chart.Name(), r.chart.Metadata.Version, resources...)
	remote := manifest.NamedResource{
		Group:     sourcev1.GroupVersion.Group,
		Kind:      sourcev1.OCIRepositoryKind,
		Name:      r.peer.Name,
		Namespace: id.Namespace,
	}
	missing := r.value
	local := r.files()
	unavailable := r.files()
	file := id.Name + ".yaml"
	for _, tree := range []map[string]string{local, unavailable} {
		tree[path.Join(r.command.Entry, kustFile)] = manifesttest.Resources(file)
	}
	decl := path.Join(r.command.Entry, file)
	localDocs := []runtime.Object{localGitRepository(r.source), r.release}
	blockedDocs := localDocs[:1:1]
	report := diffReport{Changes: []diff.Change{}, Suppressed: []diff.Suppression{}}
	var delta, warnings, images []string
	add := func(owner manifest.NamedResource, old, updated map[string]any) {
		report.Changes = append(report.Changes, documentChange(&diff.Parent{NamedResource: owner}, old, updated))
		delta = append(delta, testutil.UnifiedResource(tb, "", old, updated))
	}
	if mode == removedChart {
		pod.Name = id.Name + "-" + r.value
		pod.Labels = ownerLabels(id)
		add(id, configMapModel(id, id.Name, map[string]string{providerValue: r.value}), nil)
		add(id, modeledObject(pod), nil)
		images = append(images, image)
	} else {
		blocked := testutil.HelmRelease(id.Name, id.Namespace, "", remote)
		blocked.Spec.ChartRef.Namespace = ""
		blocked.Spec.Values = r.release.Spec.Values
		blockedDocs = append(blockedDocs, unavailableChart(remote, missing), blocked)
		reason := fmt.Sprintf("chart source %s skipped: secret %s/%s not found", remote, id.Namespace, missing)
		note := diff.Suppression{
			Parent: diff.Parent{NamedResource: id},
			Side:   sideCurrent,
			Count:  len(resources),
			Reason: reason,
		}
		if mode == unavailableBase {
			note.Side = sideOrig
		}
		report.Suppressed = append(report.Suppressed, note)
		warnings = []string{missingTransport(remote, missing, string(note.Side)), suppressionMessage(&note)}
	}
	if mode == unavailablePeer {
		sibling := r.release.DeepCopy()
		sibling.Name = r.peer.Name
		localDocs = append(localDocs, sibling)
		updated := sibling.DeepCopy()
		updated.Spec.Values = manifesttest.JSON(map[string]string{providerValue: r.peer.Name})
		blockedDocs = append(blockedDocs, updated)
		owner := testutil.HelmReleaseID(id.Namespace, sibling.Name)
		add(
			owner,
			configMapModel(owner, owner.Name, map[string]string{providerValue: r.value}),
			configMapModel(owner, owner.Name, map[string]string{providerValue: r.peer.Name}),
		)
	}
	local[decl], unavailable[decl] = manifesttest.Manifests(localDocs...), manifesttest.Manifests(blockedDocs...)
	if mode == unavailableBase {
		local, unavailable = unavailable, local
	}
	route := directoryComparison(r.plan, r.command.Entry, local, unavailable)
	notice := persistenceNotice(warnings...)
	r.compareChart(tb, route, &CLIProperty{Stdout: new(strings.Join(delta, "\n")), Stderr: notice}, report)
	r.command.Target = imagesTarget
	inv := r.invoke(
		r.command.diff(route, ""),
		&CLIProperty{Stdout: listedImages(tb, cliNameKey, images), Stderr: notice},
	)
	inv.Argv = append(inv.Argv, allowChartInputs, "--include-removed")
}
