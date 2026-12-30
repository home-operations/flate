package fluxgen

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"

	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil"
)

const updatedReplicas int32 = 2

func (r *entryScope) transferFiles(source manifest.NamedResource, from, to *Owner) map[string]string {
	files := make(map[string]string)
	for _, a := range []*Owner{from, to} {
		files[path.Join(r.command.Entry, a.Name+".yaml")] = manifesttest.Manifests(fluxKustomization(a, source))
		stable := r.clusterMarker(a)
		files[path.Join(a.Path, stable.Name+".yaml")] = manifesttest.Manifests(stable)
		files[path.Join(a.Path, kustFile)] = manifesttest.Resources(stable.Name + ".yaml")
	}
	return files
}

func (a *Owner) movedDocument(
	tb testing.TB,
	move *testfixture.ProducerMove,
	old, current map[string]any,
) diff.Change {
	tb.Helper()
	parent := diff.Parent{NamedResource: a.identity(), Path: a.Path}
	row := documentChange(&parent, old, current)
	move.APIVersion, move.Kind, move.Namespace, move.Name = row.APIVersion, row.Kind, row.Namespace, row.Name
	move.To = testfixture.Producer{NamedResource: a.identity()}
	endpoints := struct{ From, To diff.Parent }{
		diff.Parent{NamedResource: move.From.NamedResource},
		diff.Parent{NamedResource: move.To.NamedResource},
	}
	assert.NoError(tb, json.Unmarshal(manifesttest.JSON(endpoints).Raw, &row.ProducerChange))
	return row
}

func transitionMessage(move *testfixture.ProducerMove) string {
	return fmt.Sprintf(
		"%s %s/%s producer: %s %s -> %s %s\n",
		move.Kind,
		move.Namespace,
		move.Name,
		move.From.Kind,
		move.From.NamespacedName(),
		move.To.Kind,
		move.To.NamespacedName(),
	)
}

func (r *entryScope) transferSide(from, to *Owner, layout uint64, side Side) packageState {
	source := repositorySource(*r.plan.Schema.Source.Seed)
	instance := syncInstance(r.plan, source, "./"+r.command.Entry)
	files := r.transferFiles(source, from, to)
	files[path.Join(r.command.Entry, instance.Name+".yaml")] = manifesttest.Manifests(instance)
	app := deployment(r.app.Workload, r.app.Namespace, r.value)
	app.Spec.Replicas = new(int32(1))
	file := r.value + ".yaml"
	active := from
	if side == Head {
		active = to
		if layout == movedContent || layout == movedConflict || layout == movedReverse {
			app.Spec.Replicas = new(updatedReplicas)
			app.Labels = map[string]string{r.peer.Name: r.value}
		}
		if layout == movedConflict || layout == movedReverse {
			losing := app.DeepCopy()
			losing.Labels = nil
			losing.Spec.Replicas = new(*app.Spec.Replicas + 1)
			files[path.Join(from.Path, kustFile)] = manifesttest.Resources(from.Name+".yaml", file)
			files[path.Join(from.Path, file)] = manifesttest.Manifests(losing)
		}
	}
	files[path.Join(active.Path, kustFile)] = manifesttest.Resources(active.Name+".yaml", file)
	files[path.Join(active.Path, file)] = manifesttest.Manifests(app)
	return packageState{files: files, resource: modeledObject(app)}
}

func (r *entryScope) transfer(tb testing.TB, layout uint64) {
	tb.Helper()
	if layout == movedClusters {
		r.command.Entry = r.clusterRoots()[0]
	}
	a, b := r.app, r.peer
	if a.Name > b.Name {
		a, b = b, a
	}
	a.Namespace, b.Namespace = system, system
	cmd := r.command
	left, right := r.transferSide(&a, &b, layout, Base), r.transferSide(&a, &b, layout, Head)
	if layout == movedReverse {
		a, b = b, a
		left, right = right, left
	}
	before, after := left.files, right.files
	move := testfixture.ProducerMove{From: testfixture.Producer{NamedResource: a.identity()}}
	row := b.movedDocument(tb, &move, left.resource, right.resource)
	report := diffReport{Changes: []diff.Change{row}, Suppressed: []diff.Suppression{}}
	want := CLIProperty{Moves: []testfixture.ProducerMove{move}, Stdout: jsonOutput(tb, report)}
	if layout == movedPartial {
		missing := Owner{Name: r.value, Namespace: system, Path: r.value}
		source := repositorySource(*r.plan.Schema.Source.Seed)
		root := Owner{Name: source.Name, Namespace: system, Path: cmd.Entry}
		owner := fluxKustomization(&missing, source)
		after[path.Join(cmd.Entry, missing.Name+".yaml")] = manifesttest.Manifests(owner)
		parent := diff.Parent{NamedResource: root.identity(), Path: root.Path}
		report.Changes = append(report.Changes, documentChange(&parent, nil, root.ownedDocument(tb, owner)))
		want.Stdout = jsonOutput(tb, report)
		want.Code = 1
		want.Stderr = fmt.Sprintf(
			"\n  ✗  current snapshot: %s  %s  %s\n",
			manifest.KindKustomization,
			missing.identity().NamespacedName(),
			missingCheckoutPath(missing.Path),
		) + persistenceNotice() + "\n  ✗ 1 failed\n"
	}
	if layout == movedConflict || layout == movedReverse {
		prefix := currentSnapshot
		if layout == movedReverse {
			prefix = origSnapshot
			a, b = b, a
		}
		want.Stderr = persistenceNotice(
			producerConflict(manifest.DocIdentity(right.resource), prefix, a.identity(), b.identity().String()),
		)
	}
	if layout == movedClusters {
		cmd.Entry = "."
		want.Moves[0].Cluster = r.command.Entry
		peer := r.pairedTransfer(tb, before, after, &a)
		groups := []ChangeGroup{
			{Cluster: r.command.Entry, Changes: report.Changes, Suppressed: []diff.Suppression{}},
			peer,
		}
		want.Stdout = jsonOutput(tb, groups)
		want.Stderr = persistenceNotice() + partitionSummary(
			[]*partition{{root: r.command.Entry}, {root: peer.Cluster}},
		)
	}
	route := directoryComparison(r.plan, cmd.Entry, before, before)
	r.editFiles(before, after)
	r.invoke(cmd.diff(route, jsonFormat), &want).ProbeExits = [2]int{0, want.Code}
	if layout != movedPartial {
		r.invoke(cmd.diff(baseRoute(), jsonFormat), &want)
	}
	if layout == movedReport {
		r.transferFormats(route, &move, report.Changes)
	}
}

func (r *entryScope) transferFormats(route comparisonInput, move *testfixture.ProducerMove, changes []diff.Change) {
	for _, style := range diff.Formats() {
		if style == diff.FormatJSON {
			continue
		}
		test := CLIProperty{Moves: []testfixture.ProducerMove{*move}}
		if style == diff.FormatHTML {
			test.HTML = []ChangeGroup{{Changes: changes}}
		} else {
			test.Stdout = new(transitionMessage(move))
		}
		r.invoke(r.command.diff(route, string(style)), &test)
	}
}

func (r *entryScope) pairedTransfer(tb testing.TB, before, after map[string]string, from *Owner) ChangeGroup {
	tb.Helper()
	roots := r.clusterRoots()
	source := repositorySource(*r.plan.Schema.Source.Seed)
	owner := Owner{Name: from.Name, Namespace: from.Namespace, Path: path.Join(r.value, roots[1])}
	instance := syncInstance(r.plan, source, "./"+roots[1])
	app := deployment(r.app.Workload, r.app.Namespace, r.peer.Name)
	app.Spec.Replicas = new(updatedReplicas)
	member := r.value + ".yaml"
	files := map[string]string{
		path.Join(roots[1], instance.Name+".yaml"): manifesttest.Manifests(instance, fluxKustomization(&owner, source)),
		path.Join(owner.Path, kustFile):            manifesttest.Resources(member),
		path.Join(owner.Path, member):              manifesttest.Manifests(app),
	}
	maps.Copy(before, files)
	maps.Copy(after, files)
	extra := r.clusterMarker(&owner)
	after[path.Join(owner.Path, extra.Name+".yaml")] = manifesttest.Manifests(extra)
	after[path.Join(owner.Path, kustFile)] = manifesttest.Resources(member, extra.Name+".yaml")
	parent := diff.Parent{NamedResource: owner.identity(), Path: owner.Path}
	added := documentChange(&parent, nil, owner.ownedDocument(tb, extra))
	return ChangeGroup{Cluster: roots[1], Changes: []diff.Change{added}, Suppressed: []diff.Suppression{}}
}

func (r *entryScope) transferSet(tb testing.TB) {
	tb.Helper()
	reporter, recipient := r.app, r.peer
	reporter.Namespace, recipient.Namespace = system, system
	ns := r.app.Namespace
	set := operatorSetObject(recipient.Name, corev1.NamespaceDefault)
	source := &sourcev1.OCIRepository{Name: set.Name, Namespace: ns}
	source.Spec.URL, source.Spec.Suspend = "oci://"+r.value+".invalid/"+source.Name, true
	release := testutil.HelmRelease(set.Name, ns, "", manifest.DocIdentity(modeledObject(source)))
	release.Spec.Suspend = true
	const extensionKinds = 3
	const suspendedKinds = 2
	objects := make([]runtime.Object, 0, suspendedKinds+extensionKinds)
	objects = append(objects, release, source)
	for i, owner := range r.allOwners[:extensionKinds] {
		obj := owner.customObject(set.Name)
		obj.SetNamespace(ns)
		if i == 0 {
			assert.NoError(tb, unstructured.SetNestedField(obj.Object, r.value, "spec", "secretName"))
		}
		objects = append(objects, obj)
	}
	set.Spec.Resources = setTemplates(objects...)
	r.command.Entry = "."
	cmd := r.command
	cmd.Scope.Namespace = ns
	files := r.transferFiles(manifest.BootstrapSourceID, &reporter, &recipient)
	file := r.value + ".yaml"
	setFile := path.Join(reporter.Path, file)
	files[setFile] = manifesttest.Manifests(set)
	head := maps.Clone(files)
	files[path.Join(reporter.Path, kustFile)] = manifesttest.Resources(reporter.Name+".yaml", file)
	head[path.Join(recipient.Path, kustFile)] = manifesttest.Resources(recipient.Name+".yaml", file)
	head[path.Join(recipient.Path, file)] = manifesttest.Manifests(objects...)
	route := directoryComparison(r.plan, cmd.Entry, files, head)
	note := suspendedSnapshots(testutil.HelmReleaseID(ns, set.Name))
	expected := &CLIProperty{Stderr: persistenceNotice(suppressionMessage(&note))}
	from := testfixture.Producer{NamedResource: manifest.DocIdentity(modeledObject(set)), Path: setFile}
	to := testfixture.Producer{NamedResource: recipient.identity()}
	messages := make([]string, len(objects))
	for i, object := range objects {
		doc := modeledObject(object)
		id := manifest.DocIdentity(doc)
		move := testfixture.ProducerMove{
			APIVersion: manifest.DocAPIVersion(doc),
			Kind:       id.Kind,
			Namespace:  id.Namespace,
			Name:       id.Name,
			From:       from,
			To:         to,
		}
		expected.Moves = append(expected.Moves, move)
		messages[i] = transitionMessage(&move)
	}
	slices.Sort(messages)
	expected.Stdout = new(strings.Join(messages, "\n"))
	r.invoke(cmd.diff(route, diffVerb), expected)
}
