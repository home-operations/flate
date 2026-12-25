package fluxgen

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/internal/testutil/testfixture"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *orderingRun) missingChain(tb testing.TB, seed uint64) {
	tb.Helper()
	r.source = manifest.BootstrapSourceID
	missing := testutil.KustomizationID(system, r.source.Name+"-"+r.value)
	files := map[string]string{}
	root := r.app.identity()
	const initial, maxAdditional = 2, 3
	readers := make([]Owner, 0, initial+maxAdditional)
	readers = append(readers, r.app, r.peer)
	for i := range 1 + int(seed%maxAdditional) {
		name := fmt.Sprintf("%s-%d", r.value, i)
		readers = append(readers, Owner{Name: name, Namespace: system, Path: r.peer.Path})
	}
	names := make([]string, 0, len(readers))
	notes := make([]diff.Suppression, 0, len(readers))
	ready := Owner{Name: r.root.Name, Namespace: system, Path: r.root.Name}
	files[path.Join(r.root.Path, ready.Name+".yaml")] = manifesttest.YAML(r.owner(&ready))
	files[path.Join(ready.Path, kustFile)] = manifesttest.Resources()
	claim := &corev1.PersistentVolumeClaim{Name: r.peer.Name, Namespace: r.peer.Name}
	claim.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	claim.Spec.Resources.Requests = make(corev1.ResourceList)
	claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("1Gi")
	claimFile := claim.Name + ".yaml"
	files[path.Join(r.peer.Path, kustFile)] = manifesttest.Resources(claimFile)
	files[path.Join(r.peer.Path, claimFile)] = manifesttest.YAML(claim)
	files[path.Join(r.app.Path, kustFile)] = manifesttest.Resources()
	reason := "dependencies failed: " + missing.String() + ": dependency not found"
	for i := range readers {
		consumer := &readers[i]
		id := consumer.identity()
		dep, issue := missing, reason
		if i != 0 {
			consumer.Path = r.peer.Path
			dep = root
			issue = "dependencies failed: " + root.String() + ": " + issue
		}
		ks := r.owner(consumer)
		ks.Spec.DependsOn = []kustomizev1.DependencyReference{{Name: dep.Name}}
		if i != 0 {
			ks.Spec.DependsOn = append(ks.Spec.DependsOn, kustomizev1.DependencyReference{Name: ready.Name})
		}
		file := id.Name + ".yaml"
		files[path.Join(r.root.Path, file)] = manifesttest.YAML(ks)
		names = append(names, id.NamespacedName())
		notes = append(notes, failedSnapshots(id, issue))
	}
	copyFiles(r.plan.Files, repository, files)
	r.plan.Schema.Commits = []testfixture.Commit{syncCommit(baseCommit, "", "", 0)}
	r.plan.Schema.Case.Setup = []testfixture.Operation{{Commit: baseCommit}}
	r.plan.Schema.Source.Choices = manifesttest.JSON(names).Raw
	claim.Annotations = map[string]string{r.root.Name: r.value}
	r.edit(path.Join(r.peer.Path, claimFile), manifesttest.YAML(claim))
	failure := dependencyFailure{
		inputs:  []manifest.NamedResource{missing},
		blocked: slices.Sorted(slices.Values(names)),
	}
	r.checkChain(tb, &failure, names, notes)
}

func (r *orderingRun) checkChain(tb testing.TB, failure *dependencyFailure, names []string, notes []diff.Suppression) {
	tb.Helper()
	const sides = 2
	const kind = "PersistentVolumeClaim"
	noClaims := jsonOutput(tb, []map[string]any{})
	r.build(nil, kind, &CLIProperty{Code: 1, Stdout: noClaims, Stderr: failure.diagnostic("") + failure.summary(1)})
	slices.SortFunc(
		notes,
		func(a, b diff.Suppression) int { return a.Parent.NamedResource.Compare(b.Parent.NamedResource) },
	)
	messages := make([]string, len(notes))
	for i := range notes {
		messages[i] = suppressionMessage(&notes[i])
	}
	stderr := failure.diagnostic("orig snapshot: ") + failure.diagnostic("current snapshot: ")
	stderr += warningNotice(messages...) + failure.summary(sides)
	step := r.command.diff(comparisonInput{flag: baseFlag + "=HEAD"}, "")
	step.Invoke.Argv = append(
		step.Invoke.Argv,
		"--"+skipKindsFlag,
		strings.Join([]string{manifest.KindKustomization, manifest.KindGitRepository, namespaceKind}, ","),
	)
	r.invoke(step, &CLIProperty{Code: 1, Stdout: new(string), Stderr: stderr}).ProbeExits = [2]int{1, 1}
	failure.blocked = names[:2]
	slices.Sort(failure.blocked)
	r.build(&r.peer, kind, &CLIProperty{Code: 1, Stdout: noClaims, Stderr: failure.diagnostic("") + failure.summary(1)})
}
