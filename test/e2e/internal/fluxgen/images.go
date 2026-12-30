package fluxgen

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/opencontainers/go-digest"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func (r *entryScope) imageWorkloads(tb testing.TB, tag uint64, noise bool) *presentation {
	tb.Helper()
	a, peer := &r.app, &r.peer
	seed := *r.plan.Schema.Source.Seed
	worker, declared, env := image("worker-"+a.Name, tag), image("remote-"+peer.Name, tag), image("env-"+a.Name, tag)
	cron, debug := image("job-"+peer.Name, seed), image("debug-"+a.Name, seed)
	deploy := deployment(a.Workload, a.Namespace, r.value)
	record, address := a.Name+"_request:burnrate", "0.0.0.0:80"
	if noise {
		record, address = peer.Name+"_request:burnrate", "127.0.0.1:9234"
	}
	deploy.Annotations = map[string]string{"record": record, "address": address}
	pod := &deploy.Spec.Template.Spec
	pod.InitContainers = []corev1.Container{{Name: peer.Name, Image: peer.Workload.Image}}
	pod.Containers = append(pod.Containers,
		corev1.Container{Name: a.Name, Image: worker, Env: []corev1.EnvVar{{Name: "TOOL_IMAGE", Value: env}}},
		corev1.Container{Name: peer.Name, Image: a.Name},
		corev1.Container{Name: "clone-" + a.Workload.Name, Image: a.Workload.Image})
	job := &batchv1.CronJob{Name: peer.Name, Namespace: a.Namespace}
	job.Spec.Schedule = fmt.Sprintf("%d * * * *", seed%uint64(time.Hour/time.Minute))
	job.Spec.JobTemplate.Spec.Template.Spec = corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever, InitContainers: pod.InitContainers,
		Containers: []corev1.Container{{Name: peer.Name, Image: cron}},
	}

	obj := a.customObject(a.Name)
	obj.SetNamespace(a.Namespace)
	obj.SetAnnotations(map[string]string{"tag": fmt.Sprintf("0.1.%d@%s", seed, digest.FromString(r.value))})
	template, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers:          []corev1.Container{{Name: a.Name, Image: worker}},
		EphemeralContainers: []corev1.EphemeralContainer{{Name: peer.Name, Image: debug}},
	}})
	assert.NoError(tb, err)
	assert.NoError(tb, unstructured.SetNestedField(obj.Object, declared, "spec", "imageName"))
	device := "device-" + a.Name
	component := map[string]any{"repository": "example.test", "image": device, "version": strconv.FormatUint(tag, 36)}
	assert.NoError(tb, unstructured.SetNestedMap(obj.Object, component, "spec", "device"))
	assert.NoError(tb, unstructured.SetNestedMap(obj.Object, template, "spec", "worker", "template"))
	name := a.Name + ".yaml"
	return &presentation{
		files: map[string]string{
			path.Join(r.command.Entry, name): manifesttest.Manifests(fluxKustomization(a, manifest.BootstrapSourceID)),
			path.Join(a.Path, kustFile):      manifesttest.Resources(name),
			path.Join(a.Path, name):          manifesttest.Manifests(deploy, job, obj),
		},
		images: []string{
			worker, declared, env, cron, debug, image(device, tag), a.Name, a.Workload.Image, peer.Workload.Image,
		},
	}
}

func (r *entryScope) imageInventory(tb testing.TB, seed uint64) {
	tb.Helper()
	a, cmd := &r.app, r.command
	cmd.Target = imagesTarget
	file := path.Join(a.Path, a.Name+".yaml")
	base := r.imageWorkloads(tb, seed, false)
	images := base.images
	empty := maps.Clone(base.files)
	empty[file] = manifesttest.Manifests(manifesttest.ConfigMap(a.Namespace, a.Name, nil))
	route := directoryComparison(r.plan, cmd.Entry, base.files, empty)
	reverse := comparisonInput{flag: "--path-orig=" + path.Join(repoToken, cmd.Entry)}
	for _, format := range []string{"", cliNameKey, yamlFormat, jsonFormat} {
		cmd.Format, cmd.root = format, repoToken
		get := cmd.step(getVerb, cmd.Scope)
		style := tableFormat
		if format != "" {
			get, style = cmd.get(), format
		}
		r.invoke(get, &CLIProperty{Stdout: listedImages(tb, style, nil)})
		unchanged := comparisonInput{flag: baseFlag + "=" + plumbing.HEAD.String()}
		r.invoke(
			cmd.diff(unchanged, format),
			&CLIProperty{
				Stdout: listedImages(tb, format, []string{}),
				Stderr: persistenceNotice(unchangedWarnings()...),
			},
		)
		if format != "" {
			cmd.root = baselineToken
			output := &CLIProperty{Stdout: listedImages(tb, format, images)}
			r.invoke(cmd.get(), output)
			r.invoke(cmd.diff(reverse, format), output)
		}
	}
	cmd.root = baselineToken
	r.invoke(
		cmd.diff(route, jsonFormat),
		&CLIProperty{
			Stdout: listedImages(tb, jsonFormat, []string{}),
			Stderr: persistenceNotice(sameRootWarnings(baselineToken)...),
		},
	)
	cmd.root, cmd.Format = repoToken, tableFormat
	noise := r.imageWorkloads(tb, seed, true)
	r.edit(file, noise.files[file])
	r.invoke(cmd.get(), &CLIProperty{Stdout: listedImages(tb, cmd.Format, images)})
	r.imageDelta(tb, route, images, noise.images)
	changed := r.imageWorkloads(tb, seed+1, false)
	r.edit(file, changed.files[file])
	r.imageDelta(tb, route, images, changed.images)
	r.command.root = baselineToken
	r.imageDelta(tb, reverse, changed.images, images)
}

func (r *entryScope) imageDelta(tb testing.TB, route comparisonInput, before, after []string) {
	tb.Helper()
	cmd := r.command
	cmd.Target = imagesTarget
	added := make([]string, 0, len(after))
	for _, name := range after {
		if !slices.Contains(before, name) {
			added = append(added, name)
		}
	}
	r.invoke(cmd.diff(route, cliNameKey), &CLIProperty{Stdout: listedImages(tb, cliNameKey, added)})
	for _, name := range before {
		if !slices.Contains(after, name) {
			added = append(added, name)
		}
	}
	inv := r.invoke(cmd.diff(route, cliNameKey), &CLIProperty{Stdout: listedImages(tb, cliNameKey, added)})
	inv.Argv = append(inv.Argv, "--include-removed")
}
