package resourceset

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/home-operations/flate/internal/testutil/manifesttest"

	corev1 "k8s.io/api/core/v1"

	fluxopv1 "github.com/controlplaneio-fluxcd/flux-operator/api/v1"

	"github.com/home-operations/flate/internal/engine/controllers/base"
	"github.com/home-operations/flate/internal/engine/depwait"
	"github.com/home-operations/flate/internal/engine/resourceset"
	"github.com/home-operations/flate/internal/engine/schedule"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/controllertest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestReconcile_ResourceDataLaterBinary(t *testing.T) {
	t.Parallel()
	for _, supplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("supplied=%t", supplied), func(t *testing.T) {
			t.Parallel()
			testLaterBinaryCopy(t, supplied)
		})
	}
}

func testLaterBinaryCopy(t *testing.T, supplied bool) {
	t.Helper()
	st := store.New()
	tasks := task.NewBounded(2)
	source := manifest.NamedResource{Kind: manifest.KindConfigMap, Name: "source", Namespace: "apps"}
	producer := &manifest.Kustomization{Name: "producer", Namespace: "apps"}
	reader := copyResourceSet("reader", source, "copy")
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		source: {Productions: []manifest.Production{{Owner: producer.Named()}}},
	}}
	c := New(st, tasks, nil)
	c.Configure(base.Options{Index: index})
	c.StartLifecycle()
	st.AddObject(producer)
	st.AddObject(reader)
	st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusPending})
	blocked := make(chan struct{})
	tasks.Go(t.Context(), "reader", func(ctx context.Context) {
		defer close(blocked)
		run := c.ReconcileNode(ctx, reader.Named(), manifest.DrainNone, schedule.Result{})
		defer run.Close()
		assert.Equal(t, run.Outcome(), schedule.Blocked)
		assert.Diff(t, run.Blocked, []manifest.NamedResource{producer.Named()})
		assert.Equal(t, st.GetArtifact(reader.Named(), store.ArtifactContent), nil)
	})
	tasks.Go(t.Context(), "producer", func(context.Context) {
		<-blocked
		data := "ENC[AES256_GCM,data:eA==,iv:eA==,tag:eA==,type:str]"
		doc := sourceDocument(
			source,
			"binaryData",
			map[string]any{"bytes": base64.StdEncoding.EncodeToString([]byte(data))},
		)
		parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
		assert.NoError(t, err)
		st.RecordEmitted(
			producer.Named(),
			&store.Emission{Complete: true, Children: []store.Child{{Obj: parsed.Object, Doc: doc}}},
			nil,
		)
		if supplied {
			replacement := sourceDocument(source, "binaryData", map[string]any{"bytes": "bmV3"})
			parsed, err := manifest.ParseDoc(replacement, manifest.ParseDocOptions{})
			assert.NoError(t, err)
			st.AddDeclaration(store.Declaration{Obj: parsed.Object, Doc: replacement, Role: store.SuppliedDeclaration})
		}
		st.UpdateStatus(producer.Named(), store.StatusInfo{Status: store.StatusReady})
	})
	tasks.BlockTillDone()
	assert.Equal(t, tasks.Failures(), 0)
	status := reconcileData(t, c, reader)
	assert.Equal(t, status.Status, store.StatusReady)
	out := st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission)
	assert.Equal(t, len(out.Manifests), 1)
	warnings := st.Warnings()
	if supplied {
		assert.Diff(t, out.Manifests[0].Document["binaryData"], map[string]any{"bytes": "bmV3"})
		assert.Equal(t, len(warnings), 0)
		return
	}
	assert.Equal(t, out.Manifests[0].Document["binaryData"], nil)
	assert.Equal(t, len(warnings), 1)
	assert.Equal(t, warnings[0].Resource, source)
	assert.Equal(t, warnings[0].Category, manifest.WarnOmittedValues)
}

func TestReconcile_ResourceDataMissingPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, kind string
		allowed    []string
		ready      bool
	}{
		{name: "ConfigMap", kind: manifest.KindConfigMap, ready: true},
		{name: "Secret denied", kind: manifest.KindSecret},
		{name: "Secret allowed", kind: manifest.KindSecret, allowed: []string{manifest.KindSecret}, ready: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := store.New()
			c := New(st, task.NewBounded(2), nil)
			c.Configure(base.Options{Missing: depwait.NewMissingPolicy(tc.allowed)})
			c.StartLifecycle()
			source := manifest.NamedResource{Kind: tc.kind, Namespace: "apps", Name: "absent"}
			for _, name := range []string{"first", "second"} {
				reader := copyResourceSet(name, source, name+"-copy")
				st.AddObject(reader)
				status := reconcileData(t, c, reader)
				if tc.ready {
					assert.Equal(t, status.Status, store.StatusReady)
					assert.Equal(
						t,
						hasRenderedDoc(
							st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission),
							tc.kind,
							name+"-copy",
						),
						true,
					)
				} else {
					assert.Equal(t, status.Status, store.StatusFailed)
					assert.Equal(t, strings.Contains(status.Message, "not found"), true)
				}
			}
			warnings := st.Warnings()
			if tc.ready {
				assert.Equal(t, len(warnings), 1)
				assert.Equal(t, warnings[0].Resource, source)
				assert.Equal(t, warnings[0].Count, 1)
			} else {
				assert.Equal(t, len(warnings), 0)
			}
		})
	}
}

func TestReconcile_ResourceDataReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, field string
		first, next any
	}{
		{kind: manifest.KindConfigMap, field: "binaryData", first: map[string]any{"value": "b2xk"}, next: map[string]any{"value": "bmV3"}},
		{kind: manifest.KindSecret, field: "type", first: "example.test/old", next: "example.test/new"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			t.Parallel()
			source := manifest.NamedResource{Kind: tc.kind, Namespace: "apps", Name: "external"}
			middle := manifest.NamedResource{Kind: tc.kind, Namespace: "apps", Name: "middle"}
			upstream := copyResourceSet("upstream", source, middle.Name)
			downstream := copyResourceSet("downstream", middle, "final")
			start := func() (*Controller, *store.Store) {
				st := store.New()
				c := New(st, task.NewBounded(2), nil)
				c.Configure(base.Options{})
				c.StartLifecycle()
				st.AddObject(upstream)
				st.AddObject(downstream)
				return c, st
			}
			render := func(c *Controller, st *store.Store, value any) *store.Emission {
				doc := sourceDocument(source, tc.field, value)
				parsed, err := manifest.ParseDoc(doc, manifest.ParseDocOptions{})
				assert.NoError(t, err)
				st.AddObject(parsed.Object)
				assert.Equal(t, reconcileData(t, c, upstream).Status, store.StatusReady)
				assert.Equal(t, reconcileData(t, c, downstream).Status, store.StatusReady)
				return st.GetArtifact(downstream.Named(), store.ArtifactContent).(*store.Emission)
			}
			c, st := start()
			before := render(c, st, tc.first)
			after := render(c, st, tc.next)
			fresh, freshStore := start()
			expected := render(fresh, freshStore, tc.next)
			assert.Equal(t, before.Fingerprint != after.Fingerprint, true)
			assert.Equal(t, after.Fingerprint, expected.Fingerprint)
			assert.Diff(t, after.Manifests, expected.Manifests)
			assert.Diff(t, after.Manifests[0].Document[tc.field], tc.next)
		})
	}
}

func copyResourceSet(name string, source manifest.NamedResource, destination string) *manifest.ResourceSet {
	return &manifest.ResourceSet{
		Name:      name,
		Namespace: "apps",
		ResourcesTemplate: manifesttest.Manifests(
			&metav1.PartialObjectMetadata{
				APIVersion:  "v1",
				Kind:        source.Kind,
				Name:        destination,
				Namespace:   "apps",
				Annotations: map[string]string{fluxopv1.CopyFromAnnotation: source.Namespace + "/" + source.Name},
			},
		),
	}
}

func sourceDocument(source manifest.NamedResource, field string, value any) map[string]any {
	doc := manifesttest.Document(
		&metav1.PartialObjectMetadata{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       source.Kind,
			Name:       source.Name,
			Namespace:  source.Namespace,
		},
	)
	doc[field] = value
	return doc
}

func reconcileData(t *testing.T, c *Controller, rs *manifest.ResourceSet) store.StatusInfo {
	t.Helper()
	return controllertest.DispatchToFixpoint(t.Context(), t, controllertest.Dispatch{
		Tasks: c.Tasks, Store: c.Store, ID: rs.Named(), ReconcileNode: c.ReconcileNode,
	})
}

func TestReconcile_ResourceDataProviderInvalidatesAnnotationFreeReplay(t *testing.T) {
	t.Parallel()
	st := store.New()
	var work manifest.WorkRecorder
	st.SetWorkTree(manifest.TreeID{Side: manifest.TreeHead}, work.Scope())
	c := New(st, task.NewBounded(2), nil)
	c.Configure(base.Options{})
	c.StartLifecycle()
	output := manifesttest.ConfigMap("apps", "output", nil)
	copied := output.DeepCopy()
	copied.Annotations = map[string]string{fluxopv1.CopyFromAnnotation: "apps/source"}
	reader := &manifest.ResourceSet{
		Name:       "reader",
		Namespace:  "apps",
		InputsFrom: []fluxopv1.InputProviderReference{{Name: "input"}},
		ResourcesTemplate: `<< if eq inputs.mode "copy" >>` + manifesttest.YAML(
			copied,
		) + "<< else >>" + manifesttest.YAML(
			output,
		) + "<< end >>",
	}
	input := staticRSIP("input", "apps", nil, map[string]string{"mode": "plain"})
	source := &manifest.ConfigMap{Name: "source", Namespace: "apps", Data: map[string]any{"value": "copied"}}
	for _, obj := range []manifest.BaseManifest{reader, input, source} {
		st.AddObject(obj)
	}
	st.UpdateStatus(input.Named(), store.StatusInfo{Status: store.StatusReady})
	assert.Equal(t, reconcileData(t, c, reader).Status, store.StatusReady)
	old := st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission)
	assert.FatalIf(t, old.Fingerprint == "", "%v", "annotation-free render has no accepted evidence")
	assert.Equal(t, old.Manifests[0].Document["data"], nil)

	refreshed := *input
	refreshed.Labels = map[string]string{"revision": "fresh"}
	st.AddObject(&refreshed)
	st.UpdateStatus(input.Named(), store.StatusInfo{Status: store.StatusReady})
	assert.Equal(t, reconcileData(t, c, reader).Status, store.StatusReady)
	replayed := st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission)
	assert.Equal(t, replayed.Fingerprint, old.Fingerprint)

	input = staticRSIP("input", "apps", nil, map[string]string{"mode": "copy"})
	st.AddObject(input)
	st.UpdateStatus(input.Named(), store.StatusInfo{Status: store.StatusReady})
	assert.Equal(t, reconcileData(t, c, reader).Status, store.StatusReady)
	current := st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission)
	assert.Equal(t, old.Fingerprint != current.Fingerprint, true)
	assert.Diff(t, current.Manifests[0].Document["data"], map[string]any{"value": "copied"})
	var evaluations uint64
	for _, record := range st.WorkSnapshot() {
		if record.Key.Owner == reader.Named() && record.Key.Phase == manifest.WorkEvaluation {
			evaluations += record.Counts.Completed
		}
	}
	assert.Equal(t, evaluations, 2)
}

func TestReconcile_ResourceDataReplaysAfterReadInvalidation(t *testing.T) {
	t.Parallel()
	st := store.New()
	var work manifest.WorkRecorder
	st.SetWorkTree(manifest.TreeID{Side: manifest.TreeHead}, work.Scope())
	c := New(st, task.NewBounded(2), nil)
	c.Configure(base.Options{})
	c.StartLifecycle()

	rs := &manifest.ResourceSet{
		Name:      "reader",
		Namespace: "apps",
		ResourcesTemplate: manifesttest.YAML(
			manifesttest.ConfigMap("", "output", map[string]string{"value": "rendered"}),
		),
	}
	input := &manifest.ConfigMap{Name: "source", Namespace: "apps"}
	st.AddObject(rs)
	st.AddObject(input)

	ex := c.newExecution(rs.Named())
	defer ex.run.Close()
	ex.run.Reads.GetObject(input.Named())
	var attempt store.Emission
	admission := renderAdmission{declaration: rs}
	docs, _, err := resourceset.Render(rs, nil, func(content any) (bool, error) {
		admission.content = content
		admission.fingerprint, _ = ex.run.KnownRender(rs.Named(), content, &attempt)
		return false, nil
	}, nil)
	assert.NoError(t, err)
	base.PrepareDocuments(rs, docs)
	fresh := *input
	fresh.Data = map[string]any{"value": "changed"}
	st.AddObject(&fresh)
	admission.docs = docs
	err = ex.emit(t.Context(), &admission, &attempt)
	attempt.Finish()
	assert.FatalIf(t, err == nil || ex.run.Reads.Valid(), "%v", "stale evaluation reached publication")
	assert.Equal(t, st.GetArtifact(rs.Named(), store.ArtifactContent), nil)

	assert.Equal(t, reconcileData(t, c, rs).Status, store.StatusReady)
	current := st.GetArtifact(rs.Named(), store.ArtifactContent).(*store.Emission)
	assert.Diff(t, current.Manifests[0].Document["data"], map[string]any{"value": "rendered"})
	for _, record := range st.WorkSnapshot() {
		if record.Key.Phase == manifest.WorkEvaluation {
			t.Fatalf("retry evaluated the retained render: %+v", record.Counts)
		}
	}
}

func TestReconcile_ResourceDataPendingEncryptedSecret(t *testing.T) {
	t.Parallel()
	st := store.New()
	c := New(st, task.NewBounded(2), nil)
	c.Configure(base.Options{Missing: depwait.NewMissingPolicy([]string{manifest.KindSecret})})
	c.StartLifecycle()
	reader := &manifest.ResourceSet{Name: "reader", Namespace: "apps"}
	reader.ResourcesTemplate = manifesttest.Manifests(
		&corev1.ConfigMap{
			Name:      "output",
			Namespace: "apps",
			Annotations: map[string]string{
				"fluxcd.controlplane.io/checksumFrom": "Secret/apps/pending",
				"fluxcd.controlplane.io/checksum":     "authored",
			},
		},
		&corev1.Secret{
			Name:       "pending",
			Namespace:  "apps",
			StringData: map[string]string{"item": "ENC[AES256_GCM,data:eA==,iv:eA==,tag:eA==,type:str]"},
		},
	)
	st.AddObject(reader)
	for range 2 {
		assert.Equal(t, reconcileData(t, c, reader).Status, store.StatusReady)
		out := st.GetArtifact(reader.Named(), store.ArtifactContent).(*store.Emission)
		assert.Equal(t, len(out.Manifests), 2)
		taken := out.Manifests[0].Document["metadata"].(map[string]any)["annotations"].(map[string]any)
		assert.Equal(t, taken[fluxopv1.ChecksumAnnotation], nil)
		assert.Equal(t, taken[fluxopv1.ChecksumFromAnnotation], any("Secret/apps/pending"))
		warnings := st.Warnings()
		assert.Equal(t, len(warnings), 1)
		assert.Equal(
			t,
			warnings[0].Resource,
			manifest.NamedResource{Kind: manifest.KindSecret, Namespace: "apps", Name: "pending"},
		)
		assert.Equal(t, warnings[0].Count, 1)
	}
}
