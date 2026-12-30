package kustomize

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"

	"oras.land/oras-go/v2/errdef"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestRender_OversizedFrameMetadata(t *testing.T) {
	t.Parallel()
	renderer := newTestTreeCache(t, "")
	name := strings.Repeat("<", (16<<20)/6+1) + ".yaml"
	source := &store.SourceArtifact{LocalPath: "/source", FS: fstest.MapFS{
		"kustomization.yaml": {Data: []byte(manifesttest.Resources(name))},
		name:                 manifesttest.ManifestFile(manifesttest.ConfigMap("", "valid", nil)),
	}}
	input := RenderRequest{Source: source, SubPath: "."}
	request, err := renderer.prepareRender(t.Context(), &input)
	assert.NoError(t, err)
	request.request = input
	var result renderResult
	key := sourcecache.BlobKey{
		Content: request.key,
		Render:  sourcecache.RenderPending,
		Validate: func(ctx context.Context, generation fs.FS) (bool, error) {
			return request.validate(ctx, renderer, &result, generation)
		},
	}
	generation, _, identity, err := renderer.owner.Blob(
		t.Context(),
		key,
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		func(ctx context.Context, out sourcecache.ProducerInput) (sourcecache.ProducerResult, error) {
			return request.produce(ctx, renderer, &result, out)
		},
	)
	assert.NoError(t, err)
	assert.Equal(t, generation == nil, true)
	assert.Equal(t, identity, "")
	assert.Equal(t, len(result.docs), 1)
	assert.Diff(
		t,
		result.docs[0].Document,
		manifesttest.Document(manifesttest.ConfigMap("", "valid", nil)),
	)
	_, _, _, err = renderer.owner.Blob(
		t.Context(),
		sourcecache.BlobKey{Content: request.key, Render: sourcecache.RenderPending},
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		nil,
	)
	assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
}

func TestRecordRender_OversizedFrameMetadata(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	content := PrepareShape(&RenderRequest{Source: &store.SourceArtifact{}, Spec: spec}, nil).Content()
	renderer := newTestTreeCache(t, t.TempDir())
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	assert.Equal(t, renderer.owner.CanPersistRenders(), persistent)
	root := testutil.WriteTree(
		t,
		map[string]string{
			"kustomization.yaml": manifesttest.Resources("cm.yaml"),
			"cm.yaml":            manifesttest.YAML(manifesttest.ConfigMap("", "valid", nil)),
		},
	)
	input := RenderRequest{Source: localSource(t, root), SubPath: "."}
	docs, receipt, err := testutil.RenderMaps(Render(t.Context(), renderer, input, sourcecache.RetryConfig{}))
	assert.NoError(t, err)
	acceptance := sourcecache.RenderAcceptance{
		Owner:   spec.Named(),
		Receipt: receipt,
		Content: content,
		Records: emptyRenderInventory,
		Sources: []manifest.SourceEvidence{},
	}
	assert.NoError(t, renderer.owner.RecordRender(t.Context(), acceptance))
	frame := receipt.Value().(renderFrame)
	key := sourcecache.BlobKey{Content: frame.Key, Render: sourcecache.RenderAccepted}
	prior, descriptor, _, err := renderer.owner.Blob(
		t.Context(),
		key,
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		nil,
	)
	var before []byte
	if persistent {
		assert.NoError(t, err)
		before, err = fs.ReadFile(prior, "content")
	} else {
		assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
		assert.Equal(t, prior == nil, true)
		err = nil
	}
	assert.NoError(t, err)
	frame.Stored = nil
	frame.Header.Reads.Files = []localEntry{{Path: strings.Repeat("x", 16<<20)}}
	acceptance.Receipt = renderDomain.Receipt(frame)
	assert.NoError(t, renderer.owner.RecordRender(t.Context(), acceptance))
	current, next, _, err := renderer.owner.Blob(
		t.Context(),
		key,
		&sourcecache.Policy{MaxAge: sourcecache.Forever},
		nil,
	)
	if persistent {
		assert.NoError(t, err)
		after, readErr := fs.ReadFile(current, "content")
		assert.NoError(t, readErr)
		assert.Equal(t, next.Digest, descriptor.Digest)
		assert.Diff(t, after, before)
	} else {
		assert.Equal(t, errors.Is(err, errdef.ErrNotFound), true)
		assert.Equal(t, current == nil, true)
	}
	decoded, err := testutil.DecodeRender(frame.Output)
	assert.NoError(t, err)
	assert.Diff(t, decoded, docs)
	if !persistent {
		return
	}
	var header renderHeader
	stored, err := sourcecache.OpenRenderFrame(t.Context(), frameDomain, current, &header)
	assert.NoError(t, err)
	_, complete := stored.Stored.History(spec.Named(), content)
	assert.Equal(t, complete, true)
}

func TestApplicationReceipt_OversizedFrameMetadata(t *testing.T) {
	t.Parallel()
	spec := &manifest.Kustomization{Name: "demo", Namespace: "flux-system", Path: "./"}
	renderer := newTestTreeCache(t, t.TempDir())
	persistent := sourcecache.RenderPersistenceDisabledReason() == ""
	assert.Equal(t, renderer.owner.CanPersistRenders(), persistent)
	root := testutil.WriteTree(t, map[string]string{"producer.yaml": "accepted"})
	input := RenderRequest{Source: localSource(t, root), SubPath: "."}
	owner := spec.Named()
	evidence := EntryEvidence{
		Owner:       owner,
		Producer:    owner,
		Root:        owner,
		Records:     emptyRenderInventory,
		Application: map[string]any{"kind": kustomizev1.KustomizationKind},
	}
	prior, err := renderer.ApplicationReceipt(t.Context(), input, evidence, []string{"producer.yaml"})
	assert.NoError(t, err)
	assert.NoError(t, renderer.RecordEntry(t.Context(), prior.Receipt, nil))
	evidence.Application = map[string]any{
		"kind":        kustomizev1.KustomizationKind,
		"description": strings.Repeat("x", 16<<20),
	}
	unavailable, err := renderer.ApplicationReceipt(t.Context(), input, evidence, []string{"producer.yaml"})
	assert.NoError(t, err)
	assert.Equal(t, unavailable.Receipt == nil, true)
	assert.NoError(t, renderer.RecordEntry(t.Context(), unavailable.Receipt, nil))
	current := renderer.PreviousEntry(t.Context(), input)
	if persistent {
		assert.Equal(t, current.Receipt.Equal(prior.Receipt), true)
		assert.Diff(t, current.Application, prior.Application)
	} else {
		assert.Diff(t, current, EntryEvidence{})
	}
}
