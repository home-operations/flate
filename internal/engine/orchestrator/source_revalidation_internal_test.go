package orchestrator

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"

	"github.com/opencontainers/go-digest"

	"github.com/home-operations/flate/internal/engine/diff"
	"github.com/home-operations/flate/internal/engine/source"
	"github.com/home-operations/flate/internal/engine/source/bucket"
	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/fetchtest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

type sourceRevalidationHTTP struct {
	files                      map[string][]byte
	lists, bodies, validations atomic.Int32
}

func (s *sourceRevalidationHTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Has("list-type") {
		s.lists.Add(1)
		fmt.Fprint(w, "<ListBucketResult><Name>data</Name><IsTruncated>false</IsTruncated>")
		for _, path := range slices.Sorted(maps.Keys(s.files)) {
			body := s.files[path]
			fmt.Fprintf(
				w,
				"<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents>",
				strings.TrimPrefix(path, "/data/"),
				len(body),
				digest.FromBytes(body).Encoded(),
			)
		}
		fmt.Fprint(w, "</ListBucketResult>")
		return
	}
	body, known := s.files[r.URL.Path]
	if !known {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Last-Modified", time.Unix(0, 0).UTC().Format(http.TimeFormat))
	etag := `"stable"`
	if strings.HasPrefix(r.URL.Path, "/data/") {
		etag = `"` + digest.FromBytes(body).Encoded() + `"`
	}
	w.Header().Set("ETag", etag)
	if r.Header.Get("If-None-Match") == etag {
		s.validations.Add(1)
		w.WriteHeader(http.StatusNotModified)
		return
	}
	s.bodies.Add(1)
	http.ServeContent(w, r, r.URL.Path, time.Unix(0, 0), bytes.NewReader(body))
}

func TestRenderTrees_SourceRevalidation(t *testing.T) {
	t.Parallel()
	for _, protocol := range []string{"bucket", "helm"} {
		t.Run(protocol, func(t *testing.T) {
			t.Parallel()
			testSourceRevalidation(t, protocol)
		})
	}
}

func testSourceRevalidation(t *testing.T, protocol string) {
	t.Helper()

	remote := sourceRevalidationFixture(t, protocol)
	server := httptest.NewServer(remote)
	t.Cleanup(server.Close)
	tree, parents := sourceRevalidationTree(t, protocol, server.URL)
	var expected []byte
	for independent := range 2 {
		owner := cachetest.New(t, "", sourcecache.New)
		for _, regime := range []string{"initial", "stale-unchanged"} {
			before := remote.bodies.Load()
			lists, validations := remote.lists.Load(), remote.validations.Load()
			runs, err := renderTreesForTest(t.Context(), t, []Tree{tree}, Config{Cache: owner, Concurrency: 2})
			assert.NoError(t, err)
			assert.Equal(t, len(runs), 1)
			result := runs[0].Result
			assert.Equal(t, len(result.Failed), 0)
			assert.Equal(t, len(result.Blocked), 0)
			assert.Equal(t, len(result.Warnings), 0)
			output := outputByParent(result.Manifests)
			for _, parent := range parents {
				assert.Equal(t, len(output[parent]), 1)
				assert.Diff(t, output[parent][0]["data"], map[string]any{"payload": "stable"})
			}
			body, err := json.Marshal(result.Manifests)
			assert.NoError(t, err)
			if expected == nil {
				expected = body
			}
			assert.Equal(t, string(body), string(expected))
			if regime == "initial" {
				assert.Equal(t, remote.bodies.Load()-before, int32(2))
			} else {
				assert.Equal(t, remote.bodies.Load()-before, int32(0))
				if protocol == "bucket" {
					assert.Equal(t, remote.lists.Load()-lists, int32(1))
				} else {
					assert.Equal(t, remote.validations.Load()-validations >= 2, true)
				}
			}
			t.Logf("cache=%d regime=%s complete-output-bytes=%d", independent, regime, len(body))
		}
	}
}

func sourceRevalidationFixture(t *testing.T, protocol string) *sourceRevalidationHTTP {
	t.Helper()
	if protocol == "bucket" {
		return &sourceRevalidationHTTP{files: map[string][]byte{
			"/data/kustomization.yaml": []byte(manifesttest.Resources("cm.yaml")),
			"/data/cm.yaml": []byte(
				manifesttest.YAML(manifesttest.ConfigMap("", "output", map[string]string{"payload": "stable"})),
			),
		}}
	}
	chart := testutil.TarGz(t, map[string]string{
		"demo/Chart.yaml": manifesttest.ChartMetadata("demo", "1.0.0"),
		"demo/templates/cm.yaml": manifesttest.YAML(
			manifesttest.ConfigMap(
				"{{ .Release.Namespace }}",
				"{{ .Release.Name }}",
				map[string]string{"payload": "stable"},
			),
		),
	}, 0o644, gzip.DefaultCompression)
	index := testutil.HelmIndex(testutil.IndexedChart("demo", "1.0.0", "demo.tgz", digest.FromBytes(chart).Encoded()))
	return &sourceRevalidationHTTP{
		files: map[string][]byte{testutil.HelmIndexPath(): []byte(index), "/demo.tgz": chart},
	}
}

func sourceRevalidationTree(t *testing.T, protocol, url string) (Tree, []manifest.NamedResource) {
	t.Helper()
	root := t.TempDir()
	testutil.WriteFile(
		t,
		root,
		"kustomization.yaml",
		manifesttest.Resources("source.yaml", "first.yaml", "second.yaml"),
	)
	declaration := manifesttest.YAML(
		&sourcev1.HelmRepository{
			Name:      "remote",
			Namespace: "apps",
			Spec:      sourcev1.HelmRepositorySpec{URL: url, Interval: metav1.Duration{Duration: 0 * time.Second}},
		},
	)
	if protocol == "bucket" {
		declaration = manifesttest.YAML(
			&sourcev1.Bucket{
				Name:      "remote",
				Namespace: "apps",
				Spec: sourcev1.BucketSpec{
					BucketName: "data",
					Endpoint:   url,
					Insecure:   true,
					Region:     "us-east-1",
					Interval:   metav1.Duration{Duration: 0 * time.Second},
				},
			},
		)
	}
	testutil.WriteFile(t, root, "source.yaml", declaration)
	parents := make([]manifest.NamedResource, 0, 2)
	for _, name := range []string{"first", "second"} {
		release := testutil.HelmRelease(
			name,
			"apps",
			"demo",
			manifest.NamedResource{Kind: sourcev1.HelmRepositoryKind, Name: "remote"},
		)
		release.Spec.Interval.Duration = 0 * time.Second
		release.Spec.ReleaseName = name
		release.Spec.Chart.Spec.Interval = &metav1.Duration{Duration: 0 * time.Second}
		release.Spec.Chart.Spec.Version = "^1.0.0"
		body := manifesttest.YAML(release)
		id := testutil.HelmReleaseID("apps", name)
		if protocol == "bucket" {
			owner := manifesttest.KustomizationFrom(
				"apps",
				name,
				"./",
				kustomizev1.CrossNamespaceSourceReference{Kind: sourcev1.BucketKind, Name: "remote"},
			)
			owner.Spec.TargetNamespace = name
			body = manifesttest.YAML(owner)
			id = testutil.KustomizationID("apps", name)
		}
		testutil.WriteFile(t, root, name+".yaml", body)
		parents = append(parents, id)
	}
	return Tree{ID: manifest.TreeID{Cluster: "cluster", Side: manifest.TreeHead}, Path: root, RepoRoot: root}, parents
}

func TestRenderTrees_SourceRevalidation_ChangedOnly(t *testing.T) {
	t.Parallel()
	snapshots := sourceRevalidationSnapshots(t)
	for _, direction := range []string{"addition", "removal"} {
		t.Run(direction, func(t *testing.T) {
			t.Parallel()
			testSourceRevalidationChangedOnly(t, snapshots, direction)
		})
	}
}

func testSourceRevalidationChangedOnly(t *testing.T, snapshots []Tree, direction string) {
	t.Helper()
	parents := []manifest.NamedResource{
		testutil.KustomizationID("apps", "first"),
		testutil.KustomizationID("apps", "second"),
	}
	stable := testutil.KustomizationID("apps", "stable")
	trees := slices.Clone(snapshots)
	counts := []int{1, 2}
	status := diff.ChangeStatus("added")
	if direction == "removal" {
		slices.Reverse(trees)
		slices.Reverse(counts)
		status = diff.StatusRemoved
	}
	full := make([]Rendered, len(trees))
	owner := cachetest.New(t, "", sourcecache.New)
	cfg := Config{Cache: owner, Concurrency: 2, RecordWork: true}
	for side := range trees {
		trees[side].ID.Side = manifest.TreeSide(side)
		runs, err := renderTreesForTest(t.Context(), t, trees[side:side+1], cfg)
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 1)
		full[side] = runs[0]
		assert.Equal(t, full[side].selection != nil, true)
		assert.Equal(t, full[side].selection.Snapshot().Output(manifest.NamedResource{}), true)
		assert.Equal(t, len(outputByParent(full[side].Result.Manifests)[stable]), 1)
		assert.Equal(t, workCounts(full[side].Result.Work, stable, manifest.WorkKustomize),
			manifest.WorkCounts{Attempts: 1, Completed: 1})
		for _, parent := range parents {
			assert.Equal(t, len(outputByParent(full[side].Result.Manifests)[parent]), counts[side])
		}
	}
	wantSelected, wantDiff := sourceRevalidationProjection(t, full, parents)
	var output struct {
		Changes []diff.Change `json:"changes"`
	}
	assert.NoError(t, json.Unmarshal(wantDiff, &output))
	assert.Equal(t, len(output.Changes), 2)
	for i := range output.Changes {
		change := &output.Changes[i]
		assert.Equal(t, change.Kind, manifest.KindConfigMap)
		assert.Equal(t, change.Name, "added")
		assert.Equal(t, change.Status, status)
	}
	for repeat := range 2 {
		runs, err := renderTreesForTest(t.Context(), t, trees, cfg)
		assert.NoError(t, err)
		assert.Equal(t, len(runs), 2)
		for side, run := range runs {
			assert.Equal(t, run.selection != nil, true)
			assert.Equal(t, len(outputByParent(run.Result.Manifests)[stable]), 0)
			assert.Equal(t, workCounts(run.Result.Work, stable, manifest.WorkKustomize), manifest.WorkCounts{})
			assert.Diff(t, visibleWitnessOutput(run.Result), witnessOutput(full[side].Result, parents))
			for _, parent := range parents {
				assert.Equal(t, run.selection.Snapshot().Reconcile(parent), true)
			}
		}
		selected, body := sourceRevalidationProjection(t, runs, parents)
		assert.Equal(t, selected, wantSelected)
		assert.Equal(t, string(body), string(wantDiff))
		t.Logf("direction=%s run=%d cache=acquired-immutable-snapshots concurrency=2 selected-bytes=%d diff-bytes=%d",
			direction, repeat, len(selected), len(body))
	}
}

func sourceRevalidationSnapshots(t *testing.T) []Tree {
	t.Helper()
	remote := sourceRevalidationFixture(t, "bucket")
	remote.files["/data/flux/kustomization.yaml"] = []byte(
		manifesttest.Resources("first.yaml", "second.yaml", "stable.yaml"),
	)
	for _, name := range []string{"first", "second", "stable"} {
		path := "./"
		if name == "stable" {
			path = "./stable"
		}
		nameOwner := manifesttest.KustomizationFrom("apps", name, path, manifesttest.GitSource("", "remote"))
		nameOwner.Spec.TargetNamespace = name
		body := manifesttest.YAML(nameOwner)
		remote.files["/data/flux/"+name+".yaml"] = []byte(body)
	}
	remote.files["/data/stable/kustomization.yaml"] = []byte(manifesttest.Resources("cm.yaml"))
	remote.files["/data/stable/cm.yaml"] = []byte(manifesttest.YAML(manifesttest.ConfigMap("", "unchanged", nil)))
	server := httptest.NewServer(remote)
	t.Cleanup(server.Close)
	owner := cachetest.New(t, "", sourcecache.New)
	network := new(source.Network)
	t.Cleanup(network.Close)
	fetcher := &bucket.Fetcher{Cache: owner, Network: network}
	object := &manifest.Bucket{Name: "remote", Namespace: "apps"}
	object.BucketName, object.Endpoint = "data", server.URL
	object.Insecure, object.Region = true, "us-east-1"
	st := store.New()
	st.AddObject(object)
	var reads store.ReadSet
	reads.Init(st, object.Named(), nil)
	defer reads.Close()
	trees := make([]Tree, 0, 2)
	for side := range 2 {
		if side == 1 {
			remote.files["/data/kustomization.yaml"] = []byte(manifesttest.Resources("cm.yaml", "added.yaml"))
			remote.files["/data/added.yaml"] = []byte(manifesttest.YAML(manifesttest.ConfigMap("", "added", nil)))
		}
		before := remote.bodies.Load()
		artifact, err := fetchtest.Fetch(t.Context(), fetcher.Fetch, object, &reads, &sourcecache.Policy{}, nil)
		assert.NoError(t, err)
		assert.Equal(t, remote.bodies.Load()-before, int32(len(remote.files)))
		root := t.TempDir()
		artifact.LocalPath, artifact.LocalRoot = root, root
		trees = append(trees, Tree{
			ID:    manifest.TreeID{Cluster: "cluster", Side: manifest.TreeSide(side)},
			Input: artifact, RepoRoot: root, Path: filepath.Join(root, "flux"),
		})
		t.Logf("snapshot=%d cache=%s revision=%s", side,
			[]string{"cold", "stale-changed"}[side], artifact.Revision)
	}
	assert.Equal(t, trees[0].Input.Revision != trees[1].Input.Revision, true)
	for side, tree := range trees {
		body, err := fs.ReadFile(tree.Input.FS, "kustomization.yaml")
		assert.NoError(t, err)
		assert.Equal(
			t,
			string(body),
			[]string{manifesttest.Resources("cm.yaml"), manifesttest.Resources("cm.yaml", "added.yaml")}[side],
		)
	}
	return trees
}

//nolint:nonamedreturns // Result names distinguish consumer bytes from diff bytes.
func sourceRevalidationProjection(
	t *testing.T, runs []Rendered, parents []manifest.NamedResource,
) (consumerBytes string, diffBytes []byte) {
	t.Helper()
	for _, run := range runs {
		assert.NoError(t, run.Err)
		assert.Equal(t, len(run.Result.Failed), 0)
		assert.Equal(t, len(run.Result.Blocked), 0)
		assert.Equal(t, len(run.Result.Warnings), 0)
	}
	selected, projectionErrors := Select(runs, nil, []manifest.NamedResource{testutil.KustomizationID("apps", "")}, nil)
	assert.NoError(t, projectionErrors.Selected)
	assert.NoError(t, projectionErrors.Remaining)
	manifests := make([][]manifest.DocumentBatch, 0, len(selected))
	snapshots := make([]diff.Snapshot, 0, len(selected))
	for _, result := range selected {
		var batches []manifest.DocumentBatch
		for _, batch := range result.Manifests {
			if slices.Contains(parents, batch.Parent.Named()) {
				batches = append(batches, batch)
			}
		}
		manifests = append(manifests, batches)
		snapshots = append(snapshots, diff.Snapshot{
			Subjects: result.Subjects, Manifests: result.Manifests,
			Bindings: result.Bindings, Unavailable: result.Unavailable,
		})
	}
	body, err := json.Marshal(manifests)
	assert.NoError(t, err)
	comparison, err := diff.Compare(
		[]diff.Group{{Orig: snapshots[0], Current: snapshots[1]}},
		diff.Options{Format: diff.FormatJSON},
	)
	assert.NoError(t, err)
	var changes bytes.Buffer
	assert.NoError(t, comparison.Write(&changes, nil))
	assert.Equal(t, len(comparison.Groups[0].Warnings), 0)
	return string(body), changes.Bytes()
}
