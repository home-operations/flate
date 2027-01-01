package change

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/home-operations/flate/internal/engine/change/inputprojection"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDetect_PhysicalScaleWork(t *testing.T) {
	t.Parallel()
	for _, count := range []int{10, 100, 1000, 5000} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			t.Parallel()
			roots := [2]string{t.TempDir(), t.TempDir()}
			inputs := [2]*store.SourceArtifact{}
			work := &manifest.WorkRecorder{}
			ctx := t.Context()
			index := &manifest.DiscoveryIndex{Readers: map[string][]manifest.FileReader{}}
			want := make(map[manifest.NamedResource]InputChange, count*2)
			paths := make([]string, count)
			for i := range count {
				file := fmt.Sprintf("file-%04d.yaml", i)
				paths[i] = file
				testutil.WriteManifests(t, roots[1], file, manifesttest.ConfigMap("", "cm-"+strconv.Itoa(i), nil))
				for _, suffix := range []string{"direct", "shared-reader"} {
					id := testutil.KustomizationID("apps", fmt.Sprintf("owner-%04d-%s", i, suffix))
					index.Readers[file] = append(
						index.Readers[file],
						manifest.FileReader{Reader: id, Source: manifest.BootstrapSourceID},
					)
					want[id] = InputChange{File: file}
				}
			}
			for side, root := range roots {
				testutil.WriteManifests(t, root, "unchanged.yaml", manifesttest.ConfigMap("", "unchanged", nil))
				inputs[side] = &store.SourceArtifact{
					Provider:  store.ProviderInput,
					Key:       fmt.Sprintf("side-%d", side),
					LocalPath: root,
					FS:        os.DirFS(root),
				}
			}
			unrelated := testutil.KustomizationID("apps", "unrelated")
			index.Readers["unchanged.yaml"] = []manifest.FileReader{
				{Reader: unrelated, Source: manifest.BootstrapSourceID},
			}
			changed, err := Detect(ctx, inputs[0], inputs[1], DetectConfig{Work: work.Scope()})
			assert.NoError(t, err)
			assert.Diff(t, changed.Paths(), paths)
			original := maps.Clone(changed.inputs)
			for id, input := range original {
				input.Unbound = false
				want[id] = input
			}
			projected, err := changed.WithReaders(ctx,
				[2]*manifest.DiscoveryIndex{index, index},
				[2]map[manifest.NamedResource]inputprojection.Projection{},
				work.Scope(),
			)
			assert.NoError(t, err)
			assert.Diff(t, projected.inputs, want)
			assert.Diff(t, changed.inputs, original)
			got := map[string]manifest.WorkCounts{}
			for _, record := range work.Scope().Snapshot(0).Normalize() {
				got[record.Key.Input] = record.Counts
			}
			assert.Diff(t, got, map[string]manifest.WorkCounts{
				"side-0":  {FileEntries: 2},
				"side-1":  {FileEntries: uint64(count + 2)},
				"readers": {FileEntries: uint64(count), ReaderEdges: uint64(2 * count)},
			})
			assertAbsentInputFiles(t, roots[0], paths)
			t.Logf("physical changes=%d changed owners=%d file visits=%d reader edges=%d bootstrap entries=4",
				count, 2*count, count, 2*count,
			)
		})
	}
}

func assertAbsentInputFiles(t *testing.T, root string, paths []string) {
	t.Helper()
	for _, file := range paths {
		if _, err := os.Stat(filepath.Join(root, file)); !os.IsNotExist(err) {
			t.Fatalf("changed file unexpectedly exists in BASE: %s: %v", file, err)
		}
	}
}

func BenchmarkWithReaders_FanOut(b *testing.B) {
	const count = 1000
	root := testutil.KustomizationID("apps", "root")
	index := &manifest.DiscoveryIndex{Records: map[manifest.NamedResource]manifest.DiscoveryRecord{
		root: {File: "root.yaml", Authored: root},
	}}
	for i := range count {
		id := testutil.KustomizationID("apps", "child-"+strconv.Itoa(i))
		index.Records[id] = manifest.DiscoveryRecord{
			File: id.Name + ".yaml", Authored: id, Parent: root,
			Productions: []manifest.Production{{Owner: root, Source: manifest.BootstrapSourceID}},
		}
	}
	for _, tc := range []struct {
		name, file string
		readers    int
	}{
		{"unchanged", "", 0},
		{"child", "child-0.yaml", 1},
		{"root", "root.yaml", count + 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			changes := &Set{}
			if tc.file != "" {
				changes.paths = map[string][2]filePresence{tc.file: {filePresent, filePresent}}
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err := changes.WithReaders(b.Context(), [2]*manifest.DiscoveryIndex{index, index},
					[2]map[manifest.NamedResource]inputprojection.Projection{}, manifest.WorkScope{})
				if err != nil {
					b.Fatal(err)
				}
				if n := len(got.inputs); n != tc.readers {
					b.Fatalf("expected %d readers, got %d", tc.readers, n)
				}
			}
		})
	}
}

func BenchmarkWithDeclarations_OneChangedValue(b *testing.B) {
	const count = 500
	changes := &Set{}
	input := &DeclarationInputs{Stores: [2]*store.Store{store.New(), store.New()}}
	for side, st := range input.Stores {
		changes.origins[side] = &store.SourceArtifact{Provider: store.ProviderInput, LocalPath: b.TempDir()}
		st.SetArtifact(manifest.BootstrapSourceID, changes.origins[side])
		for i := range count {
			name := "release-" + strconv.Itoa(i)
			value := "tag: stable"
			if side == 1 && i == 0 {
				value = "tag: latest"
			}
			data := &manifest.ConfigMap{Name: name, Namespace: "apps", Data: map[string]any{"values.yaml": value}}
			configMap := manifesttest.ConfigMap("apps", name, map[string]string{"values.yaml": value})
			st.AddObject(data, manifesttest.Document(configMap))
			release := &manifest.HelmRelease{
				Name: name, Namespace: "apps",
				ValuesFrom: []manifest.ValuesReference{
					{Kind: manifest.KindConfigMap, Name: name, ValuesKey: "values.yaml"},
				},
			}
			doc, err := manifest.ObjectDocument(release.Named(), release)
			assert.NoError(b, err)
			st.AddObject(release, doc)
		}
	}
	var result *Set
	b.ReportAllocs()
	for b.Loop() {
		var err error
		result, err = changes.WithDeclarations(b.Context(), input)
		if err != nil {
			b.Fatal(err)
		}
	}
	assert.Equal(b, len(result.declarations), 3*count)
	changed := 0
	for key := range result.declarations {
		if result.declarations[key].changed {
			changed++
		}
	}
	assert.Equal(b, changed, 2)
}
