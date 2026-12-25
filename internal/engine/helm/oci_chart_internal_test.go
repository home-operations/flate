package helm

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"

	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/google/go-cmp/cmp"
	chart "helm.sh/helm/v4/pkg/chart/v2"

	sourcecache "github.com/home-operations/flate/internal/engine/source/cache"
	"github.com/home-operations/flate/internal/engine/store"
	"github.com/home-operations/flate/internal/engine/task"
	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/cachetest"
	"github.com/home-operations/flate/internal/testutil/manifesttest"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestOCIChartVersion_RevisionSemantics(t *testing.T) {
	t.Parallel()
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	for _, tc := range []struct {
		name, version, revision, want string
	}{
		{"tag", "6.15.0", "6.15.0@" + digest, "6.15.0+ff3d3e14728f"},
		{"digest pin", "6.15.0", digest, "6.15.0+ff3d3e14728f"},
		{"metadata replacement", "6.15.0+old", "6.15.0@" + digest, "6.15.0+ff3d3e14728f"},
		{"prerelease", "6.15.0-rc.1+old", "6.15.0-rc.1_old@" + digest, "6.15.0-rc.1+ff3d3e14728f"},
		{"underscore tag", "6.15.0+build.1", "6.15.0_build.1@" + digest, "6.15.0+ff3d3e14728f"},
		{"metadata equality", "6.15.0+old", "6.15.0_other@" + digest, "6.15.0+ff3d3e14728f"},
		{"normalized version", "v6.15", "v6.15@" + digest, "6.15.0+ff3d3e14728f"},
		{"non-semver tag", "6.15.0", "latest@" + digest, "6.15.0+ff3d3e14728f"},
		{"invalid version", "invalid", digest, ""},
		{"mismatched tag", "6.15.0", "6.14.0@" + digest, ""},
		{"mismatched prerelease", "6.15.0-rc.1", "6.15.0@" + digest, ""},
		{"missing digest", "6.15.0", "6.15.0", ""},
		{"missing revision", "6.15.0", "", ""},
		{"missing separator", "6.15.0", "sha256ff3d3e14728f", ""},
		{"short digest", "6.15.0", "sha256:ff3d3e14728", ""},
		{"multiple separators", "6.15.0", "sha256:ff3d3e14728f:extra", ""},
		{"multiple tags", "6.15.0", "6.15.0@extra@" + digest, ""},
		{"invalid metadata", "6.15.0", "sha256:ff3d3e14728_", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := revisionChartVersion(tc.version, tc.revision)
			if tc.want == "" {
				assert.FatalIf(
					t,
					!errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
					"validation error = %v, want ErrInput and ErrFlux",
					err,
				)
				return
			}
			assert.FatalIf(t, err != nil || got != tc.want, "version = %q, err = %v, want %q", got, err, tc.want)
		})
	}
}

func TestTemplate_OCIConcurrentIdentities(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name    string
		disable bool
	}{{"tracking", false}, {"tracking off", true}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			testTemplateOCIConcurrentIdentitiesCase(t, &mode)
		},
		)
	}
}

func TestTemplate_OCIInvalidChartVersion(t *testing.T) {
	t.Parallel()
	for _, mode := range []struct {
		name    string
		disable bool
	}{{"tracking", false}, {"tracking off", true}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()

			st, hr, dir := ociRenderFixture(t)
			const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
			st.SetArtifact(
				manifest.NamedResource{
					Group: manifest.SourceDomain, Kind: manifest.KindOCIRepository, Namespace: "apps", Name: "podinfo",
				},
				&store.SourceArtifact{
					Kind:      manifest.KindOCIRepository,
					FS:        chartFixtureFS(hr, os.DirFS(dir)),
					LocalPath: dir,
					Revision:  "6.15.0@" + digest,
					Digest:    digest,
				},
			)
			cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

			{
				_, _, err := testutil.RenderMaps(
					cli.Template(
						t.Context(),
						hr,
						nil,
						RenderOptions{DisableChartDigestTracking: mode.disable, Sources: NewSources(st, nil)},
					),
				)
				assert.NoError(t, err)
			}
			writeChartFiles(t, dir, "podinfo", "invalid")
			{
				_, _, err := testutil.RenderMaps(
					cli.Template(
						t.Context(),
						hr,
						nil,
						RenderOptions{DisableChartDigestTracking: mode.disable, Sources: NewSources(st, nil)},
					),
				)
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) ||
					!errors.Is(err, manifest.ErrFlux), "invalid chart version bypassed validation: %v", err)
			}
		})
	}
}

func TestTemplate_TrackedRevisionErrors(t *testing.T) {
	t.Parallel()
	const digest = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	for _, tc := range []struct {
		name, kind, revision, cause string
	}{
		{"empty OCI revision", manifest.KindOCIRepository, "", "invalid artifact revision"},
		{"malformed ExternalArtifact revision", manifest.KindExternalArtifact, digest + ":extra", "invalid artifact revision"},
		{"short ExternalArtifact digest", manifest.KindExternalArtifact, "sha256:short", "invalid artifact revision"},
		{"ExternalArtifact version mismatch", manifest.KindExternalArtifact, "6.14.0@" + digest, "does not match chart version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st, hr, dir := ociRenderFixture(t)
			hr = hr.Clone()
			hr.ChartRef.Kind = tc.kind
			hr.Chart.Source.Kind = tc.kind
			st.SetArtifact(hr.ChartSource(), &store.SourceArtifact{
				Kind: tc.kind, FS: chartFixtureFS(hr, os.DirFS(dir)), Revision: tc.revision,
			})
			client := NewClient(cachetest.New(t, "", sourcecache.New), nil)
			for _, disabled := range []bool{false, true} {
				_, _, err := client.Template(t.Context(), hr, nil, RenderOptions{
					Sources: NewSources(st, nil), DisableChartDigestTracking: disabled,
				})
				assert.FatalIf(t, !errors.Is(err, manifest.ErrInput) || !errors.Is(err, manifest.ErrFlux),
					"tracking disabled=%t: want ErrInput and ErrFlux, got %v", disabled, err)
				assert.FatalIf(t, !strings.Contains(err.Error(), tc.cause),
					"tracking disabled=%t: want %q, got %v", disabled, tc.cause, err)
			}
		})
	}
}

func writeChartFiles(tb testing.TB, root, name, version string) {
	tb.Helper()
	testutil.WriteFile(tb, root, "Chart.yaml",
		manifesttest.ChartMetadata(name, version))
	testutil.WriteFile(tb, root, "templates/_helpers.tpl", "")
}

func testTemplateOCIConcurrentIdentitiesCase(
	t *testing.T,
	testCaseInput *struct {
		name    string
		disable bool
	},
) {
	t.Helper()

	st, hr, dir := ociRenderFixture(t)
	cli := NewClient(cachetest.New(t, "", sourcecache.New), nil)

	hrB := hr.Clone()
	hrB.Name = "second"
	hrB.Chart.Source.Name = "second-source"
	hrB.ChartRef.Name = "second-source"
	st.AddObject(
		&manifest.OCIRepository{Name: "second-source", Namespace: "apps", URL: "oci://example.test/podinfo"},
	)
	const digestA = "sha256:ff3d3e14728f75476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	const digestB = "sha256:abcdef12345675476ed4d43c14f80d52d81d36bc16906843463d464c6146f0d8"
	for i, release := range []*manifest.HelmRelease{hr, hrB} {
		digest := []string{digestA, digestB}[i]
		st.SetArtifact(
			manifest.NamedResource{
				Group:     manifest.SourceDomain,
				Kind:      manifest.KindOCIRepository,
				Namespace: "apps",
				Name:      release.Chart.Source.Name,
			},
			&store.SourceArtifact{
				Kind:      manifest.KindOCIRepository,
				FS:        chartFixtureFS(hr, os.DirFS(dir)),
				LocalPath: dir,
				Revision:  "6.15.0@" + digest,
				Digest:    digest,
			},
		)
	}
	originals := []*manifest.HelmRelease{hr.Clone(), hrB.Clone()}
	ts := task.NewBounded(2)
	var expected [2][]map[string]any
	for round := range 3 {
		entered := make(chan struct{}, 2)
		start := make(chan struct{})
		var output [2][]map[string]any
		var errs [2]error
		for i, release := range []*manifest.HelmRelease{hr, hrB} {
			ts.Go(t.Context(), release.Name, func(ctx context.Context) {
				entered <- struct{}{}
				select {
				case <-start:
				case <-ctx.Done():
					errs[i] = ctx.Err()
					return
				}
				output[i], _, errs[i] = testutil.RenderMaps(
					cli.Template(
						ctx,
						release,
						nil,
						RenderOptions{
							DisableChartDigestTracking: testCaseInput.disable,
							Sources:                    NewSources(st, nil),
						},
					),
				)
			})
		}
		<-entered
		<-entered
		close(start)
		ts.BlockTillDone()
		assert.FatalIf(t, ts.Failures() != 0, "%s", "render task panicked")
		testTemplateOCIConcurrentIdentitiesCaseLoop(t, struct {
			output        *[2][]map[string]any
			testCaseInput **struct {
				name    string
				disable bool
			}
			errs     *[2]error
			round    *int
			expected *[2][]map[string]any
		}{output: &output, testCaseInput: &testCaseInput, errs: &errs, round: &round, expected: &expected})
		expected = output
	}
	for i, release := range []*manifest.HelmRelease{hr, hrB} {
		{
			diff := cmp.Diff(
				originals[i],
				release,
				cmpopts.IgnoreUnexported(manifest.HelmRelease{}),
			)
			assert.FatalIf(t, diff != "", "release mutated (-want +got):\n%s", diff)
		}
	}
	var canonical *chart.Chart
	for entryIndex := range cli.chartCache {
		entry := cli.chartCache[entryIndex]
		canonical = entry.chart
	}
	assert.FatalIf(
		t,
		canonical.Metadata.Version != "6.15.0" || canonical.Dependencies()[0].Metadata.Version != "1.2.3+child",
		"%s",
		"parallel renders mutated canonical metadata",
	)
}

func testTemplateOCIConcurrentIdentitiesCaseLoop(t *testing.T, loopInputs struct {
	output        *[2][]map[string]any
	testCaseInput **struct {
		name    string
		disable bool
	}
	errs     *[2]error
	round    *int
	expected *[2][]map[string]any
},
) {
	t.Helper()

	for i := range *loopInputs.output {
		version := []string{"6.15.0+ff3d3e14728f", "6.15.0+abcdef123456"}[i]
		if (*loopInputs.testCaseInput).disable {
			version = "6.15.0"
		}
		if loopInputs.errs[i] != nil || !hasRenderField(loopInputs.output[i], "version", version) {
			t.Fatalf("parallel render %d = %q, err = %v", i, loopInputs.output[i], loopInputs.errs[i])
		}
		assert.FatalIf(
			t,
			(*loopInputs.round) > 0 && !reflect.DeepEqual(loopInputs.output[i], loopInputs.expected[i]),
			"parallel render %d changed bytes",
			i,
		)
	}
}
