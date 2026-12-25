package reach

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil/assert"
)

//nolint:tparallel // The second cold request compares bytes from the completed first request.
func TestRenderTrees_ReachScale(t *testing.T) {
	t.Parallel()
	var cases []reachCase
	for _, tc := range reachCases() {
		if tc.name == timeoutEdit || tc.name == intervalEdit {
			cases = append(cases, tc)
		}
	}
	cfg := reachConfig()
	controls, worlds := prepareReachWorlds(t, cases, &cfg, true)
	oracle := reachOracle{cfg: &cfg, controls: controls, worlds: worlds}
	oracle.render(t)
	cfg.RecordWork = true
	for pass, name := range []string{"control", "repeat"} {
		t.Run(name, func(t *testing.T) {
			for i := range worlds {
				t.Run(worlds[i].spec.name, func(t *testing.T) {
					t.Parallel()
					encoded, _ := runReachWorld(t, &worlds[i], &cfg)
					if pass == 0 {
						worlds[i].first = encoded
					} else {
						assert.Equal(t, encoded, worlds[i].first)
					}
				})
			}
		})
	}
}
