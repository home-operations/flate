package testutil_test

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/home-operations/flate/internal/testutil"
	"github.com/home-operations/flate/internal/testutil/assert"
	"github.com/home-operations/flate/pkg/manifest"
)

func TestDecodeReconcileWork_EmptySummary(t *testing.T) {
	t.Parallel()

	const summary = `level=DEBUG msg="orchestrator: reconcile complete"`
	const unrelated = `level=DEBUG msg="reconcile details" detail="orchestrator: reconcile complete"`
	const first = "{Key:{Tree:{Cluster:clusters/west Side:0} Owner:HelmRelease/apps/web Source:OCIRepository/apps/chart" +
		" Phase:post-render Input:some path/with}brace} Counts:{Attempts:18446744073709551615 Completed:2 Failures:3" +
		" CacheService:4 RemoteTransfers:5 LocalAcquisitions:6 FileEntries:7 ReaderEdges:8 OwnerPrepares:9" +
		" RawKeyPrepares:10 PeakConcurrent:11}}"
	const second = "{Key:{Tree:{Cluster:clusters/east Side:1} Owner:Kustomization/apps/${ZONE:=east}-db Source:/ Phase:preparation" +
		" Input:} Counts:{Attempts:0 Completed:0 Failures:0 CacheService:0 RemoteTransfers:0 LocalAcquisitions:0" +
		" FileEntries:17 ReaderEdges:18 OwnerPrepares:19 RawKeyPrepares:20 PeakConcurrent:4}}"
	firstCounts := manifest.WorkCounts{
		Attempts: math.MaxUint64, Completed: 2, Failures: 3, CacheService: 4,
		RemoteTransfers: 5, LocalAcquisitions: 6, FileEntries: 7, ReaderEdges: 8,
		OwnerPrepares: 9, RawKeyPrepares: 10, PeakConcurrent: 11,
	}
	totals := firstCounts
	totals.FileEntries, totals.ReaderEdges, totals.OwnerPrepares, totals.RawKeyPrepares = 24, 26, 28, 30
	quoted := func(rows string) string { return summary + " work=" + strconv.Quote("&["+rows+"]") }
	for _, tc := range []struct {
		name, diagnostic string
		want             testutil.ReconcileLog
		invalid          bool
	}{
		{
			name:       "explicit empty",
			diagnostic: summary + " work=[]\n" + unrelated,
			want:       testutil.ReconcileLog{Summaries: 1},
		},
		{
			name:       "complete rows and empty summary",
			diagnostic: summary + " work=&[]\n" + quoted(first+" "+second) + "\n",
			want: testutil.ReconcileLog{
				Summaries: 2,
				Totals:    totals,
				Records: []testutil.ReconcileRecord{
					{
						Tree:  manifest.TreeID{Cluster: "clusters/west", Side: manifest.TreeBase},
						Owner: "HelmRelease/apps/web", Source: "OCIRepository/apps/chart",
						Phase: manifest.WorkPostRender, Input: "some path/with}brace",
						Counts: firstCounts,
					},
					{
						Tree:  manifest.TreeID{Cluster: "clusters/east", Side: manifest.TreeHead},
						Owner: "Kustomization/apps/${ZONE:=east}-db", Source: "/", Phase: manifest.WorkPreparation,
						Counts: manifest.WorkCounts{
							FileEntries: 17, ReaderEdges: 18, OwnerPrepares: 19, RawKeyPrepares: 20, PeakConcurrent: 4,
						},
					},
				},
			},
		},
		{name: "missing work field", diagnostic: summary, invalid: true},
		{name: "invalid work quote", diagnostic: summary + ` work="&[unclosed]`, invalid: true},
		{name: "missing row counts", diagnostic: quoted("{Key:{Tree:{Cluster:. Side:0} Owner:/ Source:/ Phase:helm Input:}} " + second), invalid: true},
		{name: "missing counter", diagnostic: quoted(first + " " + strings.Replace(second, " PeakConcurrent:4", "", 1)), invalid: true},
		{name: "overflow", diagnostic: quoted(strings.Replace(first, "18446744073709551615", "18446744073709551616", 1)), invalid: true},
		{name: "invalid side", diagnostic: quoted(strings.Replace(first, "Side:0", "Side:2", 1)), invalid: true},
		{name: "trailing unreadable data", diagnostic: quoted(first + " unreadable"), invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := testutil.DecodeReconcileWork(tc.diagnostic)
			if tc.invalid {
				if err == nil {
					t.Fatalf("accepted malformed reconcile summary: %+v", got)
				}
				return
			}
			assert.NoError(t, err)
			assert.Diff(t, got, tc.want)
		})
	}
}
