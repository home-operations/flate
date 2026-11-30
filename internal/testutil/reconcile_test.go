package testutil_test

import (
	"testing"

	"github.com/home-operations/flate/internal/testutil"
)

func TestDecodeReconcileWork_EmptySummary(t *testing.T) {
	t.Parallel()

	const diagnostic = `level=DEBUG msg="orchestrator: reconcile complete" work=[]
level=DEBUG msg="reconcile details" detail="orchestrator: reconcile complete"
`
	work, err := testutil.DecodeReconcileWork(diagnostic)
	if err != nil {
		t.Fatal(err)
	}
	if work.Summaries != 1 || len(work.Records) != 0 {
		t.Fatalf("got %+v, want one summary and no records", work)
	}
}
