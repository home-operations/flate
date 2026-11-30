package testutil

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var reconcileRecord = regexp.MustCompile(
	`Tree:\{Cluster:[^ ]+ Side:([01])\} Owner:([^ ]+) Source:[^ ]+ Phase:([a-z]+) Input:([^}]*)\} ` +
		`Counts:\{Attempts:(\d+) Completed:(\d+) Failures:(\d+) CacheService:(\d+)`,
)

// ReconcileRecord holds the counters and work identity from a reconcile summary.
type ReconcileRecord struct {
	Side, Owner, Phase, Input                   string
	Attempts, Completed, Failures, CacheService int
}

// ReconcileLog retains the number of summaries even when a summary has no records.
type ReconcileLog struct {
	Records   []ReconcileRecord
	Summaries int
}

// IsReconcileSummary matches the log message field so that other diagnostic fields cannot count as summaries.
func IsReconcileSummary(line string) bool {
	return strings.Contains(line, `msg="orchestrator: reconcile complete"`)
}

// DecodeReconcileWork reads the reconcile summaries emitted by the CLI in debug mode.
func DecodeReconcileWork(diagnostic string) (ReconcileLog, error) {
	var work ReconcileLog
	for line := range strings.Lines(diagnostic) {
		if !IsReconcileSummary(line) {
			continue
		}
		work.Summaries++
		for _, row := range reconcileRecord.FindAllStringSubmatch(line, -1) {
			var counts [4]int
			for i := range counts {
				count, err := strconv.Atoi(row[5+i])
				if err != nil {
					return ReconcileLog{}, fmt.Errorf("decode reconcile work: %w", err)
				}
				counts[i] = count
			}
			work.Records = append(work.Records, ReconcileRecord{
				Side: row[1], Owner: row[2], Phase: row[3], Input: row[4],
				Attempts: counts[0], Completed: counts[1], Failures: counts[2], CacheService: counts[3],
			})
		}
	}
	return work, nil
}
