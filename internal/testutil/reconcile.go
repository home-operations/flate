package testutil

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/home-operations/flate/pkg/manifest"
)

var reconcileMessage = regexp.MustCompile(`(?:^| )msg="orchestrator: reconcile complete"(?: |$)`)

var reconcileKey = regexp.MustCompile(
	`(?s)^\{Key:\{Tree:\{Cluster:(.*?) Side:([01])\} Owner:(.+?) Source:(.+?) Phase:([a-z]+(?:-[a-z]+)*) Input:(.*)$`,
)

var reconcileCounts = regexp.MustCompile(
	`^Attempts:(\d+) Completed:(\d+) Failures:(\d+) CacheService:(\d+) RemoteTransfers:(\d+) LocalAcquisitions:(\d+) ` +
		`FileEntries:(\d+) ReaderEdges:(\d+) OwnerPrepares:(\d+) RawKeyPrepares:(\d+) PeakConcurrent:(\d+)\}\}(?: |$)`,
)

// ReconcileRecord keeps the log's display identities, including synthetic owners.
type ReconcileRecord struct {
	Tree                 manifest.TreeID
	Owner, Source, Input string
	Phase                manifest.WorkPhase
	Counts               manifest.WorkCounts
}

// ReconcileLog counts summaries even when they contain no rows.
type ReconcileLog struct {
	Records   []ReconcileRecord
	Totals    manifest.WorkCounts
	Summaries int
}

// IsReconcileSummary matches the message field only.
func IsReconcileSummary(line string) bool {
	return reconcileMessage.MatchString(strings.TrimSuffix(line, "\n"))
}

// DecodeReconcileWork rejects partial summaries so absent rows cannot look like zero work.
func DecodeReconcileWork(diagnostic string) (ReconcileLog, error) {
	var work ReconcileLog
	for line := range strings.Lines(diagnostic) {
		line = strings.TrimSuffix(line, "\n")
		message := reconcileMessage.FindStringIndex(line)
		if message == nil {
			continue
		}
		work.Summaries++
		_, field, ok := strings.Cut(" "+line[message[1]:], " work=")
		if !ok {
			return ReconcileLog{}, fmt.Errorf("reconcile summary %d: missing work field", work.Summaries)
		}
		if err := work.decodeSummary(field); err != nil {
			return ReconcileLog{}, fmt.Errorf("reconcile summary %d: %w", work.Summaries, err)
		}
	}
	return work, nil
}

func (w *ReconcileLog) decodeSummary(field string) error {
	if strings.HasPrefix(field, `"`) {
		var err error
		field, err = strconv.Unquote(field)
		if err != nil {
			return fmt.Errorf("invalid quoted work field: %w", err)
		}
	}
	rows, ok := strings.CutPrefix(strings.TrimPrefix(field, "&"), "[")
	if !ok {
		return errors.New("invalid work list")
	}
	rows, ok = strings.CutSuffix(rows, "]")
	if !ok {
		return errors.New("invalid work list")
	}
	for index := 1; rows != ""; index++ {
		record, rest, err := decodeReconcileRecord(rows)
		if err != nil {
			return fmt.Errorf("row %d: %w", index, err)
		}
		w.Records = append(w.Records, record)
		w.Totals.Add(&record.Counts)
		rows = rest
	}
	return nil
}

func decodeReconcileRecord(rows string) (ReconcileRecord, string, error) {
	key, counts, _ := strings.Cut(rows, "} Counts:{")
	identity := reconcileKey.FindStringSubmatch(key)
	values := reconcileCounts.FindStringSubmatch(counts)
	if identity == nil || values == nil || strings.Contains(key, " {Key:{Tree:{") {
		return ReconcileRecord{}, "", fmt.Errorf("invalid work record for key %q", key)
	}
	record := ReconcileRecord{
		Tree: manifest.TreeID{
			Cluster: manifest.ClusterID(identity[1]),
			Side:    manifest.TreeSide(identity[2][0] - '0'),
		},
		Owner: identity[3], Source: identity[4], Phase: manifest.WorkPhase(identity[5]), Input: identity[6],
	}
	for i, target := range [...]*uint64{
		&record.Counts.Attempts, &record.Counts.Completed, &record.Counts.Failures,
		&record.Counts.CacheService, &record.Counts.RemoteTransfers, &record.Counts.LocalAcquisitions,
		&record.Counts.FileEntries, &record.Counts.ReaderEdges, &record.Counts.OwnerPrepares,
		&record.Counts.RawKeyPrepares, &record.Counts.PeakConcurrent,
	} {
		count, err := strconv.ParseUint(values[i+1], 10, 64)
		if err != nil {
			return ReconcileRecord{}, "", fmt.Errorf("invalid work count: %w", err)
		}
		*target = count
	}
	return record, counts[len(values[0]):], nil
}
