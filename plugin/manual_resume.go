package main

import (
	"strings"
	"time"
)

// recordManuallyResumedReviews records a REVIEW as resumed only after HolyArrs
// reports that a torrent previously paused by Forced Detect is active again.
// A download that was already paused before the plugin intervention never
// enters this state and is never inferred to have been approved.
func recordManuallyResumedReviews(inspections *inspectionStore, rows []holyArrsDownload) int {
	if inspections == nil || len(rows) == 0 {
		return 0
	}
	byID := make(map[int64]holyArrsDownload, len(rows))
	for _, row := range rows {
		if row.ID > 0 {
			byID[row.ID] = row
		}
	}
	updated := 0
	for _, record := range inspections.list() {
		if record.ActionState != "paused_for_review" || record.DownloadID <= 0 {
			continue
		}
		row, ok := byID[record.DownloadID]
		if !ok || !row.Active || strings.EqualFold(strings.TrimSpace(row.State), "paused") {
			continue
		}
		record.ActionState = "resumed_manually"
		record.DecidedAt = time.Now().UTC()
		if err := inspections.put(record); err == nil {
			updated++
		}
	}
	return updated
}
