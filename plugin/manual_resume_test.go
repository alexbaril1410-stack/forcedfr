package main

import (
	"testing"
	"time"
)

func TestRecordManuallyResumedReviews(t *testing.T) {
	store := newInspectionStore(t.TempDir())
	records := []inspectionRecord{
		{EventID: 1, DownloadID: 10, Hash: "forced-pause", Status: "review_required", Decision: decisionReview, ActionState: "paused_for_review", CapturedAt: time.Now()},
		{EventID: 2, DownloadID: 20, Hash: "already-paused", Status: "review_required", Decision: decisionReview, ActionState: "already_paused", CapturedAt: time.Now()},
	}
	for _, record := range records {
		if err := store.put(record); err != nil {
			t.Fatal(err)
		}
	}
	rows := []holyArrsDownload{
		{ID: 10, Active: true, State: "downloading"},
		{ID: 20, Active: true, State: "downloading"},
	}
	if got := recordManuallyResumedReviews(store, rows); got != 1 {
		t.Fatalf("updated = %d, want 1", got)
	}
	for hash, want := range map[string]string{
		"forced-pause": "resumed_manually",
		"already-paused": "already_paused",
	} {
		record, ok := store.get(hash)
		if !ok || record.ActionState != want {
			t.Errorf("%s action state = %q, want %q (found=%v)", hash, record.ActionState, want, ok)
		}
	}
}

func TestRecordManuallyResumedReviewsRequiresActiveNonPausedDownload(t *testing.T) {
	store := newInspectionStore(t.TempDir())
	for _, record := range []inspectionRecord{
		{EventID: 1, DownloadID: 10, Hash: "still-paused", Status: "review_required", Decision: decisionReview, ActionState: "paused_for_review", CapturedAt: time.Now()},
		{EventID: 2, DownloadID: 20, Hash: "inactive", Status: "review_required", Decision: decisionReview, ActionState: "paused_for_review", CapturedAt: time.Now()},
	} {
		if err := store.put(record); err != nil {
			t.Fatal(err)
		}
	}
	rows := []holyArrsDownload{
		{ID: 10, Active: true, State: "paused"},
		{ID: 20, Active: false, State: "downloading"},
	}
	if got := recordManuallyResumedReviews(store, rows); got != 0 {
		t.Fatalf("updated = %d, want 0", got)
	}
}
