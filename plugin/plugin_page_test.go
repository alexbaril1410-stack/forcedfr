package main

import (
	"strings"
	"testing"
	"time"
)

func TestRenderInspectionPageEscapesContentAndSummarizesDecisions(t *testing.T) {
	records := []inspectionRecord{
		{
			EventID: 2, Hash: "hash-review", Status: "review_required",
			TitleContext: holyArrsTitleMetadata{Name: "<script>alert(1)</script>"},
			FileName: "folder/movie.mkv", Decision: decisionReview,
			DecisionReasons: []string{"Indicateur forcé inconnu <img>"},
			ActionState: "paused_for_review", NotificationState: "sent",
			Metadata: mediaMetadata{Tracks: []mediaTrack{{}, {}}},
			ReadBytes: 12345, CapturedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
			History: []inspectionHistoryEntry{{}},
		},
		{
			EventID: 1, Hash: "hash-pass", Status: "metadata_ready",
			TitleContext: holyArrsTitleMetadata{Name: "Arrival"},
			Decision: decisionPass, ActionState: "not_required",
			CapturedAt: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC),
		},
	}
	body, err := renderInspectionPage(records)
	if err != nil {
		t.Fatal(err)
	}
	page := string(body)
	if strings.Contains(page, "<script>alert(1)</script>") || strings.Contains(page, "<img>") {
		t.Fatal("untrusted inspection content was not HTML-escaped")
	}
	for _, want := range []string{"&lt;script&gt;", "Forced Detect", "REVIEW", "PASS", "paused_for_review", "Notification : sent", "Inspections : 2"} {
		if !strings.Contains(page, want) {
			t.Errorf("rendered page does not contain %q", want)
		}
	}
	if strings.Contains(page, "folder/movie.mkv") || !strings.Contains(page, "movie.mkv") {
		t.Fatal("page should show only the media filename, not its relative folder")
	}
}
