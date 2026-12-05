package main

import (\n\t"fmt"

	"testing"
)

func TestInspectionStorePersistsRecords(t *testing.T) {
	dir := t.TempDir()
	store := newInspectionStore(dir)
	record := inspectionRecord{
		EventID: 12, DownloadID: 34, TitleID: 56, Hash: "ABCDEF",
		Status: "metadata_ready", Metadata: mediaMetadata{Container: "matroska"},
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	reloaded := newInspectionStore(dir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	got, ok := reloaded.get("abcdef")
	if !ok || got.EventID != 12 || got.DownloadID != 34 || got.Metadata.Container != "matroska" {
		t.Fatalf("record = %+v, found=%v", got, ok)
	}
}

func TestInspectionStoreDoesNotReplaceNewerRecord(t *testing.T) {
	store := newInspectionStore(t.TempDir())
	newer := inspectionRecord{EventID: 20, Hash: "hash", Status: "metadata_ready"}
	older := inspectionRecord{EventID: 10, Hash: "HASH", Status: "review_required"}
	if err := store.put(newer); err != nil {
		t.Fatal(err)
	}
	if err := store.put(older); err != nil {
		t.Fatal(err)
	}
	got, ok := store.get("hash")
	if !ok || got.EventID != 20 || got.Status != "metadata_ready" {
		t.Fatalf("record = %+v, found=%v", got, ok)
	}
}


func TestInspectionStoreTracksDecisionAndActionHistory(t *testing.T) {
	dir := t.TempDir()
	store := newInspectionStore(dir)
	record := inspectionRecord{
		EventID: 41, DownloadID: 9, Hash: "history-hash",
		Status: "review_required", Decision: decisionReview,
		DecisionReasons: []string{"Métadonnées incomplètes"},
		ActionState: "review_pause_pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	record.ActionState = "paused_for_review"
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	// Reconciliation of an unchanged state must not create duplicate history.
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	reloaded := newInspectionStore(dir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	got, ok := reloaded.get("history-hash")
	if !ok {
		t.Fatal("inspection record was not persisted")
	}
	if len(got.History) != 2 {
		t.Fatalf("history length = %d, want 2: %+v", len(got.History), got.History)
	}
	if got.History[0].ActionState != "review_pause_pending" || got.History[1].ActionState != "paused_for_review" {
		t.Fatalf("unexpected action history: %+v", got.History)
	}
}

func TestInspectionStoreBoundsHistory(t *testing.T) {
	store := newInspectionStore(t.TempDir())
	record := inspectionRecord{EventID: 7, Hash: "bounded-history", Status: "metadata_ready"}
	for i := 0; i < maxInspectionHistoryEntries+25; i++ {
		record.ActionState = fmt.Sprintf("state-%d", i)
		if err := store.put(record); err != nil {
			t.Fatal(err)
		}
	}
	got, ok := store.get(record.Hash)
	if !ok {
		t.Fatal("inspection record not found")
	}
	if len(got.History) != maxInspectionHistoryEntries {
		t.Fatalf("history length = %d, want %d", len(got.History), maxInspectionHistoryEntries)
	}
	if got.History[0].ActionState != "state-25" {
		t.Fatalf("oldest retained state = %q, want state-25", got.History[0].ActionState)
	}
}
