package main

import (
	"path/filepath"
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
	if _, err := filepath.Abs(dir); err != nil {
		t.Fatal(err)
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
