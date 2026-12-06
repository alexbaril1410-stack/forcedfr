package main

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "testing"
)

func TestQueueMissedDownloadRecoveryUsesExactActiveDownloadAndSkipsInspected(t *testing.T) {
 const existingHash = "existing-torrent-hash"
 const missingHash = "missed-torrent-hash"
 rows := []holyArrsDownload{
  {ID: 41, TitleID: 123, Protocol: "torrent", DownloaderID: 7, Hash: existingHash, Active: true},
  {ID: 42, TitleID: 123, Protocol: "torrent", DownloaderID: 7, Hash: missingHash, Active: true,
   Episodes: []struct { SlotID int64 `json:"slot_id"` }{{SlotID: 901}, {SlotID: 902}}},
 }
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  if r.URL.Path != "/api/v1/downloads/view" { http.NotFound(w, r); return }
  _ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: rows})
 }))
 defer server.Close()
 api, err := newHolyArrsClient(server.URL, "token")
 if err != nil { t.Fatal(err) }

 dir := t.TempDir()
 inspections := newInspectionStore(dir)
 if err := inspections.put(inspectionRecord{EventID: 55, DownloadID: 41, TitleID: 123, Hash: existingHash, Status: "metadata_ready", Decision: decisionPass}); err != nil {
  t.Fatal(err)
 }
 pending := newPendingGrabStore(dir)
 state := newEventState(dir)
 if err := state.load(); err != nil { t.Fatal(err) }
 if err := state.commit(1500); err != nil { t.Fatal(err) }
 if err := state.markMissed(499); err != nil { t.Fatal(err) }

 if err := queueMissedDownloadRecovery(context.Background(), api, pending, inspections, state); err != nil { t.Fatal(err) }
 queued := pending.list()
 if len(queued) != 1 { t.Fatalf("queued events = %+v, want only uninspected active torrent", queued) }
 if queued[0].ID != recoveryEventIDPrefix|42 { t.Fatalf("recovery event id = %d", queued[0].ID) }

 matched, err := api.matchGrab(context.Background(), queued[0].Payload)
 if err != nil { t.Fatal(err) }
 if matched.ID != 42 || matched.Hash != missingHash { t.Fatalf("matched recovered download = %+v", matched) }
 var payload holyArrsGrabPayload
 if err := json.Unmarshal(queued[0].Payload, &payload); err != nil { t.Fatal(err) }
 slots := payload.slotIDs()
 if !slots[901] || !slots[902] { t.Fatalf("recovered episode slots = %+v", slots) }

 required, _ := state.reconciliationRequired()
 if required { t.Fatal("missed-event marker should clear after every uninspected active torrent is durably queued") }
}

func TestQueueMissedDownloadRecoveryRetainsMarkerOnInventoryFailure(t *testing.T) {
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
 }))
 defer server.Close()
 api, err := newHolyArrsClient(server.URL, "token")
 if err != nil { t.Fatal(err) }
 state := newEventState(t.TempDir())
 if err := state.load(); err != nil { t.Fatal(err) }
 if err := state.markMissed(200); err != nil { t.Fatal(err) }
 err = queueMissedDownloadRecovery(context.Background(), api, newPendingGrabStore(t.TempDir()), newInspectionStore(t.TempDir()), state)
 if err == nil { t.Fatal("expected inventory failure") }
 required, after := state.reconciliationRequired()
 if !required || after != 200 { t.Fatalf("failed recovery cleared marker: required=%v after=%d", required, after) }
}


func TestQueueMissedRecoveryRetriesPartialInventoryWithoutDuplicatingQueuedEvents(t *testing.T) {
	rows := []holyArrsDownload{
		{ID: 61, TitleID: 321, Protocol: "torrent", DownloaderID: 8, Hash: "first-valid", Active: true},
		{ID: 62, TitleID: 321, Protocol: "torrent", DownloaderID: 8, Hash: "", Active: true},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/downloads/view" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: rows})
	}))
	defer server.Close()
	api, err := newHolyArrsClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	pending := newPendingGrabStore(dir)
	inspections := newInspectionStore(dir)
	state := newEventState(dir)
	if err := state.markMissed(900); err != nil {
		t.Fatal(err)
	}

	if err := queueMissedDownloadRecovery(context.Background(), api, pending, inspections, state); err == nil {
		t.Fatal("expected incomplete later inventory row to keep reconciliation pending")
	}
	if got := pending.list(); len(got) != 1 || got[0].ID != recoveryEventIDPrefix|61 {
		t.Fatalf("durably queued partial recovery = %+v", got)
	}
	if required, after := state.reconciliationRequired(); !required || after != 900 {
		t.Fatalf("partial recovery cleared marker: required=%v after=%d", required, after)
	}

	// HolyArrs becomes consistent before the next retry. The already queued
	// first row must remain a single event while the second is added.
	rows[1].Hash = "second-valid"
	if err := queueMissedDownloadRecovery(context.Background(), api, pending, inspections, state); err != nil {
		t.Fatalf("retry partial recovery: %v", err)
	}
	got := pending.list()
	if len(got) != 2 || got[0].ID != recoveryEventIDPrefix|61 || got[1].ID != recoveryEventIDPrefix|62 {
		t.Fatalf("recovered pending events after retry = %+v", got)
	}
	if required, _ := state.reconciliationRequired(); required {
		t.Fatal("marker should clear after all active downloads are durably queued")
	}
}
