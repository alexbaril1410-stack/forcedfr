package main

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "os"
 "testing"
 "strings"
)

func TestPendingGrabIsRetriedAfterCheckpointAndRestart(t *testing.T) {
 t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
 dir := t.TempDir()
 inspections := newInspectionStore(dir)
 record := inspectionRecord{
  EventID: 101, DownloadID: 42, TitleID: 123, Key: holyArrsDownloadKey(42),
  Status: "metadata_ready", Decision: decisionPass, ActionState: "not_required",
 }
 if err := inspections.put(record); err != nil { t.Fatal(err) }

 event := pluginEvent{Event: "download.grab", ID: 101, Payload: json.RawMessage(`{"movie":{"id":123},"data":{"download_id":42}}`)}
 encoded, err := json.Marshal(event)
 if err != nil { t.Fatal(err) }
 checkpoint := newEventState(dir)
 if err := checkpoint.load(); err != nil { t.Fatal(err) }
 pending := newPendingGrabStore(dir)
 if err := pending.load(); err != nil { t.Fatal(err) }
 // A temporary startup/API failure is recorded by the real event reader:
 // the grab is durably queued, while the stream checkpoint still advances.
 readHolyArrsPluginEvents(context.Background(), strings.NewReader(string(encoded)+"\n"), checkpoint, nil, pending, nil, inspections, newPieceOrderStore(dir))
 if checkpoint.last() != 101 { t.Fatalf("checkpoint = %d, want 101", checkpoint.last()) }
 if got := pending.list(); len(got) != 1 || got[0].ID != 101 { t.Fatalf("failed grab was not durably queued: %+v", got) }

 // Simulate process restart: the event checkpoint is already ahead, but the
 // durable pending queue must still be drained by periodic reconciliation.
 restartedCheckpoint := newEventState(dir)
 if err := restartedCheckpoint.load(); err != nil { t.Fatal(err) }
 if restartedCheckpoint.last() != 101 { t.Fatalf("checkpoint = %d, want 101", restartedCheckpoint.last()) }
 restartedPending := newPendingGrabStore(dir)
 if err := restartedPending.load(); err != nil { t.Fatal(err) }
 restartedInspections := newInspectionStore(dir)
 if err := restartedInspections.load(); err != nil { t.Fatal(err) }

 api, err := newHolyArrsClient("http://127.0.0.1:1", "token")
 if err != nil { t.Fatal(err) }
 processHolyArrsPendingGrabs(context.Background(), restartedPending, api, nil, restartedInspections, newPieceOrderStore(dir))
 if got := restartedPending.list(); len(got) != 0 { t.Fatalf("pending queue was not drained: %+v", got) }
 if restartedCheckpoint.last() != 101 { t.Fatalf("retry changed checkpoint: %d", restartedCheckpoint.last()) }
}

func TestPendingGrabRemainsQueuedWhenHolyArrsClientUnavailable(t *testing.T) {
 dir := t.TempDir()
 pending := newPendingGrabStore(dir)
 event := pluginEvent{Event: "download.grab", ID: 202, Payload: json.RawMessage(`{"movie":{"id":123},"data":{"download_id":202}}`)}
 if err := pending.put(event); err != nil { t.Fatal(err) }
 processHolyArrsPendingGrabs(context.Background(), pending, nil, nil, newInspectionStore(dir), newPieceOrderStore(dir))
 got := pending.list()
 if len(got) != 1 || got[0].ID != 202 { t.Fatalf("failed event was not retained: %+v", got) }
}


func TestPendingGrabCleanupFailureAfterRemoteRejectDoesNotRepeatAction(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")
	const downloadID = int64(42)
	active := true
	rejectPosts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/downloads/view":
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{
				ID: downloadID, TitleID: 123, Protocol: "torrent", DownloaderID: 7,
				Hash: "reject-retry-hash", Active: active,
			}}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/downloads/42/remove":
			rejectPosts++
			active = false
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	api, err := newHolyArrsClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	inspections := newInspectionStore(dir)
	record := inspectionRecord{
		EventID: 501, DownloadID: downloadID, TitleID: 123, Key: holyArrsDownloadKey(downloadID),
		Status: "metadata_ready", Decision: decisionReject, ActionState: "pending",
	}
	if err := inspections.put(record); err != nil {
		t.Fatal(err)
	}
	pending := newPendingGrabStore(dir)
	event := pluginEvent{Event: "download.grab", ID: record.EventID, Payload: json.RawMessage(`{"movie":{"id":123},"data":{"download_id":42}}`)}
	if err := pending.put(event); err != nil {
		t.Fatal(err)
	}

	// Simulate a filesystem failure only when the successfully processed
	// pending event is removed. The remote action and local decision checkpoint
	// both succeed, but the queue entry must remain durable and retryable.
	blocker := dir + "/not-a-directory"
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}
	pending.path = blocker + "/pending-grabs.json"
	processHolyArrsPendingGrabs(context.Background(), pending, api, nil, inspections, newPieceOrderStore(dir))
	if active || rejectPosts != 1 {
		t.Fatalf("remote rejection state active=%v POST count=%d", active, rejectPosts)
	}
	if got := pending.list(); len(got) != 1 || got[0].ID != event.ID {
		t.Fatalf("pending event was lost after queue cleanup failure: %+v", got)
	}
	if got, ok := inspections.get(inspectionStorageKey(record)); !ok || got.ActionState != "applied" {
		t.Fatalf("remote action checkpoint = %+v, found=%v", got, ok)
	}

	// Restart from the durable files. HolyArrs already reports the download
	// inactive, so recovery must not send another remove request.
	restartedPending := newPendingGrabStore(dir)
	if err := restartedPending.load(); err != nil {
		t.Fatal(err)
	}
	restartedInspections := newInspectionStore(dir)
	if err := restartedInspections.load(); err != nil {
		t.Fatal(err)
	}
	processHolyArrsPendingGrabs(context.Background(), restartedPending, api, nil, restartedInspections, newPieceOrderStore(dir))
	if got := restartedPending.list(); len(got) != 0 {
		t.Fatalf("pending event was not cleared after successful retry: %+v", got)
	}
	if rejectPosts != 1 {
		t.Fatalf("remote rejection was repeated %d times, want exactly once", rejectPosts)
	}
}
