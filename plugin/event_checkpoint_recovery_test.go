package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestGrabReplayAfterCheckpointWriteFailureDoesNotReinspectOrRepeatDecision(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	const eventID = int64(711)
	const key = holyArrsDownloadKey(42)

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "saved inspection should avoid remote lookups", http.StatusInternalServerError)
	}))
	defer apiServer.Close()
	api, err := newHolyArrsClient(apiServer.URL, "token")
	if err != nil {
		t.Fatal(err)
	}

	dataDir := t.TempDir()
	inspections := newInspectionStore(dataDir)
	record := inspectionRecord{
		EventID: eventID, DownloadID: 42, TitleID: 123, Key: key,
		Status: "metadata_ready", Decision: decisionPass, ActionState: "not_required",
	}
	if err := inspections.put(record); err != nil {
		t.Fatal(err)
	}
	pending := newPendingGrabStore(dataDir)
	event := pluginEvent{
		Event: "download.grab", ID: eventID,
		Payload: json.RawMessage(`{"movie":{"id":123},"data":{"download_id":42}}`),
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}

	// The grab processing and pending-queue cleanup succeed, but the event
	// checkpoint cannot be written because its configured data path is a file.
	blocker := dataDir + "/checkpoint-blocker"
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}
	failedCheckpoint := newEventState(blocker)
	readHolyArrsPluginEvents(context.Background(), bytes.NewReader(append(encoded, '\n')), failedCheckpoint, api, pending, nil, inspections, newPieceOrderStore(dataDir))
	if failedCheckpoint.last() != 0 {
		t.Fatalf("failed checkpoint advanced in memory to %d", failedCheckpoint.last())
	}
	if got := pending.list(); len(got) != 0 {
		t.Fatalf("completed pending grab was not cleaned up: %+v", got)
	}

	// On restart HolyArrs may replay the event because the checkpoint was not
	// committed. The saved inspection must make that replay a harmless no-op.
	restartedCheckpoint := newEventState(dataDir)
	if err := restartedCheckpoint.load(); err != nil {
		t.Fatal(err)
	}
	restartedPending := newPendingGrabStore(dataDir)
	if err := restartedPending.load(); err != nil {
		t.Fatal(err)
	}
	restartedInspections := newInspectionStore(dataDir)
	if err := restartedInspections.load(); err != nil {
		t.Fatal(err)
	}
	readHolyArrsPluginEvents(context.Background(), bytes.NewReader(append(encoded, '\n')), restartedCheckpoint, api, restartedPending, nil, restartedInspections, newPieceOrderStore(dataDir))
	if restartedCheckpoint.last() != eventID {
		t.Fatalf("replayed event checkpoint = %d, want %d", restartedCheckpoint.last(), eventID)
	}
	if got := restartedPending.list(); len(got) != 0 {
		t.Fatalf("replayed event unexpectedly remained pending: %+v", got)
	}
	if saved, ok := restartedInspections.get(key); !ok || saved.Decision != decisionPass || saved.Status != "metadata_ready" {
		t.Fatalf("saved decision changed after replay: %+v, found=%v", saved, ok)
	}
}
