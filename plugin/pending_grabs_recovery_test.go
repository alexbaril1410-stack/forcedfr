package main

import (
 "context"
 "encoding/json"
 "testing"
 "strings"
)

func TestPendingGrabIsRetriedAfterCheckpointAndRestart(t *testing.T) {
 t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
 dir := t.TempDir()
 inspections := newInspectionStore(dir)
 record := inspectionRecord{
  EventID: 101, DownloadID: 42, TitleID: 123, Hash: "already-inspected",
  Status: "metadata_ready", Decision: decisionPass, ActionState: "not_required",
 }
 if err := inspections.put(record); err != nil { t.Fatal(err) }

 event := pluginEvent{Event: "download.grab", ID: 101, Payload: json.RawMessage(`{"movie":{"id":123}}`)}
 encoded, err := json.Marshal(event)
 if err != nil { t.Fatal(err) }
 checkpoint := newEventState(dir)
 if err := checkpoint.load(); err != nil { t.Fatal(err) }
 pending := newPendingGrabStore(dir)
 if err := pending.load(); err != nil { t.Fatal(err) }
 // A temporary startup/API failure is recorded by the real event reader:
 // the grab is durably queued, while the stream checkpoint still advances.
 readPluginEvents(context.Background(), strings.NewReader(string(encoded)+"\\n"), checkpoint, nil, nil, pending, nil, inspections, newTorrentOptionStore(dir))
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
 processPendingGrabEvents(context.Background(), restartedPending, api, nil, nil, restartedInspections, newTorrentOptionStore(dir))
 if got := restartedPending.list(); len(got) != 0 { t.Fatalf("pending queue was not drained: %+v", got) }
 if restartedCheckpoint.last() != 101 { t.Fatalf("retry changed checkpoint: %d", restartedCheckpoint.last()) }
}

func TestPendingGrabRemainsQueuedWhenHolyArrsClientUnavailable(t *testing.T) {
 dir := t.TempDir()
 pending := newPendingGrabStore(dir)
 event := pluginEvent{Event: "download.grab", ID: 202, Payload: json.RawMessage(`{"movie":{"id":123}}`)}
 if err := pending.put(event); err != nil { t.Fatal(err) }
 processPendingGrabEvents(context.Background(), pending, nil, nil, nil, newInspectionStore(dir), newTorrentOptionStore(dir))
 got := pending.list()
 if len(got) != 1 || got[0].ID != 202 { t.Fatalf("failed event was not retained: %+v", got) }
}
