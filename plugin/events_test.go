package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
 "context"
 "strings"
)

func TestEventCheckpointPersistsAndSkipsOlderIDs(t *testing.T) {
	dir := t.TempDir()
	state := newEventState(dir)
	if err := state.load(); err != nil {
		t.Fatal(err)
	}
	if err := state.commit(42); err != nil {
		t.Fatal(err)
	}
	if err := state.commit(41); err != nil {
		t.Fatal(err)
	}
	if got := state.last(); got != 42 {
		t.Fatalf("last id = %d, want 42", got)
	}

	reloaded := newEventState(dir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	if got := reloaded.last(); got != 42 {
		t.Fatalf("reloaded id = %d, want 42", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "event-checkpoint.json")); err != nil {
		t.Fatal(err)
	}
}

func TestMissedEventPayload(t *testing.T) {
	raw := json.RawMessage(`{"after":123}`)
	var got missedPayload
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.After != 123 {
		t.Fatalf("after = %d, want 123", got.After)
	}
}


func TestMissedEventReconciliationMarkerPersistsUntilCleared(t *testing.T) {
 dir := t.TempDir()
 state := newEventState(dir)
 if err := state.load(); err != nil { t.Fatal(err) }
 if err := state.commit(1500); err != nil { t.Fatal(err) }
 if err := state.markMissed(499); err != nil { t.Fatal(err) }

 restarted := newEventState(dir)
 if err := restarted.load(); err != nil { t.Fatal(err) }
 required, after := restarted.reconciliationRequired()
 if !required || after != 499 || restarted.last() != 1500 {
  t.Fatalf("reloaded state required=%v after=%d last=%d", required, after, restarted.last())
 }
 if err := restarted.clearMissed(); err != nil { t.Fatal(err) }
 final := newEventState(dir)
 if err := final.load(); err != nil { t.Fatal(err) }
 required, after = final.reconciliationRequired()
 if required || after != 0 { t.Fatalf("cleared state required=%v after=%d", required, after) }
}

func TestMissedEventReaderSchedulesDurableReconciliation(t *testing.T) {
 dir := t.TempDir()
 state := newEventState(dir)
 if err := state.load(); err != nil { t.Fatal(err) }
 input := strings.NewReader(`{"event":"missed","payload":{"after":987}}`+"\\n")
 readPluginEvents(context.Background(), input, state, nil, nil, newPendingGrabStore(dir), nil, newInspectionStore(dir), newTorrentOptionStore(dir))
 required, after := state.reconciliationRequired()
 if !required || after != 987 { t.Fatalf("missed marker required=%v after=%d", required, after) }
}
