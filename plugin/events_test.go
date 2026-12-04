package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
