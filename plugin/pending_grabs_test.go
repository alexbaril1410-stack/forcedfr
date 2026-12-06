package main

import (
 "encoding/json"
 "os"
 "testing"
)

func TestPendingGrabStorePersistsAndOrdersEvents(t *testing.T) {
 dir := t.TempDir()
 store := newPendingGrabStore(dir)
 for _, id := range []int64{9, 4} {
  ev := pluginEvent{Event:"download.grab", ID:id, Payload:json.RawMessage(`{"movie":{"id":1}}`)}
  if err := store.put(ev); err != nil { t.Fatal(err) }
 }
 got := store.list()
 if len(got) != 2 || got[0].ID != 4 || got[1].ID != 9 { t.Fatalf("pending events %+v", got) }
 reloaded := newPendingGrabStore(dir)
 if err := reloaded.load(); err != nil { t.Fatal(err) }
 if len(reloaded.list()) != 2 { t.Fatalf("reloaded pending events %+v", reloaded.list()) }
 if err := reloaded.remove(4); err != nil { t.Fatal(err) }
 if got := reloaded.list(); len(got) != 1 || got[0].ID != 9 { t.Fatalf("after remove %+v", got) }
}


func TestPendingGrabStoreRetainsEventWhenRemovalPersistenceFails(t *testing.T) {
	dir := t.TempDir()
	store := newPendingGrabStore(dir)
	ev := pluginEvent{Event: "download.grab", ID: 42, Payload: json.RawMessage(`{"movie":{"id":1}}`)}
	if err := store.put(ev); err != nil {
		t.Fatal(err)
	}

	blocker := dir + "/not-a-directory"
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}
	store.path = blocker + "/pending-grabs.json"
	if err := store.remove(ev.ID); err == nil {
		t.Fatal("expected queue persistence failure")
	}
	if got := store.list(); len(got) != 1 || got[0].ID != ev.ID {
		t.Fatalf("event was lost from in-memory retry queue: %+v", got)
	}

	reloaded := newPendingGrabStore(dir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	if got := reloaded.list(); len(got) != 1 || got[0].ID != ev.ID {
		t.Fatalf("event was lost from durable queue: %+v", got)
	}
}
