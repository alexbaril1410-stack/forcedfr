package main

import (
 "encoding/json"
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
