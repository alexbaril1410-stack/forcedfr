package main

import (
 "encoding/json"
 "errors"
 "os"
 "path/filepath"
 "sort"
 "sync"
 "context"
 "log"
 "time"
)

type pendingGrabStore struct {
 mu sync.Mutex
 path string
 events map[int64]pluginEvent
}

func newPendingGrabStore(dataDir string) *pendingGrabStore {
 return &pendingGrabStore{path: filepath.Join(dataDir, "pending-grabs.json"), events: map[int64]pluginEvent{}}
}

func (s *pendingGrabStore) load() error {
 s.mu.Lock()
 defer s.mu.Unlock()
 raw, err := os.ReadFile(s.path)
 if errors.Is(err, os.ErrNotExist) { return nil }
 if err != nil { return err }
 var events []pluginEvent
 if err := json.Unmarshal(raw, &events); err != nil { return err }
 for _, ev := range events {
  if ev.ID > 0 && ev.Event == "download.grab" { s.events[ev.ID] = ev }
 }
 return nil
}

func (s *pendingGrabStore) put(ev pluginEvent) error {
 s.mu.Lock()
 defer s.mu.Unlock()
 if ev.ID <= 0 || ev.Event != "download.grab" { return errors.New("only identified download.grab events can be queued") }
 s.events[ev.ID] = ev
 return s.saveLocked()
}

func (s *pendingGrabStore) list() []pluginEvent {
 s.mu.Lock()
 defer s.mu.Unlock()
 out := make([]pluginEvent, 0, len(s.events))
 for _, ev := range s.events { out = append(out, ev) }
 sort.Slice(out, func(i,j int) bool { return out[i].ID < out[j].ID })
 return out
}

func (s *pendingGrabStore) remove(id int64) error {
 s.mu.Lock()
 defer s.mu.Unlock()
 previous, existed := s.events[id]
 if !existed {
  return nil
 }
 delete(s.events, id)
 if err := s.saveLocked(); err != nil {
  // Keep the event retryable in this process as well as on disk.
  s.events[id] = previous
  return err
 }
 return nil
}

func (s *pendingGrabStore) saveLocked() error {
 out := make([]pluginEvent, 0, len(s.events))
 for _, ev := range s.events { out = append(out, ev) }
 sort.Slice(out, func(i,j int) bool { return out[i].ID < out[j].ID })
 body, err := json.Marshal(out)
 if err != nil { return err }
 if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil { return err }
 tmp := s.path + ".tmp"
 if err := os.WriteFile(tmp, body, 0o600); err != nil { return err }
 if err := os.Rename(tmp, s.path); err != nil { _ = os.Remove(tmp); return err }
 return nil
}


// processPendingGrabEvents retries durable grab events independently of the
// stdin checkpoint. A grab may have been checkpointed after a transient error;
// the durable queue, not the event stream checkpoint, is authoritative for retry.
func processPendingGrabEvents(ctx context.Context, pending *pendingGrabStore, api *holyArrsClient, qbit *qBittorrentClient, paths *downloadPathResolver, inspections *inspectionStore, optionStore *torrentOptionStore) {
 if pending == nil {
  return
 }
 for _, ev := range pending.list() {
  eventCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
  err := handlePluginEvent(eventCtx, ev, api, qbit, paths, inspections, optionStore)
  cancel()
  if err != nil {
   log.Printf("pending grab event %d still waiting: %v", ev.ID, err)
   continue
  }
  if err := pending.remove(ev.ID); err != nil {
   log.Printf("could not clear pending grab event %d: %v", ev.ID, err)
  }
 }
}
