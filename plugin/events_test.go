package main

import (
	"encoding/json"
	"os"
 "net/http"
 "net/http/httptest"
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
 input := strings.NewReader(`{"event":"missed","payload":{"after":987}}`)
 readPluginEvents(context.Background(), input, state, nil, nil, newPendingGrabStore(dir), nil, newInspectionStore(dir), newTorrentOptionStore(dir))
 required, after := state.reconciliationRequired()
 if !required || after != 987 { t.Fatalf("missed marker required=%v after=%d", required, after) }
}


func TestGrabRemainsPendingWhenQBittorrentTemporarilyUnavailable(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 holyArrsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v1/downloads/view":
   _ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{
    ID:55, TitleID:123, Title:"Example", Protocol:"torrent", DownloaderID:7, Hash:hash, Active:true,
   }}})
  case "/api/v1/titles/123":
   _ = json.NewEncoder(w).Encode(holyArrsTitleMetadata{ID:123, Name:"Example"})
  default:
   http.NotFound(w, r)
  }
 }))
 defer holyArrsServer.Close()
 api, err := newHolyArrsClient(holyArrsServer.URL, "token")
 if err != nil { t.Fatal(err) }

 qbitServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:"session", Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/torrents/info":
   http.Error(w, "temporary qBittorrent outage", http.StatusServiceUnavailable)
  default:
   http.NotFound(w, r)
  }
 }))
 defer qbitServer.Close()
 qbit, err := newQBittorrentClient(qbitServer.URL, "user", "pass")
 if err != nil { t.Fatal(err) }

 dir := t.TempDir()
 state := newEventState(dir)
 if err := state.load(); err != nil { t.Fatal(err) }
 pending := newPendingGrabStore(dir)
 if err := pending.load(); err != nil { t.Fatal(err) }
 inspections := newInspectionStore(dir)
 if err := inspections.load(); err != nil { t.Fatal(err) }
 options := newTorrentOptionStore(dir)
 if err := options.load(); err != nil { t.Fatal(err) }

 event := pluginEvent{
  Event:"download.grab", ID:77,
  Payload:json.RawMessage(`{"data":{"title_id":123}}`),
 }
 encoded, err := json.Marshal(event)
 if err != nil { t.Fatal(err) }
 readPluginEvents(context.Background(), strings.NewReader(string(encoded)), state, api, qbit, pending, nil, inspections, options)

 queued := pending.list()
 if len(queued) != 1 || queued[0].ID != event.ID {
  t.Fatalf("grab should remain durably pending after qBittorrent outage: %+v", queued)
 }
 if state.last() != event.ID {
  t.Fatalf("event checkpoint = %d, want %d after durable queueing", state.last(), event.ID)
 }
 if _, ok := inspections.get(hash); ok {
  t.Fatal("no inspection or decision should be persisted when qBittorrent inventory is unavailable")
 }
 if _, ok := options.get(hash); ok {
  t.Fatal("no qBittorrent option snapshot should be created before torrent inventory succeeds")
 }
}
