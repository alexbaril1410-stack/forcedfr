package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
)

func TestQBittorrentSnapshotSurvivesRestartAfterAmbiguousPreparationFailure(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	var firstLast atomic.Bool
	var toggleRequests atomic.Int32
	firstLast.Store(false)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: false, FirstLastPiecePriority: firstLast.Load(),
			}})
		case "/api/v2/torrents/toggleFirstLastPiecePrio":
			toggleRequests.Add(1)
			applied := !firstLast.Load()
			firstLast.Store(applied)
			if applied {
				// qBittorrent applies the toggle, but the client receives an error.
				http.Error(w, "response lost after applying toggle", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dataDir := t.TempDir()
	store := newTorrentOptionStore(dataDir)
	firstClient, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	if err := firstClient.preparePartialInspection(context.Background(), hash, store); err == nil {
		t.Fatal("expected preparation to report the ambiguous qBittorrent response")
	}
	if !firstLast.Load() {
		t.Fatal("test server did not apply the first/last-piece priority toggle")
	}
	snapshot, ok := store.get(hash)
	if !ok || snapshot.FirstLastPiecePriority {
		t.Fatalf("original snapshot was not persisted: %+v, present=%v", snapshot, ok)
	}

	// Simulate a process restart: both the qBittorrent client and option store
	// are reconstructed from durable state before restoration is attempted.
	reloadedStore := newTorrentOptionStore(dataDir)
	if err := reloadedStore.load(); err != nil {
		t.Fatal(err)
	}
	secondClient, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	if err := secondClient.restorePartialInspection(context.Background(), hash, reloadedStore); err != nil {
		t.Fatalf("restore after restart: %v", err)
	}
	if firstLast.Load() {
		t.Fatal("original first/last-piece priority setting was not restored")
	}
	if got := toggleRequests.Load(); got != 2 {
		t.Fatalf("toggle requests = %d, want one apply and one restore", got)
	}
	if _, ok := reloadedStore.get(hash); ok {
		t.Fatal("snapshot should be removed after successful restoration")
	}
}


func TestQBittorrentRestartRestoresSnapshotPersistedBeforeAnyOptionChange(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	var toggleRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false,
			}})
		case "/api/v2/torrents/toggleSequentialDownload", "/api/v2/torrents/toggleFirstLastPiecePrio":
			toggleRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dataDir := t.TempDir()
	store := newTorrentOptionStore(dataDir)
	if err := store.put(torrentOptionSnapshot{
		Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false,
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash immediately after the original options snapshot was
	// persisted but before the first qBittorrent setting change was sent.
	restartedStore := newTorrentOptionStore(dataDir)
	if err := restartedStore.load(); err != nil {
		t.Fatal(err)
	}
	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.restorePartialInspection(context.Background(), hash, restartedStore); err != nil {
		t.Fatal(err)
	}
	if got := toggleRequests.Load(); got != 0 {
		t.Fatalf("restoration toggled unchanged options %d times", got)
	}
	if _, ok := restartedStore.get(hash); ok {
		t.Fatal("snapshot should be cleared after confirming original settings are already active")
	}
}


func TestQBittorrentDoesNotChangeOptionsWhenSnapshotCannotBePersisted(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	var toggleRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: true, FirstLastPiecePriority: false,
			}})
		case "/api/v2/torrents/toggleSequentialDownload", "/api/v2/torrents/toggleFirstLastPiecePrio":
			toggleRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	blocker := dir + "/not-a-directory"
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}
	store := newTorrentOptionStore(dir)
	store.path = blocker + "/torrent-options.json"

	if err := client.preparePartialInspection(context.Background(), hash, store); err == nil {
		t.Fatal("expected snapshot persistence failure")
	}
	if got := toggleRequests.Load(); got != 0 {
		t.Fatalf("qBittorrent options were changed %d times without a durable snapshot", got)
	}
	if rows := store.list(); len(rows) != 0 {
		t.Fatalf("in-memory snapshot should roll back after persistence failure: %+v", rows)
	}
}


func TestQBittorrentRestoredSettingsKeepSnapshotWhenCleanupPersistenceFails(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	var toggleRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false,
			}})
		case "/api/v2/torrents/toggleSequentialDownload", "/api/v2/torrents/toggleFirstLastPiecePrio":
			toggleRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	store := newTorrentOptionStore(dir)
	snapshot := torrentOptionSnapshot{Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false}
	if err := store.put(snapshot); err != nil {
		t.Fatal(err)
	}
	blocker := dir + "/not-a-directory"
	if err := os.WriteFile(blocker, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}
	originalPath := store.path
	store.path = blocker + "/torrent-options.json"

	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.restorePartialInspection(context.Background(), hash, store); err == nil {
		t.Fatal("expected snapshot cleanup persistence failure")
	}
	if _, ok := store.get(hash); !ok {
		t.Fatal("snapshot must remain available for retry when cleanup cannot be persisted")
	}
	if got := toggleRequests.Load(); got != 0 {
		t.Fatalf("restoration changed already-correct settings %d times", got)
	}

	// Once durable storage is writable again, retry verifies the remote state
	// and removes the now-unneeded snapshot without toggling either setting.
	store.path = originalPath
	if err := client.restorePartialInspection(context.Background(), hash, store); err != nil {
		t.Fatalf("retry snapshot cleanup: %v", err)
	}
	if _, ok := store.get(hash); ok {
		t.Fatal("snapshot should be removed after cleanup succeeds")
	}
	if got := toggleRequests.Load(); got != 0 {
		t.Fatalf("retry toggled already-correct settings %d times", got)
	}
}
