package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func newSnapshotReconciliationClient(t *testing.T, info func(http.ResponseWriter, *http.Request)) *qBittorrentClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			info(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil { t.Fatal(err) }
	return client
}

func newSnapshotReconciliationStore(t *testing.T) *torrentOptionStore {
	t.Helper()
	store := newTorrentOptionStore(t.TempDir())
	if err := store.put(torrentOptionSnapshot{
		Hash: snapshotTestHash, SequentialDownload: false,
		FirstLastPiecePriority: true, CapturedAt: time.Now().UTC(),
	}); err != nil { t.Fatal(err) }
	return store
}

func TestReconcileMissingTorrentSnapshotsRemovesOnlyConfirmedMissingTorrent(t *testing.T) {
	client := newSnapshotReconciliationClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{})
	})
	store := newSnapshotReconciliationStore(t)
	if err := reconcileMissingTorrentSnapshots(context.Background(), client, store); err != nil {
		t.Fatalf("reconcile missing torrent: %v", err)
	}
	if rows := store.list(); len(rows) != 0 {
		t.Fatalf("snapshot retained for confirmed missing torrent: %+v", rows)
	}
}

func TestReconcileMissingTorrentSnapshotsKeepsSnapshotForActiveTorrent(t *testing.T) {
	client := newSnapshotReconciliationClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{snapshotTestTorrent("/downloads/Film")})
	})
	store := newSnapshotReconciliationStore(t)
	if err := reconcileMissingTorrentSnapshots(context.Background(), client, store); err != nil {
		t.Fatalf("reconcile active torrent: %v", err)
	}
	if rows := store.list(); len(rows) != 1 {
		t.Fatalf("active torrent snapshot was removed: %+v", rows)
	}
}

func TestReconcileMissingTorrentSnapshotsKeepsSnapshotOnAPIError(t *testing.T) {
	client := newSnapshotReconciliationClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
	})
	store := newSnapshotReconciliationStore(t)
	if err := reconcileMissingTorrentSnapshots(context.Background(), client, store); err == nil {
		t.Fatal("expected qBittorrent API error")
	}
	if rows := store.list(); len(rows) != 1 {
		t.Fatalf("snapshot removed after transient API error: %+v", rows)
	}
}


func TestReconcileMissingTorrentSnapshotsKeepsSnapshotWhenContextIsCancelled(t *testing.T) {
	client := newSnapshotReconciliationClient(t, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{})
	})
	store := newSnapshotReconciliationStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := reconcileMissingTorrentSnapshots(ctx, client, store); err == nil {
		t.Fatal("expected cancelled reconciliation context")
	}
	if rows := store.list(); len(rows) != 1 {
		t.Fatalf("snapshot removed after cancelled reconciliation: %+v", rows)
	}
}
