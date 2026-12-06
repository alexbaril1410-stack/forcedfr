package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

const snapshotTestHash = "0123456789abcdef0123456789abcdef01234567"

func newSnapshotTestClient(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *qBittorrentClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)
	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil { t.Fatal(err) }
	return client
}

func snapshotTestTorrent(contentPath string) qBittorrentTorrent {
	return qBittorrentTorrent{
		Hash: snapshotTestHash, Name: "Film", SavePath: "/downloads",
		ContentPath: contentPath, Size: 4096, Progress: 0.4, State: "downloading",
	}
}

func snapshotTestFiles() []qBittorrentFile {
	return []qBittorrentFile{{Index: 0, Name: "Film.mkv", Size: 4096, PieceRange: []int{0, 0}}}
}

func TestQBittorrentInspectionSnapshotRetriesInconsistentPieceStates(t *testing.T) {
	var stateCalls atomic.Int32
	client := newSnapshotTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{snapshotTestTorrent("/downloads/Film")})
		case "/api/v2/torrents/files":
			_ = json.NewEncoder(w).Encode(snapshotTestFiles())
		case "/api/v2/torrents/properties":
			pieces := 2
			if stateCalls.Load() > 0 { pieces = 1 }
			_ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: pieces})
		case "/api/v2/torrents/pieceStates":
			stateCalls.Add(1)
			_, _ = w.Write([]byte("[2]"))
		default:
			http.NotFound(w, r)
		}
	})
	expected := snapshotTestTorrent("/downloads/Film")
	got, err := client.inspectionSnapshot(context.Background(), snapshotTestHash, expected, snapshotTestFiles())
	if err != nil { t.Fatalf("inspectionSnapshot: %v", err) }
	if len(got.PieceStates) != 1 || got.Properties.PiecesNum != 1 {
		t.Fatalf("snapshot did not use consistent retry: %+v", got)
	}
	if calls := stateCalls.Load(); calls != 2 {
		t.Fatalf("piece-state reads = %d, want 2", calls)
	}
}

func TestQBittorrentInspectionSnapshotDoesNotUseTorrentRemovedMidRead(t *testing.T) {
	var infoCalls atomic.Int32
	client := newSnapshotTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			if infoCalls.Add(1) == 1 {
				_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{snapshotTestTorrent("/downloads/Film")})
			} else {
				_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{})
			}
		case "/api/v2/torrents/files":
			_ = json.NewEncoder(w).Encode(snapshotTestFiles())
		case "/api/v2/torrents/properties":
			_ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1})
		case "/api/v2/torrents/pieceStates":
			_, _ = w.Write([]byte("[2]"))
		default:
			http.NotFound(w, r)
		}
	})
	_, err := client.inspectionSnapshot(context.Background(), snapshotTestHash, snapshotTestTorrent("/downloads/Film"), snapshotTestFiles())
	if !errors.Is(err, ErrQBittorrentTorrentNotFound) {
		t.Fatalf("inspectionSnapshot error = %v, want torrent-not-found", err)
	}
}

func TestQBittorrentInspectionSnapshotRejectsTorrentMovedDuringRead(t *testing.T) {
	var infoCalls atomic.Int32
	client := newSnapshotTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			path := "/downloads/Film"
			if infoCalls.Add(1) > 1 { path = "/new-downloads/Film" }
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{snapshotTestTorrent(path)})
		case "/api/v2/torrents/files":
			_ = json.NewEncoder(w).Encode(snapshotTestFiles())
		case "/api/v2/torrents/properties":
			_ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1})
		case "/api/v2/torrents/pieceStates":
			_, _ = w.Write([]byte("[2]"))
		default:
			http.NotFound(w, r)
		}
	})
	_, err := client.inspectionSnapshot(context.Background(), snapshotTestHash, snapshotTestTorrent("/downloads/Film"), snapshotTestFiles())
	if !errors.Is(err, ErrQBittorrentTorrentChanging) {
		t.Fatalf("inspectionSnapshot error = %v, want changing-torrent", err)
	}
}

func TestQBittorrentInspectionSnapshotAllowsNormalProgressChanges(t *testing.T) {
	var infoCalls atomic.Int32
	client := newSnapshotTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			torrent := snapshotTestTorrent("/downloads/Film")
			torrent.Progress = float64(infoCalls.Add(1)) / 10
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{torrent})
		case "/api/v2/torrents/files":
			_ = json.NewEncoder(w).Encode(snapshotTestFiles())
		case "/api/v2/torrents/properties":
			_ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{PieceSize: 4096, TotalSize: 4096, PiecesNum: 1})
		case "/api/v2/torrents/pieceStates":
			_, _ = w.Write([]byte("[2]"))
		default:
			http.NotFound(w, r)
		}
	})
	got, err := client.inspectionSnapshot(context.Background(), snapshotTestHash, snapshotTestTorrent("/downloads/Film"), snapshotTestFiles())
	if err != nil { t.Fatalf("normal progress change rejected: %v", err) }
	if got.Torrent.Progress != 0.2 { t.Fatalf("returned torrent progress = %v, want latest 0.2", got.Torrent.Progress) }
}
