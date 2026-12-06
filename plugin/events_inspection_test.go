package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestDownloadGrabPipelineRecoversAfterRestartAndPersistsMatroskaMetadata(t *testing.T) {
	downloadRoot := t.TempDir()
	audioTrack := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{1}),
		ebmlElementBytes(0x83, []byte{2}),
		ebmlElementBytes(0x86, []byte("A_AAC")),
		ebmlElementBytes(0x22B59C, []byte("fra")),
	)
	videoTrack := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{2}),
		ebmlElementBytes(0x83, []byte{1}),
		ebmlElementBytes(0x86, []byte("V_MPEG4/ISO/AVC")),
	)
	subtitleTrack := ebmlElementBytes(0xAE,
		ebmlElementBytes(0xD7, []byte{3}),
		ebmlElementBytes(0x83, []byte{17}),
		ebmlElementBytes(0x86, []byte("S_TEXT/UTF8")),
		ebmlElementBytes(0x22B59C, []byte("fra")),
		ebmlElementBytes(0x55AA, []byte{1}),
	)
	tracks := ebmlElementBytes(0x1654AE6B, append(append(audioTrack, videoTrack...), subtitleTrack...))
	segment := append([]byte{0x18, 0x53, 0x80, 0x67, 0xFF}, tracks...)
	mediaBytes := append(ebmlElementBytes(0x1A45DFA3), segment...)
	mediaPath := filepath.Join(downloadRoot, "Film.mkv")
	if err := os.WriteFile(mediaPath, mediaBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	const hash = "0123456789abcdef0123456789abcdef01234567"
	sequential, firstLast := false, false
	pieceState := 0

	holyArrs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer holy-token" {
			t.Errorf("HolyArrs authorization header missing")
		}
		if r.URL.Path == "/api/v1/titles/123" {
			_, _ = w.Write([]byte(`{"id":123,"kind":"movie","name":"Example film","original_language":"en","overview":"A story with multiple languages","genres":["Drama"]}`))
			return
		}
		if r.URL.Path != "/api/v1/downloads/view" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{
			ID: 42, TitleID: 123, Protocol: "torrent", DownloaderID: 7,
			Hash: hash, Active: true,
		}}})
	}))
	defer holyArrs.Close()

	qbit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "test-session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, Name: "Film", SavePath: downloadRoot, ContentPath: mediaPath, Progress: 0.1,
				SequentialDownload: sequential, FirstLastPiecePriority: firstLast,
			}})
		case "/api/v2/torrents/files":
			_ = json.NewEncoder(w).Encode([]qBittorrentFile{{
				Index: 0, Name: "Film.mkv", Size: int64(len(mediaBytes)), PieceRange: []int{0, 0},
			}})
		case "/api/v2/torrents/toggleSequentialDownload":
			sequential = !sequential
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/toggleFirstLastPiecePrio":
			firstLast = !firstLast
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/properties":
			_ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{
				PieceSize: 4096, TotalSize: int64(len(mediaBytes)), PiecesNum: 1,
			})
		case "/api/v2/torrents/pieceStates":
			if pieceState == 2 {
				_, _ = w.Write([]byte("[2]"))
			} else {
				_, _ = w.Write([]byte("[0]"))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer qbit.Close()

	api, err := newHolyArrsClient(holyArrs.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	qb, err := newQBittorrentClient(qbit.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	paths, err := newDownloadPathResolver("", []string{downloadRoot})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_AUDIO_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES", "fra")
	dataDir := t.TempDir()
	inspections := newInspectionStore(dataDir)
	optionStore := newTorrentOptionStore(dataDir)
	if err := optionStore.load(); err != nil {
		t.Fatal(err)
	}
	event := pluginEvent{
		Event: "download.grab", ID: 9,
		Payload: json.RawMessage(`{"movie":{"id":123},"data":{}}`),
	}
	pending := newPendingGrabStore(dataDir)
	checkpoint := newEventState(dataDir)
	if err := checkpoint.load(); err != nil {
		t.Fatal(err)
	}
	encodedEvent, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	// Exercise the real stdin event reader: the first inspection cannot read
	// metadata yet, so it must persist the grab before advancing its checkpoint.
	readPluginEvents(context.Background(), bytes.NewReader(append(encodedEvent, '\n')), checkpoint, api, qb, pending, paths, inspections, optionStore)
	if checkpoint.last() != event.ID {
		t.Fatalf("event checkpoint = %d, want %d", checkpoint.last(), event.ID)
	}
	if got := pending.list(); len(got) != 1 || got[0].ID != event.ID {
		t.Fatalf("incomplete grab was not retained for retry: %+v", got)
	}
	if _, ok := inspections.get(hash); ok {
		t.Fatal("metadata was persisted before any piece was downloaded")
	}
	if sequential || !firstLast || len(optionStore.list()) != 1 {
		t.Fatalf("inspection should preserve sequential mode and prioritize first/last pieces while waiting: sequential=%v firstLast=%v snapshots=%+v", sequential, firstLast, optionStore.list())
	}

	// Simulate a process restart while the media prefix is still incomplete.
	// The checkpoint, pending grab and qBittorrent snapshot are all reloaded.
	restartedCheckpoint := newEventState(dataDir)
	if err := restartedCheckpoint.load(); err != nil {
		t.Fatalf("reload event checkpoint after restart: %v", err)
	}
	if restartedCheckpoint.last() != event.ID {
		t.Fatalf("reloaded checkpoint = %d, want %d", restartedCheckpoint.last(), event.ID)
	}
	pending = newPendingGrabStore(dataDir)
	if err := pending.load(); err != nil {
		t.Fatalf("reload pending grab queue after restart: %v", err)
	}
	inspections = newInspectionStore(dataDir)
	if err := inspections.load(); err != nil {
		t.Fatalf("reload inspection store after restart: %v", err)
	}
	optionStore = newTorrentOptionStore(dataDir)
	if err := optionStore.load(); err != nil {
		t.Fatalf("reload qBittorrent option snapshots after restart: %v", err)
	}
	if _, ok := optionStore.get(hash); !ok {
		t.Fatal("qBittorrent option snapshot was lost across restart")
	}
	// Recreate both HTTP clients as the real plugin process would after restart.
	api, err = newHolyArrsClient(holyArrs.URL, "holy-token")
	if err != nil {
		t.Fatalf("recreate HolyArrs client: %v", err)
	}
	qb, err = newQBittorrentClient(qbit.URL, "user", "pass")
	if err != nil {
		t.Fatalf("recreate qBittorrent client: %v", err)
	}

	pieceState = 2
	processPendingGrabEvents(context.Background(), pending, api, qb, paths, inspections, optionStore)
	if got := pending.list(); len(got) != 0 {
		t.Fatalf("successfully processed grab remained pending: %+v", got)
	}
	record, ok := inspections.get(hash)
	if !ok {
		t.Fatal("inspection record was not persisted")
	}
	if record.Status != "metadata_ready" || record.Decision != decisionPass || record.DownloadID != 42 || record.Metadata.Container != "matroska" || record.TitleContext.OriginalLanguage == nil || *record.TitleContext.OriginalLanguage != "en" {
		t.Fatalf("inspection record = %+v", record)
	}
	if len(record.Metadata.Tracks) != 3 || record.Metadata.Tracks[0].Language != "fra" {
		t.Fatalf("extracted tracks = %+v", record.Metadata.Tracks)
	}
	if sequential || firstLast {
		t.Fatalf("qBittorrent inspection settings were not restored: sequential=%v firstLast=%v", sequential, firstLast)
	}
	if len(optionStore.list()) != 0 {
		t.Fatalf("option snapshots remain after restoration: %+v", optionStore.list())
	}
	// A replay after a crash or duplicate delivery must not inspect or overwrite again.
	if err := handlePluginEvent(context.Background(), event, api, qb, paths, inspections, optionStore); err != nil {
		t.Fatal(err)
	}
}


func TestGrabRetryAppliesSavedDecisionEvenWhenDownloadIsNoLongerActive(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/downloads/view" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{}})
	}))
	defer server.Close()
	api, err := newHolyArrsClient(server.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	inspections := newInspectionStore(t.TempDir())
	record := inspectionRecord{
		EventID: 77, DownloadID: 42, TitleID: 123, Hash: "finished-hash",
		Status: "metadata_ready", Decision: decisionReject, ActionState: "pending",
	}
	if err := inspections.put(record); err != nil {
		t.Fatal(err)
	}
	event := pluginEvent{Event: "download.grab", ID: 77}
	if err := handlePluginEvent(context.Background(), event, api, nil, nil, inspections, newTorrentOptionStore(t.TempDir())); err != nil {
		t.Fatal(err)
	}
	saved, ok := inspections.get("finished-hash")
	if !ok || saved.ActionState != "applied" {
		t.Fatalf("saved decision = %+v, found=%v", saved, ok)
	}
}

func TestDecisionResumesFromPersistedExtractedMetadataAfterRestart(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_AUDIO_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_OPENAI_API_KEY", "")

	dataDir := t.TempDir()
	store := newInspectionStore(dataDir)
	record := inspectionRecord{
		EventID: 91, DownloadID: 42, TitleID: 123, Hash: "restart-metadata",
		Status: "metadata_extracted",
		Metadata: mediaMetadata{Container: "matroska", Tracks: []mediaTrackMetadata{
			{Number: 1, Type: 1, CodecID: "V_MPEG4/ISO/AVC"},
			{Number: 2, Type: 2, CodecID: "A_AAC", Language: "fra"},
			{Number: 3, Type: 17, CodecID: "S_TEXT/UTF8", Language: "fra", Forced: true, ForcedKnown: true},
		}},
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}

	// Simulate a process restart after extraction was durably saved but before
	// the decision engine had started.
	restarted := newInspectionStore(dataDir)
	if err := restarted.load(); err != nil {
		t.Fatal(err)
	}
	saved, ok := restarted.get(record.Hash)
	if !ok || saved.Status != "metadata_extracted" || len(saved.Metadata.Tracks) != 3 {
		t.Fatalf("reloaded extraction = %+v, found=%v", saved, ok)
	}
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unexpected API action in observe mode", http.StatusInternalServerError)
	}))
	defer apiServer.Close()
	api, err := newHolyArrsClient(apiServer.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	event := pluginEvent{Event: "download.grab", ID: record.EventID}
	if err := handlePluginEvent(context.Background(), event, api, nil, nil, restarted, newTorrentOptionStore(dataDir)); err != nil {
		t.Fatal(err)
	}
	decided, ok := restarted.get(record.Hash)
	if !ok || decided.Status != "metadata_ready" || decided.Decision != decisionPass || decided.ActionState != "not_required" {
		t.Fatalf("resumed decision = %+v, found=%v", decided, ok)
	}
}
