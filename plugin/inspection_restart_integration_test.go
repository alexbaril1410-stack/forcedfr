package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestPersistedMetadataRecoveryRestoresQBittorrentBeforeDecisionAfterRestart(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_AUDIO_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_OPENAI_API_KEY", "")

	const hash = "0123456789abcdef0123456789abcdef01234567"
	var firstLast atomic.Bool
	var toggleRequests atomic.Int32
	firstLast.Store(true)

	qbit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: false, FirstLastPiecePriority: firstLast.Load(),
			}})
		case "/api/v2/torrents/toggleFirstLastPiecePrio":
			toggleRequests.Add(1)
			firstLast.Store(!firstLast.Load())
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer qbit.Close()

	holyArrs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no remote action is expected in observe mode", http.StatusInternalServerError)
	}))
	defer holyArrs.Close()

	dir := t.TempDir()
	originalMetadata := mediaMetadata{
		Container: "matroska",
		Tracks: []mediaTrackMetadata{
			{Number: 1, Type: 1, CodecID: "V_MPEG4/ISO/AVC"},
			{Number: 2, Type: 2, CodecID: "A_AAC", Language: "fra"},
			{Number: 3, Type: 17, CodecID: "S_TEXT/UTF8", Language: "fra", Forced: true, ForcedKnown: true},
		},
	}
	inspections := newInspectionStore(dir)
	record := inspectionRecord{
		EventID: 901, DownloadID: 42, TitleID: 123, Hash: hash,
		Status: "metadata_extracted", Metadata: originalMetadata,
	}
	if err := inspections.put(record); err != nil {
		t.Fatal(err)
	}
	optionStore := newTorrentOptionStore(dir)
	if err := optionStore.put(torrentOptionSnapshot{
		Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false,
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash after metadata extraction was persisted but before
	// qBittorrent settings were restored and before the decision was written.
	restartedInspections := newInspectionStore(dir)
	if err := restartedInspections.load(); err != nil {
		t.Fatal(err)
	}
	restartedOptions := newTorrentOptionStore(dir)
	if err := restartedOptions.load(); err != nil {
		t.Fatal(err)
	}
	api, err := newHolyArrsClient(holyArrs.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	qb, err := newQBittorrentClient(qbit.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}

	event := pluginEvent{Event: "download.grab", ID: record.EventID}
	if err := handlePluginEvent(context.Background(), event, api, qb, nil, restartedInspections, restartedOptions); err != nil {
		t.Fatalf("recover persisted metadata after restart: %v", err)
	}

	got, ok := restartedInspections.get(hash)
	if !ok {
		t.Fatal("inspection record disappeared during recovery")
	}
	if got.Status != "metadata_ready" || got.Decision != decisionPass || got.ActionState != "not_required" {
		t.Fatalf("recovered decision = %+v", got)
	}
	if got.Metadata.Container != originalMetadata.Container || len(got.Metadata.Tracks) != len(originalMetadata.Tracks) {
		t.Fatalf("persisted metadata changed during recovery: %+v", got.Metadata)
	}
	if firstLast.Load() {
		t.Fatal("qBittorrent first/last-piece priority was not restored")
	}
	if toggleRequests.Load() != 1 {
		t.Fatalf("qBittorrent toggle count = %d, want exactly one restoration toggle", toggleRequests.Load())
	}
	if _, ok := restartedOptions.get(hash); ok {
		t.Fatal("qBittorrent snapshot should be removed after successful restoration")
	}
}


func TestPersistedMetadataRecoveryAfterLostRestoreResponseAcrossRestart(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_AUDIO_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES", "fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_OPENAI_API_KEY", "")

	const hash = "abcdef0123456789abcdef0123456789abcdef01"
	var firstLast atomic.Bool
	var toggleRequests atomic.Int32
	firstLast.Store(true)

	qbit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{
				Hash: hash, SequentialDownload: false, FirstLastPiecePriority: firstLast.Load(),
			}})
		case "/api/v2/torrents/toggleFirstLastPiecePrio":
			call := toggleRequests.Add(1)
			firstLast.Store(!firstLast.Load())
			if call == 1 {
				// qBittorrent applies restoration, but the HTTP response is lost.
				http.Error(w, "response lost after applying restore", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer qbit.Close()

	holy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "observe mode must not issue a remote decision action", http.StatusInternalServerError)
	}))
	defer holy.Close()

	dir := t.TempDir()
	metadata := mediaMetadata{Container: "matroska", Tracks: []mediaTrackMetadata{
		{Number: 1, Type: 1, CodecID: "V_MPEG4/ISO/AVC"},
		{Number: 2, Type: 2, CodecID: "A_AAC", Language: "fra"},
		{Number: 3, Type: 17, CodecID: "S_TEXT/UTF8", Language: "fra", Forced: true, ForcedKnown: true},
	}}
	store := newInspectionStore(dir)
	record := inspectionRecord{
		EventID: 902, DownloadID: 42, TitleID: 123, Hash: hash,
		Status: "metadata_extracted", Metadata: metadata,
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	options := newTorrentOptionStore(dir)
	if err := options.put(torrentOptionSnapshot{
		Hash: hash, SequentialDownload: false, FirstLastPiecePriority: false,
	}); err != nil {
		t.Fatal(err)
	}

	api, err := newHolyArrsClient(holy.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	qb, err := newQBittorrentClient(qbit.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	event := pluginEvent{Event: "download.grab", ID: record.EventID}
	if err := handlePluginEvent(context.Background(), event, api, qb, nil, store, options); err == nil {
		t.Fatal("expected the lost qBittorrent restore response to leave recovery pending")
	}
	if !firstLast.Load() {
		// The first request toggled true to false; false is the original value.
		t.Fatal("test server did not apply the restoration before dropping its response")
	}
	if _, ok := options.get(hash); !ok {
		t.Fatal("snapshot was removed despite ambiguous restoration response")
	}
	if saved, ok := store.get(hash); !ok || saved.Status != "metadata_extracted" {
		t.Fatalf("metadata should remain unevaluated until restoration is confirmed: %+v", saved)
	}

	// Recreate all durable stores and clients after the interrupted process.
	restartedStore := newInspectionStore(dir)
	if err := restartedStore.load(); err != nil {
		t.Fatal(err)
	}
	restartedOptions := newTorrentOptionStore(dir)
	if err := restartedOptions.load(); err != nil {
		t.Fatal(err)
	}
	api, err = newHolyArrsClient(holy.URL, "token")
	if err != nil {
		t.Fatal(err)
	}
	qb, err = newQBittorrentClient(qbit.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	if err := handlePluginEvent(context.Background(), event, api, qb, nil, restartedStore, restartedOptions); err != nil {
		t.Fatalf("resume persisted metadata after restart: %v", err)
	}

	final, ok := restartedStore.get(hash)
	if !ok || final.Status != "metadata_ready" || final.Decision != decisionPass {
		t.Fatalf("recovered decision = %+v, exists=%v; want metadata_ready/PASS", final, ok)
	}
	if firstLast.Load() {
		t.Fatal("qBittorrent first/last-piece priority was not restored")
	}
	if got := toggleRequests.Load(); got != 1 {
		t.Fatalf("toggle requests = %d, want exactly one despite restart", got)
	}
	if _, ok := restartedOptions.get(hash); ok {
		t.Fatal("snapshot remains after confirmed restoration")
	}
}
