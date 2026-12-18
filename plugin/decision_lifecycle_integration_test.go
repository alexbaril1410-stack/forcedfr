package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestDecisionActionLifecycleAcrossPersistedStore(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")

	tests := []struct {
		name       string
		decision   decisionStatus
		action     string
		wantAction string
		wantRemove int
		wantPause  int
	}{
		{name: "PASS", decision: decisionPass, action: "not_required", wantAction: "not_required"},
		{name: "REJECT", decision: decisionReject, action: "pending", wantAction: "applied", wantRemove: 1},
		{name: "REVIEW", decision: decisionReview, action: "review_pause_pending", wantAction: "paused_for_review", wantPause: 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			removeCalls, pauseCalls := 0, 0
			paused := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/downloads/view":
					state := "downloading"
					if paused {
						state = "paused"
					}
					_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: state}}})
				case "/api/v1/downloads/42/remove":
					removeCalls++
					if r.Method != http.MethodPost {
						t.Errorf("remove method = %s, want POST", r.Method)
					}
					var body rejectDownloadRequest
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode remove body: %v", err)
					}
					if !body.DeleteFiles || !body.TurnDown || !body.SearchAgain {
						t.Errorf("remove body = %+v", body)
					}
					w.WriteHeader(http.StatusNoContent)
				case "/api/v1/downloads/42/pause":
					pauseCalls++
					paused = true
					w.WriteHeader(http.StatusNoContent)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			api, err := newHolyArrsClient(server.URL, "test-token")
			if err != nil {
				t.Fatal(err)
			}
			dataDir := t.TempDir()
			store := newInspectionStore(dataDir)
			record := inspectionRecord{
				EventID: 1, DownloadID: 42, TitleID: 7, Hash: "0123456789abcdef",
				Status: "metadata_ready", Decision: test.decision, ActionState: test.action,
			}
			if err := store.put(record); err != nil {
				t.Fatal(err)
			}

			if err := applyPendingDecisionAction(context.Background(), api, store, record); err != nil {
				t.Fatal(err)
			}

			// Simulate a process restart: reload the durable inspection checkpoint.
			reloaded := newInspectionStore(dataDir)
			if err := reloaded.load(); err != nil {
				t.Fatal(err)
			}
			saved, ok := reloaded.get(inspectionStorageKey(record))
			if !ok {
				t.Fatal("inspection was not persisted")
			}
			if saved.ActionState != test.wantAction {
				t.Fatalf("persisted action state = %q, want %q", saved.ActionState, test.wantAction)
			}

			// A repeated reconciliation must not replay a completed remote action.
			if err := applyPendingDecisionAction(context.Background(), api, reloaded, saved); err != nil {
				t.Fatal(err)
			}
			if removeCalls != test.wantRemove || pauseCalls != test.wantPause {
				t.Fatalf("remote calls remove=%d pause=%d, want %d/%d", removeCalls, pauseCalls, test.wantRemove, test.wantPause)
			}

		})
	}
}

func TestDecisionActionLifecycleObserveModeNeverCallsRemoteActions(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	actionCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/downloads/view" {
			actionCalls++
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	api, err := newHolyArrsClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	store := newInspectionStore(t.TempDir())
	for _, record := range []inspectionRecord{
		{EventID: 1, DownloadID: 42, Hash: "reject", Status: "metadata_ready", Decision: decisionReject, ActionState: "pending"},
		{EventID: 2, DownloadID: 43, Hash: "review", Status: "review_required", Decision: decisionReview, ActionState: "review_pause_pending"},
	} {
		if err := store.put(record); err != nil {
			t.Fatal(err)
		}
		if err := applyPendingDecisionAction(context.Background(), api, store, record); err != nil {
			t.Fatal(err)
		}
	}
	if actionCalls != 0 {
		t.Fatalf("observe mode made %d remote action calls", actionCalls)
	}
}

func TestRejectDownloadRetryAfterRemoteSuccessIsIdempotent(t *testing.T) {
	active := true
	removeCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if !active {
				state = "removed"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{
				Downloads: []holyArrsDownload{{ID: 42, Active: active, State: state}},
			})
		case "/api/v1/downloads/42/remove":
			removeCalls++
			active = false // HolyArrs accepted the first request before our local checkpoint.
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	api, err := newHolyArrsClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}

	// First call succeeds remotely. Simulate a crash before ActionState is saved
	// by invoking the same pending action again after the remote row disappears.
	if err := api.rejectDownload(context.Background(), 42); err != nil {
		t.Fatal(err)
	}
	if err := api.rejectDownload(context.Background(), 42); err != nil {
		t.Fatal(err)
	}
	if removeCalls != 1 {
		t.Fatalf("remote remove calls = %d, want exactly 1 after retry", removeCalls)
	}
}


func TestReviewPauseLostResponseDoesNotClaimManualResumeOwnership(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")

	paused := false
	pauseCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if paused {
				state = "paused"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{
				Downloads: []holyArrsDownload{{ID: 42, Active: true, State: state}},
			})
		case "/api/v1/downloads/42/pause":
			pauseCalls++
			paused = true // HolyArrs applies the pause, but the response is lost.
			hijacker, ok := w.(http.Hijacker)
			if !ok {
				t.Error("test server does not support connection hijacking")
				return
			}
			conn, _, err := hijacker.Hijack()
			if err != nil {
				t.Errorf("hijack response connection: %v", err)
				return
			}
			_ = conn.Close()
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	api, err := newHolyArrsClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	store := newInspectionStore(t.TempDir())
	record := inspectionRecord{
		EventID: 1, DownloadID: 42, Hash: "review-pause-ambiguous",
		Status: "review_required", Decision: decisionReview,
		ActionState: "review_pause_pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}

	if err := applyPendingDecisionAction(context.Background(), api, store, record); err == nil {
		t.Fatal("expected the lost pause response to be reported as an error")
	}
	if saved, ok := store.get(record.Hash); !ok || saved.ActionState != "review_pause_pending" {
		t.Fatalf("after ambiguous response, saved action = %+v, exists=%v; want pending", saved, ok)
	}

	// Retry observes the remote paused state. Since ownership cannot be proven,
	// the plugin must not advertise this as a pause it can manually resume.
	reloaded := newInspectionStore(store.dataDir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	saved, ok := reloaded.get(inspectionStorageKey(record))
	if !ok {
		t.Fatal("review record disappeared after reload")
	}
	if err := applyPendingDecisionAction(context.Background(), api, reloaded, saved); err != nil {
		t.Fatal(err)
	}
	saved, ok = reloaded.get(inspectionStorageKey(record))
	if !ok {
		t.Fatal("review record disappeared after retry")
	}
	if saved.ActionState != "already_paused" {
		t.Fatalf("action state = %q, want already_paused", saved.ActionState)
	}
	if pauseCalls != 1 {
		t.Fatalf("pause endpoint calls = %d, want exactly 1", pauseCalls)
	}
}


func TestGrabRecoveryAppliesPersistedMetadataReadyDecisionAfterRestart(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")

	active := true
	removeCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if !active {
				state = "removed"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{
				Downloads: []holyArrsDownload{{ID: 42, Active: active, State: state}},
			})
		case "/api/v1/downloads/42/remove":
			removeCalls++
			active = false
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	api, err := newHolyArrsClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	store := newInspectionStore(dataDir)
	record := inspectionRecord{
		EventID: 77, DownloadID: 42, TitleID: 7, Key: holyArrsDownloadKey(42),
		Status: "metadata_ready", Decision: decisionReject, ActionState: "pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}

	// Simulate a process restart after metadata_ready was durably written,
	// but before the corresponding HolyArrs action was applied.
	reloaded := newInspectionStore(dataDir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	persisted, ok := reloaded.get(inspectionStorageKey(record))
	if !ok || persisted.Status != "metadata_ready" || persisted.ActionState != "pending" {
		t.Fatalf("reloaded inspection = %+v, exists=%v; want metadata_ready/pending", persisted, ok)
	}

	ev := pluginEvent{Event: "download.grab", ID: record.EventID, Payload: json.RawMessage(`{"movie":{"id":7},"data":{"download_id":42}}`)}
	if err := handleHolyArrsGrab(context.Background(), ev, api, nil, reloaded, newPieceOrderStore(dataDir)); err != nil {
		t.Fatalf("recover saved decision from grab event: %v", err)
	}
	applied, ok := reloaded.get(inspectionStorageKey(record))
	if !ok || applied.ActionState != "applied" {
		t.Fatalf("recovered action state = %+v, exists=%v; want applied", applied, ok)
	}
	if removeCalls != 1 {
		t.Fatalf("HolyArrs remove calls = %d, want 1", removeCalls)
	}

	// Replaying the same grab after another restart must not repeat the action.
	restartedAgain := newInspectionStore(dataDir)
	if err := restartedAgain.load(); err != nil {
		t.Fatal(err)
	}
	if err := handleHolyArrsGrab(context.Background(), ev, api, nil, restartedAgain, newPieceOrderStore(dataDir)); err != nil {
		t.Fatalf("replay completed grab after second restart: %v", err)
	}
	if removeCalls != 1 {
		t.Fatalf("HolyArrs remove calls after replay = %d, want still 1", removeCalls)
	}
}


func TestRejectActionRecoveryWhenLocalCheckpointWriteFailsAfterRemoteSuccess(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")

	active := true
	removeCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if !active {
				state = "removed"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{
				Downloads: []holyArrsDownload{{ID: 42, Active: active, State: state}},
			})
		case "/api/v1/downloads/42/remove":
			removeCalls++
			active = false // Remote success precedes the failed local checkpoint.
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	api, err := newHolyArrsClient(server.URL, "test-token")
	if err != nil {
		t.Fatal(err)
	}
	dataDir := t.TempDir()
	store := newInspectionStore(dataDir)
	record := inspectionRecord{
		EventID: 88, DownloadID: 42, Hash: "reject-local-checkpoint-failure",
		Status: "metadata_ready", Decision: decisionReject, ActionState: "pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}

	blockedPath := filepath.Join(dataDir, "not-a-directory")
	if err := os.WriteFile(blockedPath, []byte("block directory creation"), 0o600); err != nil {
		t.Fatal(err)
	}
	store.dataDir = blockedPath
	if err := applyPendingDecisionAction(context.Background(), api, store, record); err == nil {
		t.Fatal("expected local action checkpoint persistence to fail")
	}
	if removeCalls != 1 {
		t.Fatalf("remote remove calls = %d, want 1", removeCalls)
	}

	// Restore storage and reload the still-pending record as after a restart.
	store.dataDir = dataDir
	reloaded := newInspectionStore(dataDir)
	if err := reloaded.load(); err != nil {
		t.Fatal(err)
	}
	persisted, ok := reloaded.get(inspectionStorageKey(record))
	if !ok || persisted.ActionState != "pending" {
		t.Fatalf("reloaded action = %+v, exists=%v; want pending", persisted, ok)
	}
	if err := applyPendingDecisionAction(context.Background(), api, reloaded, persisted); err != nil {
		t.Fatalf("retry after remote success: %v", err)
	}
	persisted, ok = reloaded.get(inspectionStorageKey(record))
	if !ok || persisted.ActionState != "applied" {
		t.Fatalf("recovered action = %+v, exists=%v; want applied", persisted, ok)
	}
	if removeCalls != 1 {
		t.Fatalf("remote remove calls after recovery = %d, want exactly 1", removeCalls)
	}
}
