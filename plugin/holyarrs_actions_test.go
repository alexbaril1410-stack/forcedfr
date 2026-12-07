package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRejectDownloadRequestsTurnDownDeleteAndSearchAgain(t *testing.T) {
	actionCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer holy-token" {
			t.Errorf("authorization header = %q", r.Header.Get("Authorization"))
		}
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true}}})
		case "/api/v1/downloads/42/remove":
			actionCalls++
			if r.Method != http.MethodPost {
				t.Errorf("method = %s, want POST", r.Method)
			}
			var body rejectDownloadRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if !body.DeleteFiles || !body.TurnDown || !body.SearchAgain {
				t.Errorf("rejection request = %+v", body)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.rejectDownload(context.Background(), 42); err != nil {
		t.Fatal(err)
	}
	if actionCalls != 1 {
		t.Fatalf("actionCalls = %d, want 1", actionCalls)
	}
}

func TestRejectDownloadDoesNotRepeatWhenDownloadIsNoLongerActive(t *testing.T) {
	actionCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/downloads/view" {
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: false}}})
			return
		}
		if r.URL.Path == "/api/v1/downloads/42/remove" {
			actionCalls++
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.rejectDownload(context.Background(), 42); err != nil {
		t.Fatal(err)
	}
	if actionCalls != 0 {
		t.Fatalf("remove action called %d times for inactive download", actionCalls)
	}
}


func TestPendingRejectActionIsAppliedOnlyOnce(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")
	actionCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true}}})
		case "/api/v1/downloads/42/remove":
			actionCalls++
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	store := newInspectionStore(t.TempDir())
	record := inspectionRecord{
		EventID: 8, DownloadID: 42, Hash: "abcdef",
		Status: "metadata_ready", Decision: decisionReject, ActionState: "pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	if err := applyPendingDecisionAction(context.Background(), client, store, record); err != nil {
		t.Fatal(err)
	}
	saved, ok := store.get("abcdef")
	if !ok || saved.ActionState != "applied" {
		t.Fatalf("saved record = %+v, found=%v", saved, ok)
	}
	if err := applyPendingDecisionAction(context.Background(), client, store, saved); err != nil {
		t.Fatal(err)
	}
	if actionCalls != 1 {
		t.Fatalf("remove action called %d times, want exactly once", actionCalls)
	}
}


func TestPauseDownloadPausesActiveCandidateForReview(t *testing.T) {
	pauseCalls := 0
	paused := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if paused {
				state = "paused"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: state}}})
		case "/api/v1/downloads/42/pause":
			pauseCalls++
			if r.Method != http.MethodPost {
				t.Errorf("method = %s, want POST", r.Method)
			}
			paused = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	state, err := client.pauseDownload(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if state != "paused_for_review" || pauseCalls != 1 {
		t.Fatalf("state=%q pauseCalls=%d", state, pauseCalls)
	}
}

func TestPauseDownloadDoesNotChangeAlreadyPausedDownload(t *testing.T) {
	pauseCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/downloads/view" {
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: "paused"}}})
			return
		}
		if r.URL.Path == "/api/v1/downloads/42/pause" {
			pauseCalls++
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	state, err := client.pauseDownload(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if state != "already_paused" || pauseCalls != 0 {
		t.Fatalf("state=%q pauseCalls=%d", state, pauseCalls)
	}
}

func TestPauseDownloadLeavesInactiveDownloadAlone(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: false, State: "completed"}}})
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	state, err := client.pauseDownload(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if state != "not_active" {
		t.Fatalf("state = %q, want not_active", state)
	}
}


func TestPendingReviewActionPausesAndPersistsOnlyOnce(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "enforce")
	pauseCalls := 0
	paused := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			state := "downloading"
			if paused {
				state = "paused"
			}
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: state}}})
		case "/api/v1/downloads/42/pause":
			pauseCalls++
			paused = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	store := newInspectionStore(t.TempDir())
	record := inspectionRecord{
		EventID: 9, DownloadID: 42, Hash: "reviewhash",
		Status: "metadata_ready", Decision: decisionReview, ActionState: "review_pause_pending",
	}
	if err := store.put(record); err != nil {
		t.Fatal(err)
	}
	if err := applyPendingDecisionAction(context.Background(), client, store, record); err != nil {
		t.Fatal(err)
	}
	saved, ok := store.get("reviewhash")
	if !ok || saved.ActionState != "paused_for_review" {
		t.Fatalf("saved review record = %+v, found=%v", saved, ok)
	}
	if err := applyPendingDecisionAction(context.Background(), client, store, saved); err != nil {
		t.Fatal(err)
	}
	if pauseCalls != 1 {
		t.Fatalf("pause action called %d times, want exactly once", pauseCalls)
	}
}

func TestPendingDecisionActionsRemainInactiveInObserveMode(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "observe")
	actionCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actionCalls++
		http.Error(w, "unexpected action", http.StatusInternalServerError)
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	store := newInspectionStore(t.TempDir())
	reject := inspectionRecord{EventID: 1, DownloadID: 41, Hash: "reject", Status: "metadata_ready", Decision: decisionReject, ActionState: "pending"}
	review := inspectionRecord{EventID: 2, DownloadID: 42, Hash: "review", Status: "metadata_ready", Decision: decisionReview, ActionState: "review_pause_pending"}
	for _, record := range []inspectionRecord{reject, review} {
		if err := store.put(record); err != nil {
			t.Fatal(err)
		}
		if err := applyPendingDecisionAction(context.Background(), client, store, record); err != nil {
			t.Fatal(err)
		}
		saved, ok := store.get(record.Hash)
		if !ok || saved.ActionState != record.ActionState {
			t.Fatalf("observe mode changed action state: %+v", saved)
		}
	}
	if actionCalls != 0 {
		t.Fatalf("observe mode made %d remote action calls", actionCalls)
	}
}

func TestPauseRetryAfterRemoteSuccessDoesNotClaimPluginOwnedPause(t *testing.T) {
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
			paused = true // Simulate HolyArrs pausing before the plugin checkpoints it.
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.pauseDownload(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if first != "paused_for_review" {
		t.Fatalf("first pause state = %q, want paused_for_review", first)
	}

	// After a crash, the plugin cannot prove who paused the download. It must
	// preserve that ambiguity rather than expose the manual-resume action.
	retried, err := client.pauseDownload(context.Background(), 42)
	if err != nil {
		t.Fatal(err)
	}
	if retried != "already_paused" {
		t.Fatalf("retry state = %q, want already_paused", retried)
	}
	if pauseCalls != 1 {
		t.Fatalf("pause calls = %d, want 1", pauseCalls)
	}
}

func TestPauseDownloadDoesNotClaimSuccessWhenStillDownloading(t *testing.T) {
	pauseCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/downloads/view":
			_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: "downloading"}}})
		case "/api/v1/downloads/42/pause":
			pauseCalls++
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "holy-token")
	if err != nil {
		t.Fatal(err)
	}
	state, err := client.pauseDownload(context.Background(), 42)
	if err == nil {
		t.Fatalf("pauseDownload returned state %q without a paused state", state)
	}
	if pauseCalls != 1 {
		t.Fatalf("pause calls = %d, want 1", pauseCalls)
	}
}

