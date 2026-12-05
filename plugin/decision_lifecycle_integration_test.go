package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/downloads/view":
					_ = json.NewEncoder(w).Encode(holyArrsDownloadsResponse{Downloads: []holyArrsDownload{{ID: 42, Active: true, State: "downloading"}}})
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
			saved, ok := reloaded.get(record.Hash)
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
