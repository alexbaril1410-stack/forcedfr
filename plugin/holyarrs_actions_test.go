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
