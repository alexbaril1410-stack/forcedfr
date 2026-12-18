package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRenderInspectionPageEscapesContentAndSummarizesDecisions(t *testing.T) {
	records := []inspectionRecord{
		{
			EventID: 2, DownloadID: 42, Hash: "hash-review", Status: "review_required",
			TitleContext: holyArrsTitleMetadata{Name: "<script>alert(1)</script>"},
			FileName: "folder/movie.mkv", Decision: decisionReview,
			DecisionReasons: []string{"Indicateur forcé inconnu <img>"},
			ActionState: "paused_for_review", NotificationState: "sent",
			ReadBytes: 12345, CapturedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
			History: []inspectionHistoryEntry{{}},
			AIForcedAssessment: &forcedNeedAssessment{
				Conclusion: anomalyNormal, Confidence: 0.91, Reason: "Absence normale pour cette édition.",
				Sources: []aiSource{{Title: "Source & édition", URL: "https://example.com/edition"}},
			},
		},
		{
			EventID: 1, Hash: "hash-pass", Status: "metadata_ready",
			TitleContext: holyArrsTitleMetadata{Name: "Arrival"},
			Decision: decisionPass, ActionState: "not_required",
			CapturedAt: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC),
		},
	}
	body, err := renderInspectionPage(records)
	if err != nil {
		t.Fatal(err)
	}
	page := string(body)
	if strings.Contains(page, "<script>alert(1)</script>") || strings.Contains(page, "<img>") {
		t.Fatal("untrusted inspection content was not HTML-escaped")
	}
	for _, want := range []string{"&lt;script&gt;", "Forced Detect", "REVIEW", "PASS", "paused_for_review", "Notification : sent", "Inspections : 2", "Analyse Groq : normal (91%)", "Sources Brave Search", "Source &amp; édition", "Valider et reprendre le téléchargement", "/api/v1/downloads/'+id+'/resume"} {
		if !strings.Contains(page, want) {
			t.Errorf("rendered page does not contain %q", want)
		}
	}
	if !strings.Contains(page, "data-download-id=\"42\"") {
		t.Fatal("review paused by Forced Detect should expose an explicit resume action")
	}
	if strings.Count(page, `class="resume"`) != 1 {
		t.Fatal("only the REVIEW paused by Forced Detect should expose a resume action")
	}
	if strings.Contains(page, "folder/movie.mkv") || !strings.Contains(page, "movie.mkv") {
		t.Fatal("page should show only the media filename, not its relative folder")
	}
}


func TestInspectionPageHookUsesHolyArrsPageProtocol(t *testing.T) {
	var answered pluginPageAnswer
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer page-token" {
			t.Errorf("missing plugin bearer token")
		}
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/plugin-hooks/pages":
			var pages []map[string]string
			if err := json.NewDecoder(r.Body).Decode(&pages); err != nil {
				t.Fatal(err)
			}
			if len(pages) != 1 || pages[0]["id"] != "inspections" || pages[0]["file"] != "index.html" {
				t.Errorf("page declaration = %+v", pages)
			}
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/plugin-hooks/pages":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"job-1","op":"file","payload":{"path":"index.html"}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/plugin-hooks/pages":
			if err := json.NewDecoder(r.Body).Decode(&answered); err != nil {
				t.Fatal(err)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected page hook request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := newHolyArrsClient(server.URL, "page-token")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := client.declareInspectionPage(ctx); err != nil {
		t.Fatal(err)
	}
	job, ok, err := client.nextInspectionPageJob(ctx, &http.Client{Timeout: time.Second})
	if err != nil || !ok {
		t.Fatalf("next page job: ok=%v err=%v", ok, err)
	}
	var payload pluginPagePayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil || job.ID != "job-1" || job.Op != "file" || payload.Path != "index.html" {
		t.Fatalf("page job = %+v payload=%+v err=%v", job, payload, err)
	}
	if err := client.answerInspectionPageJob(ctx, &http.Client{Timeout: time.Second}, job.ID, pluginPageFileAnswer{Status: http.StatusOK, Body: []byte("<p>Historique</p>")}); err != nil {
		t.Fatal(err)
	}
	if answered.Job != "job-1" || answered.Data.Status != http.StatusOK || string(answered.Data.Body) != "<p>Historique</p>" {
		t.Fatalf("page answer = %+v", answered)
	}
}
