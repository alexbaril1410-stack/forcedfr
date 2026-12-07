package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestOpenAIForcedNeedUsesResponsesAPIWithoutStoringResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" || r.Method != http.MethodPost {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer secret-key" {
			t.Errorf("authorization header = %q", r.Header.Get("Authorization"))
		}
		var body openAIResponseRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.Store || body.Model != "test-model" || !strings.Contains(body.Input, "original_language") {
			t.Errorf("request body = %+v", body)
		}
		_, _ = w.Write([]byte(`{"status":"completed","output_text":"{\"need\":\"yes\",\"confidence\":0.93,\"reason\":\"Le récit semble multilingue.\"}"}`))
	}))
	defer server.Close()
	client := &openAIForcedNeedClient{apiKey: "secret-key", model: "test-model", baseURL: server.URL + "/v1", http: server.Client()}
	title := holyArrsTitleMetadata{ID: 1, Name: "Example", Kind: "movie", OriginalLanguage: stringPointer("en"), Overview: stringPointer("A multilingual story")}
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type: 2, Language: "eng"}}}
	got, err := client.assess(context.Background(), title, metadata, "fra")
	if err != nil {
		t.Fatal(err)
	}
	if got.Need != forcedNeedYes || got.Confidence != 0.93 || got.Model != "test-model" {
		t.Fatalf("assessment = %+v", got)
	}
}

func TestOpenAIForcedNeedRejectsInvalidModelOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"completed","output_text":"{\"need\":\"maybe\",\"confidence\":0.8,\"reason\":\"not sure\"}"}`))
	}))
	defer server.Close()
	client := &openAIForcedNeedClient{apiKey: "key", model: "test", baseURL: server.URL, http: server.Client()}
	_, err := client.assess(context.Background(), holyArrsTitleMetadata{Name: "Example"}, mediaMetadata{Tracks: []mediaTrackMetadata{{Type: 1}}}, "fra")
	if err == nil {
		t.Fatal("invalid model output unexpectedly accepted")
	}
}

func TestApplyForcedNeedAssessmentRejectsMissingExpectedForcedTrack(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 2, Language: "eng"},
		{Type: 17, Language: "fra", ForcedKnown: true, Forced: false},
	}}
	got := applyForcedNeedAssessment(decisionResult{Status: decisionPass}, metadata, "fra", forcedNeedAssessment{
		Need: forcedNeedYes, Confidence: 0.95, Reason: "Dialogue multilingue.",
	}, 0.8)
	if got.Status != decisionReject {
		t.Fatalf("decision = %+v, want REJECT", got)
	}
}

func TestApplyForcedNeedAssessmentReviewsLowConfidence(t *testing.T) {
	got := applyForcedNeedAssessment(decisionResult{Status: decisionPass}, mediaMetadata{}, "fra", forcedNeedAssessment{
		Need: forcedNeedYes, Confidence: 0.62, Reason: "Possible.",
	}, 0.8)
	if got.Status != decisionReview {
		t.Fatalf("decision = %+v, want REVIEW", got)
	}
}

func TestApplyForcedNeedAssessmentPassesWhenExpectedTrackExists(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 17, LanguageIETF: "fr-FR", ForcedKnown: true, Forced: true},
	}}
	got := applyForcedNeedAssessment(decisionResult{Status: decisionPass}, metadata, "fra", forcedNeedAssessment{
		Need: forcedNeedYes, Confidence: 0.9, Reason: "Dialogue secondaire.",
	}, 0.8)
	if got.Status != decisionPass {
		t.Fatalf("decision = %+v, want PASS", got)
	}
}

func stringPointer(value string) *string { return &value }


func TestApplyForcedNeedAssessmentCanDecideWithoutManualLanguagePolicy(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type: 1}, {Type: 2, Language: "eng"}}}
	base := evaluateMedia(metadata, decisionPolicy{})
	got := applyForcedNeedAssessment(base, metadata, "fra", forcedNeedAssessment{
		Need: forcedNeedNo, Confidence: 0.94, Reason: "Aucun indice de dialogue étranger.",
	}, 0.8)
	if got.Status != decisionPass {
		t.Fatalf("decision = %+v, want PASS", got)
	}
}

func TestApplyForcedNeedAssessmentRejectsWithoutManualPolicyWhenAIIsConfident(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type: 1}, {Type: 2, Language: "eng"}}}
	base := evaluateMedia(metadata, decisionPolicy{})
	got := applyForcedNeedAssessment(base, metadata, "fra", forcedNeedAssessment{
		Need: forcedNeedYes, Confidence: 0.96, Reason: "Le film contient des dialogues étrangers.",
	}, 0.8)
	if got.Status != decisionReject {
		t.Fatalf("decision = %+v, want REJECT", got)
	}
}

func TestOpenAIForcedNeedTruncatesReasonAtUTF8RuneBoundary(t *testing.T) {
	reason := strings.Repeat("é", 1001)
	outputText, err := json.Marshal(map[string]any{
		"need": "uncertain", "confidence": 0.5, "reason": reason,
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err := json.Marshal(map[string]string{
		"status": "completed", "output_text": string(outputText),
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(response)
	}))
	defer server.Close()
	client := &openAIForcedNeedClient{apiKey: "key", model: "test", baseURL: server.URL, http: server.Client()}
	got, err := client.assess(context.Background(), holyArrsTitleMetadata{Name: "Example"}, mediaMetadata{}, "fra")
	if err != nil {
		t.Fatal(err)
	}
	if !utf8.ValidString(got.Reason) {
		t.Fatal("reason is not valid UTF-8")
	}
	if utf8.RuneCountInString(got.Reason) != 1000 {
		t.Fatalf("reason rune count = %d, want 1000", utf8.RuneCountInString(got.Reason))
	}
}
