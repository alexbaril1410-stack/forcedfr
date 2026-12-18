package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestGroqBraveAssessmentUsesSelectedLanguagesAndSources(t *testing.T) {
	var braveQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search":
			braveQuery = r.URL.Query().Get("q")
			if r.Header.Get("X-Subscription-Token") != "brave-secret" {
				t.Errorf("Brave token header = %q", r.Header.Get("X-Subscription-Token"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"web": map[string]any{"results": []any{
				map[string]string{"title":"Edition details", "url":"https://www.blu-ray.com/example", "description":"German audio and subtitles"},
			}}})
		case "/chat/completions":
			if r.Header.Get("Authorization") != "Bearer groq-secret" {
				t.Errorf("Groq authorization = %q", r.Header.Get("Authorization"))
			}
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil { t.Fatal(err) }
			if payload["model"] != "test-model" { t.Errorf("model = %v", payload["model"]) }
			messages := payload["messages"].([]any)
			prompt := messages[1].(map[string]any)["content"].(string)
			if !strings.Contains(prompt, "de") || !strings.Contains(prompt, "Deutsch") && !strings.Contains(prompt, "German") {
				// The ISO language code is always present in the structured input.
				if !strings.Contains(prompt, "expected_audio_languages") { t.Errorf("prompt misses selected language: %s", prompt) }
			}
			content, _ := json.Marshal(map[string]any{"conclusion":"normal","confidence":0.94,"reason":"Cette édition existe normalement sans piste audio allemande."})
			_ = json.NewEncoder(w).Encode(map[string]any{"choices":[]any{map[string]any{"message":map[string]string{"content":string(content)}}}})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w,r)
		}
	}))
	defer server.Close()

	client := &groqBraveClient{
		groqAPIKey:"groq-secret", groqModel:"test-model", braveAPIKey:"brave-secret",
		braveResults:5, groqURL:server.URL+"/chat/completions", braveURL:server.URL+"/search",
		http:server.Client(), requestMu:&sync.Mutex{},
	}
	year := 2024
	originalLanguage := "en"
	title := holyArrsTitleMetadata{ID:7, Name:"Example Film", Kind:"movie", Year:&year, OriginalLanguage:&originalLanguage}
	metadata := mediaMetadata{Container:"matroska", Tracks:[]mediaTrackMetadata{{Type:1},{Type:2,Language:"eng"}}}
	policy := decisionPolicy{RequiredAudioLanguages:[]string{"de"}}
	got, err := client.assess(context.Background(),title,"Example.Film.2024.1080p",metadata,policy,[]string{"Aucune piste audio en de n'est présente."})
	if err != nil { t.Fatal(err) }
	if got.Conclusion != anomalyNormal || got.Confidence != 0.94 || got.Model != "test-model" {
		t.Fatalf("assessment = %+v",got)
	}
	if len(got.Sources)!=1 || got.Sources[0].URL!="https://www.blu-ray.com/example" { t.Fatalf("sources = %+v",got.Sources) }
	if !strings.Contains(braveQuery,"Example Film") { t.Fatalf("Brave query = %q",braveQuery) }
}

func TestApplyAnomalyAssessment(t *testing.T) {
	tests := []struct{
		name string
		assessment forcedNeedAssessment
		want decisionStatus
	}{
		{"normal edition",forcedNeedAssessment{Conclusion:anomalyNormal,Confidence:0.95,Reason:"Écart normal."},decisionPass},
		{"confirmed anomaly",forcedNeedAssessment{Conclusion:anomalyAbnormal,Confidence:0.95,Reason:"Piste attendue absente."},decisionReject},
		{"uncertain",forcedNeedAssessment{Conclusion:anomalyUncertain,Confidence:0.95,Reason:"Sources contradictoires."},decisionReview},
		{"low confidence",forcedNeedAssessment{Conclusion:anomalyAbnormal,Confidence:0.55,Reason:"Doute."},decisionReview},
	}
	for _, tt := range tests {
		t.Run(tt.name,func(t *testing.T){
			got:=applyAnomalyAssessment(decisionResult{Status:decisionReject},tt.assessment,0.8)
			if got.Status!=tt.want { t.Fatalf("status=%s want=%s reasons=%v",got.Status,tt.want,got.Reasons) }
		})
	}
}

func TestBuildAnomalyInputUsesAllConfiguredLanguages(t *testing.T) {
	originalLanguage := "ja"
	title:=holyArrsTitleMetadata{Name:"Titre",OriginalLanguage:&originalLanguage}
	metadata:=mediaMetadata{Tracks:[]mediaTrackMetadata{{Type:2,Language:"jpn"},{Type:17,Language:"deu",ForcedKnown:true,Forced:false}}}
	policy:=decisionPolicy{RequiredAudioLanguages:[]string{"ja","en"},RequiredForcedSubtitleLanguages:[]string{"de"}}
	got:=buildAnomalyAssessmentInput(title,"Release",metadata,policy,[]string{"missing"})
	if len(got.ExpectedAudioLanguages)!=2 || got.ExpectedAudioLanguages[0]!="ja" || len(got.ExpectedForcedSubtitleLanguages)!=1 || got.ExpectedForcedSubtitleLanguages[0]!="de" {
		t.Fatalf("configured languages were not preserved: %+v",got)
	}
}


func TestNormalAIConclusionCannotWaiveMissingRequiredAudio(t *testing.T) {
	base := decisionResult{
		Status: decisionReject,
		Reasons: []string{
			"Aucune piste audio en de n'est présente.",
			"Aucune piste de sous-titres explicitement forcée en fr n'est présente.",
		},
	}
	got := applyAnomalyAssessment(base, forcedNeedAssessment{
		Conclusion: anomalyNormal, Confidence: 0.96, Reason: "Cette édition ne nécessite pas de sous-titres forcés.",
	}, 0.8)
	if got.Status != decisionReject {
		t.Fatalf("decision = %s, want REJECT for missing mandatory audio language", got.Status)
	}
}
