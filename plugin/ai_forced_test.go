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

func TestGroqBraveAssessmentIsFocusedOnForcedSubtitles(t *testing.T) {
	var braveQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search":
			braveQuery = r.URL.Query().Get("q")
			_ = json.NewEncoder(w).Encode(map[string]any{"web": map[string]any{"results": []any{map[string]string{"title":"Edition details", "url":"https://www.blu-ray.com/example", "description":"French forced subtitles"}}}})
		case "/chat/completions":
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil { t.Fatal(err) }
			messages := payload["messages"].([]any)
			prompt := messages[1].(map[string]any)["content"].(string)
			if strings.Contains(strings.ToLower(prompt), "expected_audio_languages") || strings.Contains(strings.ToLower(prompt), "audio language") { t.Errorf("AI prompt still contains audio criteria: %s", prompt) }
			content, _ := json.Marshal(map[string]any{"conclusion":"normal","confidence":0.94,"reason":"Cette édition ne comporte normalement pas de sous-titres forcés."})
			_ = json.NewEncoder(w).Encode(map[string]any{"choices":[]any{map[string]any{"message":map[string]string{"content":string(content)}}}})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w,r)
		}
	}))
	defer server.Close()
	client := &groqBraveClient{groqAPIKey:"groq-secret",groqModel:"test-model",braveAPIKey:"brave-secret",braveResults:5,groqURL:server.URL+"/chat/completions",braveURL:server.URL+"/search",http:server.Client(),requestMu:&sync.Mutex{}}
	year := 2024
	title := holyArrsTitleMetadata{ID:7,Name:"Example Film",Kind:"movie",Year:&year}
	metadata := mediaMetadata{Container:"matroska",Tracks:[]mediaTrackMetadata{{Type:1},{Type:2,Language:"eng"},{Type:17,Language:"fra",ForcedKnown:true,Forced:false}}}
	policy := decisionPolicy{RequiredForcedSubtitleLanguages:[]string{"fr"}}
	got, err := client.assess(context.Background(),title,"Example.Film.2024.1080p",metadata,policy,[]string{"Sous-titres forcés français absents."})
	if err != nil { t.Fatal(err) }
	if got.Conclusion != anomalyNormal || got.Confidence != 0.94 || got.Model != "test-model" { t.Fatalf("assessment = %+v",got) }
	if len(got.Sources)!=1 || got.Sources[0].URL!="https://www.blu-ray.com/example" { t.Fatalf("sources = %+v",got.Sources) }
	if !strings.Contains(strings.ToLower(braveQuery),"forced") { t.Fatalf("Brave query = %q",braveQuery) }
}

func TestApplyAnomalyAssessment(t *testing.T) {
	tests := []struct{name string; assessment forcedNeedAssessment; want decisionStatus}{
		{"normal edition",forcedNeedAssessment{Conclusion:anomalyNormal,Confidence:0.95,Reason:"Écart normal."},decisionPass},
		{"confirmed anomaly",forcedNeedAssessment{Conclusion:anomalyAbnormal,Confidence:0.95,Reason:"Sous-titres attendus absents."},decisionReject},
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

func TestBuildAnomalyInputContainsNoAudioTracksOrCriteria(t *testing.T) {
	title:=holyArrsTitleMetadata{Name:"Titre"}
	metadata:=mediaMetadata{Tracks:[]mediaTrackMetadata{{Type:2,Language:"jpn"},{Type:17,Language:"deu",ForcedKnown:true,Forced:false}}}
	policy:=decisionPolicy{RequiredForcedSubtitleLanguages:[]string{"de"}}
	got:=buildAnomalyAssessmentInput(title,"Release",metadata,policy,[]string{"missing"})
	if len(got.Tracks)!=1 || got.Tracks[0].Type!="subtitle" { t.Fatalf("AI tracks should contain only subtitles, got %+v",got.Tracks) }
	if len(got.ExpectedForcedSubtitleLanguages)!=1 || got.ExpectedForcedSubtitleLanguages[0]!="de" { t.Fatalf("subtitle criteria missing: %+v",got) }
	encoded, _ := json.Marshal(got)
	if strings.Contains(strings.ToLower(string(encoded)),"audio") { t.Fatalf("AI payload still contains audio information: %s",encoded) }
}
