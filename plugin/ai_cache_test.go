package main

import (
	"testing"
	"time"
)

func TestAIAssessmentCachePersistsAndChecksModelAndTTL(t *testing.T) {
	dir := t.TempDir()
	store := newInspectionStore(dir)
	if err := store.load(); err != nil { t.Fatal(err) }
	now := time.Now().UTC()
	assessment := forcedNeedAssessment{
		Conclusion: anomalyNormal, Confidence: 0.93, Reason: "Cette édition ne propose pas cette piste.",
		Model: "openai/gpt-oss-120b", Sources: []aiSource{{Title:"Edition",URL:"https://example.com/edition"}},
	}
	if err := store.putAIAssessment("cache-key", assessment, now); err != nil { t.Fatal(err) }

	reloaded := newInspectionStore(dir)
	if err := reloaded.load(); err != nil { t.Fatal(err) }
	got, ok := reloaded.getAIAssessment("cache-key", assessment.Model, now.Add(time.Hour))
	if !ok || got.Conclusion != anomalyNormal || len(got.Sources) != 1 {
		t.Fatalf("cached assessment = %+v, hit=%v", got, ok)
	}
	if _, ok := reloaded.getAIAssessment("cache-key", "another-model", now); ok {
		t.Fatal("cache entry was reused with a different model")
	}
	if _, ok := reloaded.getAIAssessment("cache-key", assessment.Model, now.Add(aiAssessmentCacheTTL+time.Second)); ok {
		t.Fatal("expired cache entry was reused")
	}
}

func TestAIAssessmentCacheKeyIncludesLanguagePolicyAndRelease(t *testing.T) {
	title := holyArrsTitleMetadata{ID:42, Name:"Example", Kind:"movie"}
	metadata := mediaMetadata{Container:"matroska", Tracks:[]mediaTrackMetadata{{Type:17,Language:"eng",ForcedKnown:true,Forced:false}}}
	policy := decisionPolicy{RequiredForcedSubtitleLanguages:[]string{"en"}}
	first, err := anomalyAssessmentCacheKey(title,"Example.1080p",metadata,policy,[]string{"missing de"},defaultGroqModel)
	if err != nil { t.Fatal(err) }
	otherPolicy := decisionPolicy{RequiredForcedSubtitleLanguages:[]string{"de"}}
	second, err := anomalyAssessmentCacheKey(title,"Example.1080p",metadata,otherPolicy,[]string{"missing de"},defaultGroqModel)
	if err != nil { t.Fatal(err) }
	otherRelease, err := anomalyAssessmentCacheKey(title,"Example.2160p",metadata,policy,[]string{"missing de"},defaultGroqModel)
	if err != nil { t.Fatal(err) }
	if first == second || first == otherRelease {
		t.Fatal("cache key did not include selected language policy and release identity")
	}
}
