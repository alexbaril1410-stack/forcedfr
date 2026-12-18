package main

import (
	"reflect"
	"testing"
)

func TestParseLanguageListNormalizesAndDeduplicates(t *testing.T) {
	got := parseLanguageList("fra, fr-FR; ENG\nund,invalid_tag")
	want := []string{"en", "fr"}
	if !reflect.DeepEqual(got, want) { t.Fatalf("languages = %#v, want %#v", got, want) }
}

func TestEvaluateMediaPassesWhenExpectedForcedSubtitlesExist(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}, {Type:2, Language:"eng"}, {Type:17, LanguageIETF:"fr-FR", Forced:true, ForcedKnown:true}}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionPass { t.Fatalf("decision = %+v, want PASS", got) }
}

func TestEvaluateMediaIgnoresAudioTracks(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}, {Type:2, Language:"eng"}, {Type:17, Language:"fra", Forced:true, ForcedKnown:true}}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionPass { t.Fatalf("audio metadata affected subtitle decision: %+v", got) }
}

func TestEvaluateMediaRejectsExplicitlyMissingForcedSubtitle(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}, {Type:17, Language:"eng", Forced:false, ForcedKnown:true}}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionReject { t.Fatalf("decision = %+v, want REJECT", got) }
}

func TestEvaluateMediaReviewsUnknownForcedFlag(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}, {Type:17, Language:"fra", ForcedKnown:false}}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionReview { t.Fatalf("decision = %+v, want REVIEW", got) }
}

func TestEvaluateMediaReviewsUnknownSubtitleLanguage(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}, {Type:17, Language:"und", Forced:false, ForcedKnown:true}}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionReview { t.Fatalf("decision = %+v, want REVIEW", got) }
}

func TestEvaluateMediaReviewsWhenNoSubtitlePolicyConfigured(t *testing.T) {
	got := evaluateMedia(mediaMetadata{Tracks: []mediaTrackMetadata{{Type:1}}}, decisionPolicy{})
	if got.Status != decisionReview { t.Fatalf("decision = %+v, want REVIEW", got) }
}

func TestDecisionModeDefaultsToObserve(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "")
	if got := decisionModeFromEnvironment(); got != "observe" { t.Fatalf("mode = %q, want observe", got) }
}

func TestDecisionModeEnforceIsCaseInsensitive(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "EnFoRcE")
	if got := decisionModeFromEnvironment(); got != "enforce" { t.Fatalf("mode = %q, want enforce", got) }
}
