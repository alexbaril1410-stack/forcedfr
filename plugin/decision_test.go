package main

import (
	"reflect"
	"testing"
)

func TestParseLanguageListNormalizesAndDeduplicates(t *testing.T) {
	got := parseLanguageList("fra, fr-FR; ENG\nund,invalid_tag")
	want := []string{"en", "fr"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("languages = %#v, want %#v", got, want)
	}
}

func TestEvaluateMediaPassesWhenAllConfiguredRequirementsExist(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1, Width: 1920, Height: 1080},
		{Type: 2, Language: "eng"},
		{Type: 2, Language: "fra"},
		{Type: 17, LanguageIETF: "fr-FR", Forced: true, ForcedKnown: true},
	}}
	got := evaluateMedia(metadata, decisionPolicy{
		RequiredAudioLanguages: []string{"fr", "en"},
		RequiredForcedSubtitleLanguages: []string{"fra"},
	})
	if got.Status != decisionPass {
		t.Fatalf("decision = %+v, want PASS", got)
	}
}

func TestEvaluateMediaRejectsOnlyExplicitKnownMismatch(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 2, Language: "eng"},
		{Type: 17, Language: "eng", Forced: false, ForcedKnown: true},
	}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionReject {
		t.Fatalf("decision = %+v, want REJECT", got)
	}
}

func TestEvaluateMediaReviewsUnknownForcedFlag(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 17, Language: "fra", ForcedKnown: false},
	}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredForcedSubtitleLanguages: []string{"fra"}})
	if got.Status != decisionReview {
		t.Fatalf("decision = %+v, want REVIEW", got)
	}
}

func TestEvaluateMediaReviewsUnknownLanguageInsteadOfRejecting(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 2, Language: "und"},
	}}
	got := evaluateMedia(metadata, decisionPolicy{RequiredAudioLanguages: []string{"fra"}})
	if got.Status != decisionReview {
		t.Fatalf("decision = %+v, want REVIEW", got)
	}
}

func TestEvaluateMediaReviewsWhenNoPolicyConfigured(t *testing.T) {
	got := evaluateMedia(mediaMetadata{Tracks: []mediaTrackMetadata{{Type: 1}}}, decisionPolicy{})
	if got.Status != decisionReview {
		t.Fatalf("decision = %+v, want REVIEW", got)
	}
}

func TestEvaluateMediaReviewTakesPrecedenceOverKnownMismatch(t *testing.T) {
	metadata := mediaMetadata{Tracks: []mediaTrackMetadata{
		{Type: 1},
		{Type: 2, Language: "eng"},
		{Type: 17, Language: "fra", ForcedKnown: false},
	}}
	got := evaluateMedia(metadata, decisionPolicy{
		RequiredAudioLanguages: []string{"fra"},
		RequiredForcedSubtitleLanguages: []string{"fra"},
	})
	if got.Status != decisionReview {
		t.Fatalf("decision = %+v, want REVIEW because another field is unknown", got)
	}
}


func TestDecisionModeDefaultsToObserve(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "")
	if got := decisionModeFromEnvironment(); got != "observe" {
		t.Fatalf("mode = %q, want observe", got)
	}
}

func TestDecisionModeEnforceIsCaseInsensitive(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE", "EnFoRcE")
	if got := decisionModeFromEnvironment(); got != "enforce" {
		t.Fatalf("mode = %q, want enforce", got)
	}
}
