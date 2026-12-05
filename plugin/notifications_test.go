package main

import (
	"strings"
	"testing"
)

func TestDecisionNotificationForReviewAndReject(t *testing.T) {
	review := inspectionRecord{
		Decision: decisionReview,
		TitleContext: holyArrsTitleMetadata{Name: "Dune"},
		DecisionReasons: []string{"Indicateur forced inconnu"},
	}
	subject, body, ok := decisionNotification(review)
	if !ok || subject != "Forced Detect : vérification nécessaire" ||
		!strings.Contains(body, "Dune") || !strings.Contains(body, "Indicateur forced inconnu") {
		t.Fatalf("review notification = %q, %q, %v", subject, body, ok)
	}
	reject := inspectionRecord{
		Decision: decisionReject,
		TitleContext: holyArrsTitleMetadata{Name: "Arrival"},
		DecisionReasons: []string{"Langue audio obligatoire absente"},
	}
	subject, body, ok = decisionNotification(reject)
	if !ok || subject != "Forced Detect : release refusée" ||
		!strings.Contains(body, "Arrival") || !strings.Contains(body, "rechercher une autre release") {
		t.Fatalf("reject notification = %q, %q, %v", subject, body, ok)
	}
	pass := inspectionRecord{Decision: decisionPass}
	if _, _, ok := decisionNotification(pass); ok {
		t.Fatal("PASS must not create an alert")
	}
}

func TestDecisionNotificationTruncatesLongReasons(t *testing.T) {
	record := inspectionRecord{
		Decision: decisionReview,
		TitleContext: holyArrsTitleMetadata{Name: "Titre"},
		DecisionReasons: []string{strings.Repeat("é", 1500)},
	}
	_, body, ok := decisionNotification(record)
	if !ok || len([]rune(body)) > 1000 {
		t.Fatalf("notification length = %d, ok=%v", len([]rune(body)), ok)
	}
}
