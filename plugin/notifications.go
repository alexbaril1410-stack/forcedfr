package main

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"
)

func decisionNotification(record inspectionRecord) (string, string, bool) {
	title := strings.TrimSpace(record.TitleContext.Name)
	if title == "" {
		title = "Une release"
	}
	switch record.Decision {
	case decisionReview:
		reason := strings.Join(record.DecisionReasons, " ; ")
		if reason == "" {
			reason = record.Reason
		}
		text := title + " nécessite une vérification manuelle."
		if reason != "" {
			text += " Motif : " + reason
		}
		return "Forced Detect : vérification nécessaire", truncateRunes(text, 1000), true
	case decisionReject:
		reason := strings.Join(record.DecisionReasons, " ; ")
		text := title + " ne respecte pas les critères configurés. HolyArrs doit rechercher une autre release."
		if reason != "" {
			text += " Motif : " + reason
		}
		return "Forced Detect : release refusée", truncateRunes(text, 1000), true
	default:
		return "", "", false
	}
}

func truncateRunes(value string, limit int) string {
	if utf8.RuneCountInString(value) <= limit {
		return value
	}
	runes := []rune(value)
	return string(runes[:limit])
}

func applyPendingNotification(ctx context.Context, api *holyArrsClient, inspections *inspectionStore, record inspectionRecord) error {
	if record.NotificationState != "pending" || api == nil || inspections == nil {
		return nil
	}
	if record.NotificationAttempts > 0 && time.Now().Before(record.NotificationNextAttemptAt) {
		return nil
	}
	subject, body, needed := decisionNotification(record)
	if !needed {
		record.NotificationState = "not_required"
		return inspections.put(record)
	}
	err := api.notify(ctx, subject, body)
	if err != nil {
		record.NotificationAttempts++
		if record.NotificationAttempts >= 3 {
			record.NotificationState = "failed"
			record.NotificationNextAttemptAt = time.Time{}
		} else {
			record.NotificationNextAttemptAt = time.Now().Add(time.Duration(15<<uint(record.NotificationAttempts-1)) * time.Second)
		}
		if saveErr := inspections.put(record); saveErr != nil {
			return saveErr
		}
		return err
	}
	record.NotificationState = "sent"
	record.NotificationNextAttemptAt = time.Time{}
	if err := inspections.put(record); err != nil {
		return err
	}
	return nil
}
