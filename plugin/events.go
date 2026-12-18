package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type pluginEvent struct {
	Event    string          `json:"event"`
	ID       int64           `json:"id"`
	Delivery string          `json:"delivery"`
	At       time.Time       `json:"at"`
	Payload  json.RawMessage `json:"payload"`
}

type missedPayload struct {
	After int64 `json:"after"`
}

type eventState struct {
	mu                sync.Mutex
	dataDir           string
	lastID            int64
	reconcileRequired bool
	reconcileAfter    int64
}

func newEventState(dataDir string) *eventState {
	return &eventState{dataDir: dataDir}
}

func (s *eventState) load() error {
	if s.dataDir == "" {
		return errors.New("plugin data directory is not configured")
	}
	raw, err := os.ReadFile(filepath.Join(s.dataDir, "event-checkpoint.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved struct {
		LastID            int64 `json:"last_id"`
		ReconcileRequired bool  `json:"reconcile_required,omitempty"`
		ReconcileAfter    int64 `json:"reconcile_after,omitempty"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("decode event checkpoint: %w", err)
	}
	s.mu.Lock()
	s.lastID = saved.LastID
	s.reconcileRequired = saved.ReconcileRequired
	s.reconcileAfter = saved.ReconcileAfter
	s.mu.Unlock()
	return nil
}

func (s *eventState) last() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastID
}

func (s *eventState) saveLocked() error {
	if s.dataDir == "" {
		return errors.New("plugin data directory is not configured")
	}
	body, err := json.Marshal(struct {
		LastID            int64 `json:"last_id"`
		ReconcileRequired bool  `json:"reconcile_required,omitempty"`
		ReconcileAfter    int64 `json:"reconcile_after,omitempty"`
	}{LastID: s.lastID, ReconcileRequired: s.reconcileRequired, ReconcileAfter: s.reconcileAfter})
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.dataDir, "event-checkpoint.json.tmp")
	dst := filepath.Join(s.dataDir, "event-checkpoint.json")
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (s *eventState) commit(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id <= s.lastID {
		return nil
	}
	previous := s.lastID
	s.lastID = id
	if err := s.saveLocked(); err != nil {
		s.lastID = previous
		return err
	}
	return nil
}

func (s *eventState) markMissed(after int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	previousRequired, previousAfter := s.reconcileRequired, s.reconcileAfter
	s.reconcileRequired = true
	if after > s.reconcileAfter {
		s.reconcileAfter = after
	}
	if err := s.saveLocked(); err != nil {
		s.reconcileRequired, s.reconcileAfter = previousRequired, previousAfter
		return err
	}
	return nil
}

func (s *eventState) reconciliationRequired() (bool, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconcileRequired, s.reconcileAfter
}

func (s *eventState) clearMissed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	previousRequired, previousAfter := s.reconcileRequired, s.reconcileAfter
	s.reconcileRequired = false
	s.reconcileAfter = 0
	if err := s.saveLocked(); err != nil {
		s.reconcileRequired, s.reconcileAfter = previousRequired, previousAfter
		return err
	}
	return nil
}

func evaluatePersistedMetadata(ctx context.Context, api *holyArrsClient, inspections *inspectionStore, record inspectionRecord) error {
	if record.Status != "metadata_extracted" {
		return fmt.Errorf("cannot evaluate metadata in status %q", record.Status)
	}
	metadata := record.Metadata
	titleContext := record.TitleContext
	policy := decisionPolicyFromEnvironment()
	decision := evaluateMedia(metadata, policy)
	// L'IA n'intervient que lorsqu'une non-conformité a été détectée par
	// l'analyse technique. Elle vérifie alors si cet écart est normal pour
	// le titre et l'édition, en s'appuyant sur Brave Search puis Groq.
	if decision.Status == decisionReject && hasMissingRequiredForcedSubtitle(decision) {
		aiClient, clientErr := newGroqBraveClientFromEnvironment()
		if clientErr != nil {
			// Sans clés IA, conserver le constat déterministe : les critères
			// sélectionnés restent la référence et l'IA est une couche facultative.
			record.AIError = clientErr.Error()
			decision.Reasons = append(decision.Reasons, "Analyse Groq/Brave non configurée : le constat technique est conservé.")
		} else {
			cacheKey, cacheKeyErr := anomalyAssessmentCacheKey(titleContext, record.ReleaseName, metadata, policy, decision.Reasons, aiClient.groqModel)
			if cacheKeyErr != nil {
				record.AIError = cacheKeyErr.Error()
				decision.Status = decisionReview
				decision.Reasons = append(decision.Reasons, "Impossible de préparer le cache de l'analyse IA : "+cacheKeyErr.Error())
			} else {
				assessment, cached := inspections.getAIAssessment(cacheKey, aiClient.groqModel, time.Now().UTC())
				if cached {
					log.Printf("AI assessment cache hit for download %d", record.DownloadID)
				} else {
					assessment, assessErr := aiClient.assess(ctx, titleContext, record.ReleaseName, metadata, policy, decision.Reasons)
					if assessErr != nil {
						record.AIError = assessErr.Error()
						decision.Status = decisionReview
						decision.Reasons = append(decision.Reasons, "L'analyse Groq/Brave n'a pas permis de qualifier la non-conformité : "+assessErr.Error()+" Vérification nécessaire.")
					} else if cacheErr := inspections.putAIAssessment(cacheKey, assessment, time.Now().UTC()); cacheErr != nil {
						log.Printf("could not persist AI assessment cache for download %d: %v", record.DownloadID, cacheErr)
					}
				}
				if decision.Status != decisionReview || cached {
					record.AIForcedAssessment = &assessment
					decision = applyAnomalyAssessment(decision, assessment, aiConfidenceThresholdFromEnvironment())
				}
			}
		}
	}
	record.Decision = decision.Status
	record.DecisionReasons = decision.Reasons
	record.DecidedAt = decision.DecidedAt
	record.Status = "metadata_ready"
	switch decision.Status {
	case decisionReject:
		record.ActionState = "pending"
		record.NotificationState = "pending"
	case decisionReview:
		record.ActionState = "review_pause_pending"
		record.NotificationState = "pending"
	default:
		record.ActionState = "not_required"
		record.NotificationState = "not_required"
	}
	if err := inspections.put(record); err != nil {
		return fmt.Errorf("persist media decision: %w", err)
	}
	return applyPendingDecisionAction(ctx, api, inspections, record)
}

func applyPendingDecisionAction(ctx context.Context, api *holyArrsClient, inspections *inspectionStore, record inspectionRecord) error {
	if decisionModeFromEnvironment() != "enforce" {
		return nil
	}
	if api == nil {
		return fmt.Errorf("HolyArrs API client is not configured for decision action")
	}
	switch {
	case record.Decision == decisionReject && record.ActionState == "pending":
		if err := api.rejectDownload(ctx, record.DownloadID); err != nil {
			return fmt.Errorf("apply REJECT decision to HolyArrs download %d: %w", record.DownloadID, err)
		}
		record.ActionState = "applied"
		if err := inspections.put(record); err != nil {
			return fmt.Errorf("persist applied rejection action: %w", err)
		}
		log.Printf("HolyArrs download %d rejected; replacement search requested", record.DownloadID)
	case record.Decision == decisionReview && record.ActionState == "review_pause_pending":
		state, err := api.pauseDownload(ctx, record.DownloadID)
		if err != nil {
			return fmt.Errorf("pause HolyArrs download %d for manual review: %w", record.DownloadID, err)
		}
		record.ActionState = state
		if err := inspections.put(record); err != nil {
			return fmt.Errorf("persist review pause state: %w", err)
		}
		if state == "paused_for_review" {
			log.Printf("HolyArrs download %d paused for manual review", record.DownloadID)
		} else {
			log.Printf("HolyArrs download %d left unchanged for manual review (%s)", record.DownloadID, state)
		}
	}
	return nil
}


func saveReviewDecision(inspections *inspectionStore, record *inspectionRecord, reason string) error {
	if inspections == nil || record == nil {
		return fmt.Errorf("inspection store or review record is not configured")
	}
	record.Status = "review_required"
	record.Reason = reason
	record.Decision = decisionReview
	record.DecisionReasons = []string{reason}
	record.DecidedAt = time.Now().UTC()
	record.ActionState = "review_pause_pending"
	record.NotificationState = "pending"
	if err := inspections.put(*record); err != nil {
		return fmt.Errorf("persist review-required inspection: %w", err)
	}
	return nil
}
