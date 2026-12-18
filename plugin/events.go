package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

func readPluginEvents(ctx context.Context, input io.Reader, state *eventState, api *holyArrsClient, qbit *qBittorrentClient, pending *pendingGrabStore, paths *downloadPathResolver, inspections *inspectionStore, optionStore *torrentOptionStore) {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}

		var ev pluginEvent
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			log.Printf("ignoring malformed HolyArrs event: %v", err)
			continue
		}
		if ev.Event == "missed" {
			var p missedPayload
			if err := json.Unmarshal(ev.Payload, &p); err != nil {
				log.Printf("HolyArrs missed-event marker is invalid; scheduling a full active-download reconciliation")
				p.After = state.last()
			}
			if err := state.markMissed(p.After); err != nil {
				log.Printf("could not persist the required missed-event reconciliation: %v", err)
			} else {
				log.Printf("HolyArrs reports more than 1000 missed events after id %d; full download reconciliation scheduled", p.After)
			}
			continue
		}
		if ev.ID <= 0 || ev.Event == "" {
			log.Printf("ignoring HolyArrs event with missing id or event name")
			continue
		}
		if ev.ID <= state.last() {
			continue
		}

		if ev.Event == "download.grab" {
			if err := pending.put(ev); err != nil {
				log.Printf("could not persist grab event %d for safe processing: %v", ev.ID, err)
				continue
			}
		}
		if err := handlePluginEvent(ctx, ev, api, qbit, paths, inspections, optionStore); err != nil {
			log.Printf("event %d (%s) will be retried: %v", ev.ID, ev.Event, err)
			if ev.Event != "download.grab" {
				continue
			}
		} else if ev.Event == "download.grab" {
			if err := pending.remove(ev.ID); err != nil {
				log.Printf("could not clear completed pending grab event %d: %v", ev.ID, err)
			}
		}
		if err := state.commit(ev.ID); err != nil {
			log.Printf("could not persist event checkpoint %d: %v", ev.ID, err)
		}
	}

	if err := scanner.Err(); err != nil {
		log.Printf("HolyArrs event stream ended with an error: %v", err)
	} else {
		log.Print("HolyArrs event stream closed")
	}
}

func handlePluginEvent(ctx context.Context, ev pluginEvent, api *holyArrsClient, qbit *qBittorrentClient, paths *downloadPathResolver, inspections *inspectionStore, optionStore *torrentOptionStore) error {
	switch ev.Event {
	case "download.grab":
		if api == nil {
			return fmt.Errorf("HolyArrs API client is not configured")
		}
		if inspections != nil && optionStore != nil {
			for _, saved := range inspections.list() {
				if saved.EventID != ev.ID {
					continue
				}
				if !inspections.lock(saved.Hash) {
					return fmt.Errorf("saved decision action for this torrent is already in progress")
				}
				defer inspections.end(saved.Hash)
				if qbit != nil {
					if err := qbit.restorePartialInspection(ctx, saved.Hash, optionStore); err != nil {
						return fmt.Errorf("restore qBittorrent settings before saved decision action: %w", err)
					}
				} else if _, hasSnapshot := optionStore.get(saved.Hash); hasSnapshot {
					return fmt.Errorf("qBittorrent is unavailable while a saved inspection snapshot still needs restoration")
				}
				if saved.Status == "metadata_extracted" {
					return evaluatePersistedMetadata(ctx, api, inspections, saved)
				}
				return applyPendingDecisionAction(ctx, api, inspections, saved)
			}
		}
		matched, err := api.matchGrab(ctx, ev.Payload)
		if err != nil {
			return fmt.Errorf("resolve grabbed download: %w", err)
		}
		if qbit == nil {
			return fmt.Errorf("qBittorrent client is not configured")
		}
		if inspections == nil {
			return fmt.Errorf("inspection result store is not configured")
		}
		if optionStore == nil {
			return fmt.Errorf("torrent option snapshot store is not configured")
		}
		if !inspections.lock(matched.Hash) {
			return fmt.Errorf("inspection or decision action for this torrent is already in progress")
		}
		defer inspections.end(matched.Hash)
		if saved, ok := inspections.get(matched.Hash); ok {
			if err := qbit.restorePartialInspection(ctx, matched.Hash, optionStore); err != nil {
				return fmt.Errorf("restore qBittorrent settings after saved inspection: %w", err)
			}
			if saved.Status == "metadata_extracted" {
				return evaluatePersistedMetadata(ctx, api, inspections, saved)
			}
			return applyPendingDecisionAction(ctx, api, inspections, saved)
		}
		titleContext, err := api.titleMetadata(ctx, matched.TitleID)
		if err != nil {
			return fmt.Errorf("load title context for media decision: %w", err)
		}
		torrent, err := qbit.torrentByHash(ctx, matched.Hash)
		if err != nil {
			return fmt.Errorf("find matching torrent in qBittorrent: %w", err)
		}
		files, err := qbit.torrentFiles(ctx, matched.Hash)
		if err != nil {
			return fmt.Errorf("read qBittorrent torrent files: %w", err)
		}
		if len(files) == 0 {
			return fmt.Errorf("qBittorrent has not exposed the torrent file list yet")
		}
		if torrent.ContentPath == "" {
			return fmt.Errorf("qBittorrent did not expose content_path; refusing to guess the file location")
		}
		resolvedContentPath, err := paths.resolve(torrent.ContentPath)
		if err != nil {
			return fmt.Errorf("map qBittorrent content path: %w", err)
		}
		record := inspectionRecord{
			EventID: ev.ID, DownloadID: matched.ID, TitleID: matched.TitleID,
			Hash: matched.Hash, Status: "review_required", TitleContext: titleContext, ReleaseName: matched.Name,
		}
		mainVideo, err := selectMainVideoFile(files)
		if err != nil {
			if errors.Is(err, ErrNoVideoFile) || errors.Is(err, ErrAmbiguousVideoSelection) {
				if err := saveReviewDecision(inspections, &record, err.Error()); err != nil {
					return err
				}
				if err := qbit.restorePartialInspection(ctx, matched.Hash, optionStore); err != nil {
					return fmt.Errorf("restore qBittorrent settings before review pause: %w", err)
				}
				if err := applyPendingDecisionAction(ctx, api, inspections, record); err != nil {
					return err
				}
				log.Printf("grab event %d requires review: %s", ev.ID, record.Reason)
				return nil
			}
			return fmt.Errorf("select main video file: %w", err)
		}
		root, relativeName, err := resolveSelectedVideoLocation(resolvedContentPath, files, mainVideo)
		if err != nil {
			if err := saveReviewDecision(inspections, &record, err.Error()); err != nil {
				return err
			}
			if err := qbit.restorePartialInspection(ctx, matched.Hash, optionStore); err != nil {
				return fmt.Errorf("restore qBittorrent settings before review pause: %w", err)
			}
			if err := applyPendingDecisionAction(ctx, api, inspections, record); err != nil {
				return err
			}
			return nil
		}
		if err := qbit.preparePartialInspection(ctx, matched.Hash, optionStore); err != nil {
			return fmt.Errorf("prepare safe partial inspection: %w", err)
		}
		snapshot, err := qbit.inspectionSnapshot(ctx, matched.Hash, torrent, files)
		if err != nil {
			return fmt.Errorf("read a consistent qBittorrent inspection snapshot; retrying grab later: %w", err)
		}
		metadata, readBytes, err := inspectMediaFile(root, relativeName, snapshot.PieceStates, snapshot.Files, mainVideo, snapshot.Properties, 16<<20)
		if err != nil {
			if errors.Is(err, errMetadataIncomplete) || errors.Is(err, errMediaFileNotReady) {
				return fmt.Errorf("waiting for enough verified media bytes: %w", err)
			}
			record.FileName = mainVideo.Name
			record.FileSize = mainVideo.Size
			record.ReadBytes = readBytes
			if err := saveReviewDecision(inspections, &record, err.Error()); err != nil {
				return err
			}
			if restoreErr := qbit.restorePartialInspection(ctx, matched.Hash, optionStore); restoreErr != nil {
				return fmt.Errorf("restore qBittorrent settings after review: %w", restoreErr)
			}
			if err := applyPendingDecisionAction(ctx, api, inspections, record); err != nil {
				return err
			}
			log.Printf("grab event %d metadata requires review: %s", ev.ID, record.Reason)
			return nil
		}
		record.FileName = mainVideo.Name
		record.FileSize = mainVideo.Size
		record.ReadBytes = readBytes
		record.Status = "metadata_ready"
		record.Metadata = metadata
		record.Reason = ""
		record.Status = "metadata_extracted"
		record.Decision = ""
		record.DecisionReasons = nil
		record.Reason = ""
		record.ActionState = ""
		record.NotificationState = ""
		if err := inspections.put(record); err != nil {
			return fmt.Errorf("persist extracted media metadata before decision: %w", err)
		}
		if err := qbit.restorePartialInspection(ctx, matched.Hash, optionStore); err != nil {
			return fmt.Errorf("restore qBittorrent settings after metadata inspection: %w", err)
		}
		return evaluatePersistedMetadata(ctx, api, inspections, record)
	case "download.done", "download.failed", "download.rejected", "download.vanished":
		log.Printf("download lifecycle event received: %s (event id %d)", ev.Event, ev.ID)
	default:
		return fmt.Errorf("unsupported event %q", ev.Event)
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
