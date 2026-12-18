package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const maxInspectionHistoryEntries = 100

type inspectionHistoryEntry struct {
	At time.Time `json:"at"`
	EventID int64 `json:"event_id"`
	Status string `json:"status"`
	Decision decisionStatus `json:"decision,omitempty"`
	ActionState string `json:"action_state,omitempty"`
	NotificationState string `json:"notification_state,omitempty"`
	Reason string `json:"reason,omitempty"`
	DecisionReasons []string `json:"decision_reasons,omitempty"`
}

type inspectionRecord struct {
	EventID int64 `json:"event_id"`
	DownloadID int64 `json:"download_id"`
	TitleID int64 `json:"title_id"`
	Hash string `json:"hash,omitempty"`
	Key string `json:"key,omitempty"`
	FileName string `json:"file_name,omitempty"`
	ReleaseName string `json:"release_name,omitempty"`
	FileSize int64 `json:"file_size,omitempty"`
	ReadBytes int64 `json:"read_bytes,omitempty"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
	Metadata mediaMetadata `json:"metadata,omitempty"`
	TitleContext holyArrsTitleMetadata `json:"title_context,omitempty"`
	AIForcedAssessment *forcedNeedAssessment `json:"ai_forced_assessment,omitempty"`
	AIError string `json:"ai_error,omitempty"`
	Decision decisionStatus `json:"decision,omitempty"`
	DecisionReasons []string `json:"decision_reasons,omitempty"`
	ActionState string `json:"action_state,omitempty"`
	NotificationState string `json:"notification_state,omitempty"`
	NotificationAttempts int `json:"notification_attempts,omitempty"`
	NotificationNextAttemptAt time.Time `json:"notification_next_attempt_at,omitempty"`
	DecidedAt time.Time `json:"decided_at,omitempty"`
	CapturedAt time.Time `json:"captured_at"`
	History []inspectionHistoryEntry `json:"history,omitempty"`
}

type inspectionStore struct {
	mu sync.Mutex
	dataDir string
	records map[string]inspectionRecord
	processing map[string]bool
	aiCache map[string]aiCacheEntry
}

func newInspectionStore(dataDir string) *inspectionStore {
	return &inspectionStore{dataDir: dataDir, records: make(map[string]inspectionRecord), processing: make(map[string]bool), aiCache: make(map[string]aiCacheEntry)}
}

func (s *inspectionStore) load() error {
	if s.dataDir == "" {
		return errors.New("plugin data directory is not configured")
	}
	var saved map[string]inspectionRecord
	raw, err := os.ReadFile(filepath.Join(s.dataDir, "inspections.json"))
	if errors.Is(err, os.ErrNotExist) {
		saved = make(map[string]inspectionRecord)
	} else if err != nil {
		return err
	} else if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("decode inspection records: %w", err)
	}
	if saved == nil {
		saved = make(map[string]inspectionRecord)
	}

	var cached map[string]aiCacheEntry
	var cacheLoadErr error
	cacheRaw, cacheErr := os.ReadFile(filepath.Join(s.dataDir, "ai-assessments.json"))
	if errors.Is(cacheErr, os.ErrNotExist) {
		cached = make(map[string]aiCacheEntry)
	} else if cacheErr != nil {
		cacheLoadErr = fmt.Errorf("read AI assessment cache: %w", cacheErr)
	} else if err := json.Unmarshal(cacheRaw, &cached); err != nil {
		cacheLoadErr = fmt.Errorf("decode AI assessment cache: %w", err)
	}
	if cached == nil {
		cached = make(map[string]aiCacheEntry)
	}

	s.mu.Lock()
	s.records = saved
	s.aiCache = cached
	s.mu.Unlock()
	return cacheLoadErr
}

func (s *inspectionStore) get(hash string) (inspectionRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[strings.ToLower(strings.TrimSpace(hash))]
	return record, ok
}

func (s *inspectionStore) put(record inspectionRecord) error {
	key := strings.ToLower(strings.TrimSpace(record.Key))
	if key == "" { key = strings.ToLower(strings.TrimSpace(record.Hash)) }
	if key == "" || record.EventID <= 0 || record.Status == "" {
		return errors.New("inspection record is missing its hash, event id or status")
	}
	if s.dataDir == "" {
		return errors.New("plugin data directory is not configured")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous, ok := s.records[key]; ok && previous.EventID > record.EventID {
		return nil
	}
	if strings.TrimSpace(record.Key) != "" { record.Key = key } else { record.Hash = key }
	if record.CapturedAt.IsZero() {
		record.CapturedAt = time.Now().UTC()
	}
	previous, hadPrevious := s.records[key]
	if hadPrevious {
		record.History = append([]inspectionHistoryEntry(nil), previous.History...)
	}
	if !hadPrevious || inspectionStateChanged(previous, record) {
		at := record.DecidedAt
		if at.IsZero() {
			at = time.Now().UTC()
		}
		record.History = append(record.History, inspectionHistoryEntry{
			At: at.UTC(), EventID: record.EventID, Status: record.Status,
			Decision: record.Decision, ActionState: record.ActionState, NotificationState: record.NotificationState,
			Reason: record.Reason, DecisionReasons: append([]string(nil), record.DecisionReasons...),
		})
		if len(record.History) > maxInspectionHistoryEntries {
			record.History = append([]inspectionHistoryEntry(nil), record.History[len(record.History)-maxInspectionHistoryEntries:]...)
		}
	}
	s.records[key] = record
	if err := s.saveLocked(); err != nil {
		if hadPrevious {
			s.records[key] = previous
		} else {
			delete(s.records, key)
		}
		return err
	}
	return nil
}

func (s *inspectionStore) list() []inspectionRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]inspectionRecord, 0, len(s.records))
	for _, record := range s.records {
		out = append(out, record)
	}
	return out
}

func (s *inspectionStore) saveLocked() error {
	body, err := json.MarshalIndent(s.records, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.dataDir, "inspections.json.tmp")
	dst := filepath.Join(s.dataDir, "inspections.json")
	if err := os.WriteFile(tmp, body, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}


func (s *inspectionStore) begin(hash string) bool {
	key := strings.ToLower(strings.TrimSpace(hash))
	if key == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.records[key]; exists || s.processing[key] {
		return false
	}
	s.processing[key] = true
	return true
}

func (s *inspectionStore) end(hash string) {
	s.mu.Lock()
	delete(s.processing, strings.ToLower(strings.TrimSpace(hash)))
	s.mu.Unlock()
}


// lock claims a torrent for one event/reconciliation worker, including when
// a decision record already exists and a pending remote action must be retried.
func (s *inspectionStore) lock(hash string) bool {
	key := strings.ToLower(strings.TrimSpace(hash))
	if key == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.processing[key] {
		return false
	}
	s.processing[key] = true
	return true
}


func inspectionStateChanged(previous, next inspectionRecord) bool {
	if previous.Status != next.Status || previous.Decision != next.Decision ||
		previous.ActionState != next.ActionState || previous.NotificationState != next.NotificationState || previous.Reason != next.Reason ||
		len(previous.DecisionReasons) != len(next.DecisionReasons) {
		return true
	}
	for i := range previous.DecisionReasons {
		if previous.DecisionReasons[i] != next.DecisionReasons[i] {
			return true
		}
	}
	return false
}

// inspectionStorageKey returns the durable key regardless of whether the record identity came from a legacy hash or a HolyArrs download id.
func inspectionStorageKey(record inspectionRecord) string {
	if key := strings.TrimSpace(record.Key); key != "" { return key }
	return strings.TrimSpace(record.Hash)
}

func (s *inspectionStore) getByDownloadID(id int64) (inspectionRecord, bool) {
	if id <= 0 { return inspectionRecord{}, false }
	if record, ok := s.get(holyArrsDownloadKey(id)); ok { return record, true }
	var latest inspectionRecord
	found:=false
	for _, record := range s.list() { if record.DownloadID == id && (!found || record.EventID>latest.EventID) { latest=record;found=true } }
	return latest,found
}
