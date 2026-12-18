package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	aiAssessmentCacheTTL = 30 * 24 * time.Hour
	maxAIAssessmentCacheEntries = 500
)

type aiCacheEntry struct {
	Assessment forcedNeedAssessment `json:"assessment"`
	CachedAt time.Time `json:"cached_at"`
}

type aiCacheKeyInput struct {
	TitleID int64 `json:"title_id"`
	Title string `json:"title"`
	Year *int `json:"year,omitempty"`
	ReleaseName string `json:"release_name"`
	Policy decisionPolicy `json:"policy"`
	Metadata mediaMetadata `json:"metadata"`
	Anomalies []string `json:"anomalies"`
	Model string `json:"model"`
}

func anomalyAssessmentCacheKey(title holyArrsTitleMetadata, releaseName string, metadata mediaMetadata, policy decisionPolicy, anomalies []string, model string) (string, error) {
	input := aiCacheKeyInput{
		TitleID:title.ID, Title:title.Name, Year:title.Year, ReleaseName:releaseName,
		Policy:policy, Metadata:metadata, Anomalies:append([]string(nil), anomalies...), Model:model,
	}
	body, err := json.Marshal(input)
	if err != nil { return "", fmt.Errorf("encode AI cache key: %w", err) }
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func (s *inspectionStore) getAIAssessment(key, model string, now time.Time) (forcedNeedAssessment, bool) {
	if s == nil || key == "" { return forcedNeedAssessment{}, false }
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.aiCache[key]
	if !ok || entry.CachedAt.IsZero() || now.Sub(entry.CachedAt) > aiAssessmentCacheTTL ||
		entry.Assessment.Model != model || entry.Assessment.Confidence < 0 ||
		entry.Assessment.Confidence > 1 {
		return forcedNeedAssessment{}, false
	}
	return entry.Assessment, true
}

func (s *inspectionStore) putAIAssessment(key string, assessment forcedNeedAssessment, now time.Time) error {
	if s == nil || s.dataDir == "" || key == "" {
		return errors.New("AI cache store or key is not configured")
	}
	if assessment.Model == "" || assessment.Reason == "" ||
		(assessment.Conclusion != anomalyNormal && assessment.Conclusion != anomalyAbnormal && assessment.Conclusion != anomalyUncertain) ||
		assessment.Confidence < 0 || assessment.Confidence > 1 {
		return errors.New("refusing to cache an invalid AI assessment")
	}
	if now.IsZero() { now = time.Now().UTC() }

	s.mu.Lock()
	defer s.mu.Unlock()
	previous, existed := s.aiCache[key]
	s.aiCache[key] = aiCacheEntry{Assessment:assessment, CachedAt:now.UTC()}
	for cacheKey, entry := range s.aiCache {
		if now.Sub(entry.CachedAt) > aiAssessmentCacheTTL {
			delete(s.aiCache, cacheKey)
		}
	}
	if len(s.aiCache) > maxAIAssessmentCacheEntries {
		type ranked struct { key string; at time.Time }
		entries := make([]ranked, 0, len(s.aiCache))
		for cacheKey, entry := range s.aiCache { entries = append(entries, ranked{key:cacheKey, at:entry.CachedAt}) }
		sort.Slice(entries, func(i,j int) bool { return entries[i].at.Before(entries[j].at) })
		for _, entry := range entries[:len(s.aiCache)-maxAIAssessmentCacheEntries] { delete(s.aiCache, entry.key) }
	}
	if err := s.saveAICacheLocked(); err != nil {
		if existed { s.aiCache[key] = previous } else { delete(s.aiCache, key) }
		return err
	}
	return nil
}

func (s *inspectionStore) saveAICacheLocked() error {
	body, err := json.MarshalIndent(s.aiCache, "", "  ")
	if err != nil { return fmt.Errorf("encode AI assessment cache: %w", err) }
	if err := os.MkdirAll(s.dataDir, 0o700); err != nil { return err }
	tmp := filepath.Join(s.dataDir, "ai-assessments.json.tmp")
	dst := filepath.Join(s.dataDir, "ai-assessments.json")
	if err := os.WriteFile(tmp, body, 0o600); err != nil { return err }
	if err := os.Rename(tmp, dst); err != nil { _ = os.Remove(tmp); return err }
	return nil
}

var _ sync.Locker
