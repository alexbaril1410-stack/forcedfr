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
	mu      sync.Mutex
	dataDir string
	lastID  int64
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
		LastID int64 `json:"last_id"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("decode event checkpoint: %w", err)
	}
	s.mu.Lock()
	s.lastID = saved.LastID
	s.mu.Unlock()
	return nil
}

func (s *eventState) last() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastID
}

func (s *eventState) commit(id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id <= s.lastID {
		return nil
	}
	if s.dataDir == "" {
		return errors.New("plugin data directory is not configured")
	}
	body, err := json.Marshal(struct {
		LastID int64 `json:"last_id"`
	}{LastID: id})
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
	s.lastID = id
	return nil
}

func readPluginEvents(ctx context.Context, input io.Reader, state *eventState, api *holyArrsClient, qbit *qBittorrentClient, pending *pendingGrabStore, paths *downloadPathResolver) {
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
			if err := json.Unmarshal(ev.Payload, &p); err == nil {
				log.Printf("HolyArrs reports missed events after id %d; the periodic download inventory must run", p.After)
			} else {
				log.Printf("HolyArrs reports missed events; a full reconciliation is required")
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
		if err := handlePluginEvent(ctx, ev, api, qbit, paths); err != nil {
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

func handlePluginEvent(ctx context.Context, ev pluginEvent, api *holyArrsClient, qbit *qBittorrentClient, paths *downloadPathResolver) error {
	switch ev.Event {
	case "download.grab":
		matched, err := api.matchGrab(ctx, ev.Payload)
		if err != nil {
			return fmt.Errorf("resolve grabbed download: %w", err)
		}
		if qbit == nil {
			return fmt.Errorf("qBittorrent client is not configured")
		}
		torrent, err := qbit.torrentByHash(ctx, matched.Hash)
		if err != nil {
			return fmt.Errorf("find matching torrent in qBittorrent: %w", err)
		}
		files, err := qbit.torrentFiles(ctx, matched.Hash)
		if err != nil {
			return fmt.Errorf("read qBittorrent torrent files: %w", err)
		}
		contentPath := torrent.ContentPath
		if contentPath == "" {
			// Older qBittorrent versions may omit content_path. Validate the
			// save directory only; do not guess the content root from the display name.
			contentPath = torrent.SavePath
		}
		approvedPath, err := paths.resolve(contentPath)
		if err != nil {
			return fmt.Errorf("map qBittorrent content path: %w", err)
		}
		mainVideo, err := selectMainVideoFile(files)
		if err != nil {
			return fmt.Errorf("select main video file: %w", err)
		}
		_ = approvedPath // The resolved root is intentionally not logged.
		log.Printf("grab event %d resolved to HolyArrs download %d and qBittorrent torrent %q (%.1f%%, %d file(s)); main video candidate %q (%d bytes)", ev.ID, matched.ID, torrent.Name, torrent.Progress*100, len(files), mainVideo.Name, mainVideo.Size)
	case "download.done", "download.failed", "download.rejected", "download.vanished":
		log.Printf("download lifecycle event received: %s (event id %d)", ev.Event, ev.ID)
	default:
		return fmt.Errorf("unsupported event %q", ev.Event)
	}
	return nil
}
