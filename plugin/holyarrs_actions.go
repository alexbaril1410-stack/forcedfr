package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

type rejectDownloadRequest struct {
	DeleteFiles bool `json:"delete_files"`
	TurnDown bool `json:"turn_down"`
	SearchAgain bool `json:"search_again"`
}

// rejectDownload asks HolyArrs to turn down this release, remove its download
// and search for another candidate. The active-row check makes retries after
// a successful API call safe when the local action checkpoint was not saved.
func (c *holyArrsClient) rejectDownload(ctx context.Context, downloadID int64) error {
	if c == nil {
		return fmt.Errorf("HolyArrs API client is not configured")
	}
	if downloadID <= 0 {
		return fmt.Errorf("invalid HolyArrs download id")
	}
	rows, err := c.downloads(ctx)
	if err != nil {
		return fmt.Errorf("check download before rejection: %w", err)
	}
	active := false
	for _, row := range rows {
		if row.ID == downloadID && row.Active {
			active = true
			break
		}
	}
	if !active {
		return nil
	}

	body, err := json.Marshal(rejectDownloadRequest{
		DeleteFiles: true,
		TurnDown: true,
		SearchAgain: true,
	})
	if err != nil {
		return err
	}
	apiPath := "/api/v1/downloads/" + strconv.FormatInt(downloadID, 10) + "/remove"
	if !strings.HasPrefix(apiPath, "/api/v1/downloads/") {
		return fmt.Errorf("refusing unsafe HolyArrs action path")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+apiPath, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build HolyArrs rejection request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("request HolyArrs release rejection: %w", err)
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return fmt.Errorf("read HolyArrs rejection response: %w", err)
	}
	if len(response) > 1<<20 {
		return fmt.Errorf("HolyArrs rejection response exceeds 1 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HolyArrs release rejection returned HTTP %d", resp.StatusCode)
	}
	return nil
}


// pauseDownload holds a review candidate in HolyArrs. It never resumes a
// download that was already paused by the user or another component.
func (c *holyArrsClient) pauseDownload(ctx context.Context, downloadID int64) (string, error) {
	if c == nil {
		return "", fmt.Errorf("HolyArrs API client is not configured")
	}
	if downloadID <= 0 {
		return "", fmt.Errorf("invalid HolyArrs download id")
	}
	rows, err := c.downloads(ctx)
	if err != nil {
		return "", fmt.Errorf("check download before review pause: %w", err)
	}
	var target *holyArrsDownload
	for i := range rows {
		if rows[i].ID == downloadID {
			target = &rows[i]
			break
		}
	}
	if target == nil || !target.Active {
		return "not_active", nil
	}
	if isPausedDownloadState(target.State) {
		return "already_paused", nil
	}
	apiPath := "/api/v1/downloads/" + strconv.FormatInt(downloadID, 10) + "/pause"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+apiPath, nil)
	if err != nil {
		return "", fmt.Errorf("build HolyArrs review pause request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("request HolyArrs review pause: %w", err)
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil {
		return "", fmt.Errorf("read HolyArrs review pause response: %w", err)
	}
	if len(response) > 1<<20 {
		return "", fmt.Errorf("HolyArrs review pause response exceeds 1 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HolyArrs review pause returned HTTP %d", resp.StatusCode)
	}

	// A successful HTTP status only confirms that HolyArrs accepted the
	// request. Do not mark the pause as plugin-owned until the API reports
	// the download as paused; otherwise the UI could offer a false resume.
	verifiedRows, err := c.downloads(ctx)
	if err != nil {
		return "", fmt.Errorf("verify HolyArrs review pause: %w", err)
	}
	for i := range verifiedRows {
		if verifiedRows[i].ID != downloadID {
			continue
		}
		if !verifiedRows[i].Active {
			return "not_active", nil
		}
		if !isPausedDownloadState(verifiedRows[i].State) {
			return "", fmt.Errorf("HolyArrs accepted the pause request but download %d is still in state %q", downloadID, verifiedRows[i].State)
		}
		return "paused_for_review", nil
	}
	return "not_active", nil
}

func isPausedDownloadState(state string) bool {
	state = strings.ToLower(strings.TrimSpace(state))
	return state == "paused" || strings.HasPrefix(state, "paused_") ||
		strings.HasPrefix(state, "paused ")
}
