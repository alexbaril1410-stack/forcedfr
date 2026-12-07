package main

import (
 "bytes"
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "net/http"
 "net/http/cookiejar"
 "net/url"
 "strconv"
 "strings"
 "sync"
 "time"
)

var ErrQBittorrentTorrentNotFound = errors.New("qBittorrent torrent was not found")
var ErrQBittorrentTorrentChanging = errors.New("qBittorrent torrent changed during inspection")

type qBittorrentHTTPError struct {
	StatusCode int
	Method     string
	Endpoint   string
	Response   string
}

func (e *qBittorrentHTTPError) Error() string {
	message := fmt.Sprintf("qBittorrent %s %s returned HTTP %d", e.Method, e.Endpoint, e.StatusCode)
	if e.Response != "" {
		message += ": " + e.Response
	}
	return message
}

type qBittorrentClient struct {
 baseURL string
 username string
 password string
 http *http.Client
 // apiMu serializes authenticated requests so a late 403 cannot invalidate a newer session.
 apiMu sync.Mutex
 mu sync.Mutex
 loggedIn bool
 version string
 webAPIVersion string
}

type qBittorrentFile struct {
 Index int `json:"index"`
 Name string `json:"name"`
 Size int64 `json:"size"`
 Progress float64 `json:"progress"`
 Priority int `json:"priority"`
 IsSeed bool `json:"is_seed"`
 PieceRange []int `json:"piece_range"`
 Availability float64 `json:"availability"`
}
type qBittorrentTorrentProperties struct {
 PieceSize int64 `json:"piece_size"`
 TotalSize int64 `json:"total_size"`
 PiecesNum int `json:"pieces_num"`
}

type qBittorrentTorrent struct {
 Hash string `json:"hash"`
 Name string `json:"name"`
 SavePath string `json:"save_path"`
 ContentPath string `json:"content_path"`
 Progress float64 `json:"progress"`
 State string `json:"state"`
 Size int64 `json:"size"`
 AmountLeft int64 `json:"amount_left"`
 SequentialDownload bool `json:"seq_dl"`
 FirstLastPiecePriority bool `json:"f_l_piece_prio"`
}

func newQBittorrentClient(rawURL, username, password string) (*qBittorrentClient, error) {
 rawURL = strings.TrimRight(strings.TrimSpace(rawURL), "/")
 u, err := url.Parse(rawURL)
 if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
  return nil, fmt.Errorf("invalid qBittorrent Web API address")
 }
 if strings.TrimSpace(username) == "" || password == "" {
  return nil, fmt.Errorf("qBittorrent credentials are incomplete")
 }
 jar, err := cookiejar.New(nil)
 if err != nil { return nil, fmt.Errorf("create qBittorrent session: %w", err) }
 transport := http.DefaultTransport.(*http.Transport).Clone()
	// Keep the HolyArrs per-plugin network proxy explicit. The plugin sandbox
	// injects HTTP_PROXY/HTTPS_PROXY and uses NO_PROXY only for HolyArrs itself.
	transport.Proxy = http.ProxyFromEnvironment
 return &qBittorrentClient{
  baseURL: rawURL, username: username, password: password,
  http: &http.Client{Timeout: 15*time.Second, Jar: jar, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
 }, nil
}

func (c *qBittorrentClient) request(ctx context.Context, method, path string, body io.Reader, contentType string) ([]byte, error) {
 req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
 if err != nil { return nil, fmt.Errorf("build qBittorrent request: %w", err) }
 if contentType != "" { req.Header.Set("Content-Type", contentType) }
 req.Header.Set("Referer", c.baseURL+"/")
 resp, err := c.http.Do(req)
 if err != nil { return nil, fmt.Errorf("qBittorrent request failed (%s): %w", c.requestRoute(req), err) }
 defer resp.Body.Close()
 data, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
 if err != nil { return nil, fmt.Errorf("read qBittorrent response: %w", err) }
 if len(data) > 4<<20 { return nil, fmt.Errorf("qBittorrent response exceeds 4 MiB") }
 if resp.StatusCode < 200 || resp.StatusCode >= 300 {
  endpoint := strings.SplitN(path, "?", 2)[0]
  response := strings.TrimSpace(string(data))
  if len(response) > 256 { response = response[:256] }
  return nil, &qBittorrentHTTPError{StatusCode: resp.StatusCode, Method: method, Endpoint: endpoint, Response: response}
 }
 return data, nil
}



 // requestRoute reports whether this request is sent through the sandbox proxy.
 // It deliberately omits proxy credentials and never logs the proxy URL userinfo.
func (c *qBittorrentClient) requestRoute(req *http.Request) string {
	transport, ok := c.http.Transport.(*http.Transport)
	if !ok || transport.Proxy == nil {
		return "direct (no HTTP proxy configured)"
	}
	proxyURL, err := transport.Proxy(req)
	if err != nil {
		return "proxy selection failed"
	}
	if proxyURL == nil {
		return "direct (bypassed by proxy rules)"
	}
	return "via proxy " + proxyURL.Host
}

// requestWithReauth retries an authenticated API request once after a 401/403.
// Request bodies are buffered so state-changing form requests can be replayed.
func (c *qBittorrentClient) requestWithReauth(ctx context.Context, method, path string, body io.Reader, contentType string) ([]byte, error) {
	// Keep request + optional re-login + retry atomic. Concurrent requests that
	// receive a stale 403 must not invalidate a newer qBittorrent session cookie.
	c.apiMu.Lock()
	defer c.apiMu.Unlock()
	if err := c.ensureLogin(ctx); err != nil {
		return nil, fmt.Errorf("authenticate qBittorrent API request: %w", err)
	}

	var payload []byte
	if body != nil {
		var err error
		payload, err = io.ReadAll(io.LimitReader(body, 1<<20))
		if err != nil {
			return nil, fmt.Errorf("buffer qBittorrent request body: %w", err)
		}
	}
	makeBody := func() io.Reader {
		if body == nil {
			return nil
		}
		return bytes.NewReader(payload)
	}
	result, err := c.request(ctx, method, path, makeBody(), contentType)
	var httpErr *qBittorrentHTTPError
	if !errors.As(err, &httpErr) || (httpErr.StatusCode != http.StatusUnauthorized && httpErr.StatusCode != http.StatusForbidden) {
		return result, err
	}
	c.mu.Lock()
	c.loggedIn = false
	c.mu.Unlock()
	// Never replay a state-changing request after an authentication error.
	// qBittorrent toggle endpoints are not idempotent: the server may have
	// applied the toggle before the response was lost or rejected. Let the
	// caller's next read reconcile the actual remote state before retrying.
	if method != http.MethodGet && method != http.MethodHead {
		return nil, err
	}
	if loginErr := c.ensureLogin(ctx); loginErr != nil {
		return nil, errors.Join(err, fmt.Errorf("re-authenticate qBittorrent session: %w", loginErr))
	}
	return c.request(ctx, method, path, makeBody(), contentType)
}

func (c *qBittorrentClient) ensureLogin(ctx context.Context) error {
 c.mu.Lock()
 defer c.mu.Unlock()
 if c.loggedIn { return nil }
 form := url.Values{"username": []string{c.username}, "password": []string{c.password}}
 body, err := c.request(ctx, http.MethodPost, "/api/v2/auth/login", strings.NewReader(form.Encode()), "application/x-www-form-urlencoded")
 if err != nil { return err }
 loginReply := strings.TrimSpace(string(body))
 if loginReply != "" && loginReply != "Ok." { return fmt.Errorf("qBittorrent refused the Web API sign-in") }
 version, err := c.request(ctx, http.MethodGet, "/api/v2/app/version", nil, "")
 if err != nil { return fmt.Errorf("read qBittorrent version: %w", err) }
 c.version = strings.TrimSpace(string(version))
 if c.version == "" { return fmt.Errorf("qBittorrent returned an empty version") }
 apiVersion, err := c.request(ctx, http.MethodGet, "/api/v2/app/webapiVersion", nil, "")
 if err != nil { return fmt.Errorf("read qBittorrent Web API version: %w", err) }
 c.webAPIVersion = strings.TrimSpace(string(apiVersion))
 if err := validateQBittorrentWebAPIVersion(c.webAPIVersion); err != nil { return err }
 c.loggedIn = true
 return nil
}

func validateQBittorrentWebAPIVersion(raw string) error {
	parts := strings.Split(strings.TrimSpace(raw), ".")
	if len(parts) < 2 || len(parts) > 3 {
		return fmt.Errorf("qBittorrent returned an unsupported Web API version")
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil || major < 2 {
		return fmt.Errorf("qBittorrent Web API version %q is below the required 2.0 capability level", raw)
	}
	for _, part := range parts[1:] {
		if _, err := strconv.Atoi(part); err != nil {
			return fmt.Errorf("qBittorrent returned an invalid Web API version")
		}
	}
	return nil
}

func (c *qBittorrentClient) torrentByHash(ctx context.Context, hash string) (qBittorrentTorrent, error) {
 values := url.Values{"hashes": []string{strings.ToLower(strings.TrimSpace(hash))}}
 body, err := c.requestWithReauth(ctx, http.MethodGet, "/api/v2/torrents/info?"+values.Encode(), nil, "")
 if err != nil { return qBittorrentTorrent{}, err }
 var rows []qBittorrentTorrent
 if err := json.Unmarshal(body, &rows); err != nil { return qBittorrentTorrent{}, fmt.Errorf("decode qBittorrent torrent list: %w", err) }
 for _, row := range rows {
  if strings.EqualFold(row.Hash, hash) { return row, nil }
 }
 return qBittorrentTorrent{}, ErrQBittorrentTorrentNotFound
}

func (c *qBittorrentClient) torrentProperties(ctx context.Context, hash string) (qBittorrentTorrentProperties, error) {
	values := url.Values{"hash": []string{strings.ToLower(strings.TrimSpace(hash))}}
	body, err := c.requestWithReauth(ctx, http.MethodGet, "/api/v2/torrents/properties?"+values.Encode(), nil, "")
	if err != nil {
		return qBittorrentTorrentProperties{}, err
	}
	var properties qBittorrentTorrentProperties
	if err := json.Unmarshal(body, &properties); err != nil {
		return qBittorrentTorrentProperties{}, fmt.Errorf("decode qBittorrent torrent properties: %w", err)
	}
	if properties.PieceSize <= 0 || properties.TotalSize <= 0 || properties.PiecesNum <= 0 {
		return qBittorrentTorrentProperties{}, fmt.Errorf("qBittorrent returned incomplete torrent piece geometry")
	}
	return properties, nil
}

func (c *qBittorrentClient) torrentFiles(ctx context.Context, hash string) ([]qBittorrentFile, error) {
 values := url.Values{"hash": []string{strings.ToLower(strings.TrimSpace(hash))}}
 body, err := c.requestWithReauth(ctx, http.MethodGet, "/api/v2/torrents/files?"+values.Encode(), nil, "")
 if err != nil { return nil, err }
 var files []qBittorrentFile
 if err := json.Unmarshal(body, &files); err != nil { return nil, fmt.Errorf("decode qBittorrent file list: %w", err) }
 return files, nil
}

func (c *qBittorrentClient) toggleTorrentOption(ctx context.Context, endpoint, hash string) error {
 form := url.Values{"hashes": []string{strings.ToLower(strings.TrimSpace(hash))}}
 _, err := c.requestWithReauth(ctx, http.MethodPost, "/api/v2/torrents/"+endpoint, strings.NewReader(form.Encode()), "application/x-www-form-urlencoded")
 return err
}

func (c *qBittorrentClient) setSequentialDownload(ctx context.Context, hash string, enabled bool) error {
 current, err := c.torrentByHash(ctx, hash)
 if err != nil { return err }
 if current.SequentialDownload == enabled { return nil }
 if err := c.toggleTorrentOption(ctx, "toggleSequentialDownload", hash); err != nil { return err }
	updated, err := c.torrentByHash(ctx, hash)
 if err != nil { return err }
 if updated.SequentialDownload != enabled { return fmt.Errorf("qBittorrent did not apply sequential download setting") }
 return nil
}

func (c *qBittorrentClient) setFirstLastPiecePriority(ctx context.Context, hash string, enabled bool) error {
 current, err := c.torrentByHash(ctx, hash)
 if err != nil { return err }
 if current.FirstLastPiecePriority == enabled { return nil }
 if err := c.toggleTorrentOption(ctx, "toggleFirstLastPiecePrio", hash); err != nil { return err }
 updated, err := c.torrentByHash(ctx, hash)
 if err != nil { return err }
 if updated.FirstLastPiecePriority != enabled { return fmt.Errorf("qBittorrent did not apply first/last piece priority setting") }
 return nil
}

func (c *qBittorrentClient) torrentPieceStates(ctx context.Context, hash string) ([]int, error) {
 values := url.Values{"hash": []string{strings.ToLower(strings.TrimSpace(hash))}}
 body, err := c.requestWithReauth(ctx, http.MethodGet, "/api/v2/torrents/pieceStates?"+values.Encode(), nil, "")
 if err != nil { return nil, err }
 var states []int
 if err := json.Unmarshal(body, &states); err != nil { return nil, fmt.Errorf("decode qBittorrent piece states: %w", err) }
 return states, nil
}


type qBittorrentInspectionSnapshot struct {
	Torrent qBittorrentTorrent
	Files []qBittorrentFile
	Properties qBittorrentTorrentProperties
	PieceStates []int
}

const qBittorrentInspectionSnapshotAttempts = 3

func sameQBittorrentTorrentIdentity(a, b qBittorrentTorrent) bool {
	return strings.EqualFold(a.Hash, b.Hash) &&
		a.Size == b.Size &&
		a.SavePath == b.SavePath &&
		a.ContentPath == b.ContentPath
}

func sameQBittorrentFileLayout(a, b []qBittorrentFile) bool {
	if len(a) != len(b) { return false }
	for i := range a {
		if a[i].Index != b[i].Index || a[i].Name != b[i].Name || a[i].Size != b[i].Size ||
			len(a[i].PieceRange) != len(b[i].PieceRange) { return false }
		for j := range a[i].PieceRange {
			if a[i].PieceRange[j] != b[i].PieceRange[j] { return false }
		}
	}
	return true
}

// inspectionSnapshot reads the torrent's file layout, piece geometry and piece
// states as one logical snapshot. qBittorrent updates these endpoints separately,
// so a torrent can complete, move, or expose a new piece-state array between
// requests. Inconsistent observations are retried; they are never interpreted
// as missing media tracks or used to make a destructive decision.
func (c *qBittorrentClient) inspectionSnapshot(ctx context.Context, hash string, expectedTorrent qBittorrentTorrent, expectedFiles []qBittorrentFile) (qBittorrentInspectionSnapshot, error) {
	var lastErr error
	for attempt := 0; attempt < qBittorrentInspectionSnapshotAttempts; attempt++ {
		if err := ctx.Err(); err != nil { return qBittorrentInspectionSnapshot{}, err }
		before, err := c.torrentByHash(ctx, hash)
		if err != nil { return qBittorrentInspectionSnapshot{}, fmt.Errorf("verify torrent before reading inspection snapshot: %w", err) }
		if !sameQBittorrentTorrentIdentity(expectedTorrent, before) {
			lastErr = ErrQBittorrentTorrentChanging
		} else {
			files, filesErr := c.torrentFiles(ctx, hash)
			properties, propertiesErr := c.torrentProperties(ctx, hash)
			states, statesErr := c.torrentPieceStates(ctx, hash)
			if filesErr != nil { return qBittorrentInspectionSnapshot{}, fmt.Errorf("read inspection file layout: %w", filesErr) }
			if propertiesErr != nil { return qBittorrentInspectionSnapshot{}, fmt.Errorf("read inspection piece geometry: %w", propertiesErr) }
			if statesErr != nil { return qBittorrentInspectionSnapshot{}, fmt.Errorf("read inspection piece states: %w", statesErr) }
			after, afterErr := c.torrentByHash(ctx, hash)
			if afterErr != nil { return qBittorrentInspectionSnapshot{}, fmt.Errorf("verify torrent after reading inspection snapshot: %w", afterErr) }
			stable := sameQBittorrentTorrentIdentity(before, after) &&
				sameQBittorrentTorrentIdentity(expectedTorrent, after) &&
				sameQBittorrentFileLayout(expectedFiles, files) &&
				len(files) > 0 && properties.PiecesNum == len(states)
			if stable {
				return qBittorrentInspectionSnapshot{Torrent: after, Files: files, Properties: properties, PieceStates: states}, nil
			}
			lastErr = ErrQBittorrentTorrentChanging
		}
		if attempt+1 < qBittorrentInspectionSnapshotAttempts {
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return qBittorrentInspectionSnapshot{}, ctx.Err()
			case <-timer.C:
			}
		}
	}
	if lastErr == nil { lastErr = ErrQBittorrentTorrentChanging }
	return qBittorrentInspectionSnapshot{}, fmt.Errorf("%w after %d consistent-read attempts", lastErr, qBittorrentInspectionSnapshotAttempts)
}


func reconcileMissingTorrentSnapshots(ctx context.Context, client *qBittorrentClient, store *torrentOptionStore) error {
	if client == nil || store == nil { return nil }
	var failures []error
	for _, snapshot := range store.list() {
		_, err := client.torrentByHash(ctx, snapshot.Hash)
		if errors.Is(err, ErrQBittorrentTorrentNotFound) {
			if restoreErr := client.restorePartialInspection(ctx, snapshot.Hash, store); restoreErr != nil {
				failures = append(failures, fmt.Errorf("clean snapshot for missing torrent %s: %w", snapshot.Hash, restoreErr))
			}
			continue
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("verify torrent snapshot %s: %w", snapshot.Hash, err))
		}
	}
	return errors.Join(failures...)
}

func filePieceRangeDownloaded(states []int, file qBittorrentFile) bool {
 if len(file.PieceRange) != 2 { return false }
 start, end := file.PieceRange[0], file.PieceRange[1]
 if start < 0 || end < start || end >= len(states) { return false }
 for i := start; i <= end; i++ {
  if states[i] != 2 { return false }
 }
 return true
}

func (c *qBittorrentClient) preparePartialInspection(ctx context.Context, hash string, store *torrentOptionStore) error {
 if store == nil { return fmt.Errorf("torrent option snapshot store is not configured") }
 store.opMu.Lock()
 defer store.opMu.Unlock()
 snapshot, ok := store.get(hash)
 if !ok {
  current, err := c.torrentByHash(ctx, hash)
  if err != nil { return err }
  snapshot = torrentOptionSnapshot{
   Hash: strings.ToLower(hash),
   SequentialDownload: current.SequentialDownload,
   FirstLastPiecePriority: current.FirstLastPiecePriority,
   CapturedAt: time.Now().UTC(),
  }
  if err := store.put(snapshot); err != nil { return fmt.Errorf("persist original qBittorrent options: %w", err) }
 }
 // Do not force sequential downloading: qBittorrent's own guidance treats
 // it as harmful to swarm health. First/last-piece priority is sufficient
 // to improve access to container headers and trailing indexes.
 if err := c.setFirstLastPiecePriority(ctx, hash, true); err != nil {
  return fmt.Errorf("enable first/last piece priority: %w", err)
 }
 return nil
}

func (c *qBittorrentClient) restorePartialInspection(ctx context.Context, hash string, store *torrentOptionStore) error {
 if store == nil { return fmt.Errorf("torrent option snapshot store is not configured") }
 store.opMu.Lock()
 defer store.opMu.Unlock()
 snapshot, ok := store.get(hash)
 if !ok { return nil }
 // A successful inventory request returning no matching hash proves that the
 // torrent was removed. Its saved options no longer exist to restore, so the
 // stale snapshot can be discarded. Any API/network error keeps it durable.
 if _, err := c.torrentByHash(ctx, hash); errors.Is(err, ErrQBittorrentTorrentNotFound) {
  if removeErr := store.remove(hash); removeErr != nil {
   return fmt.Errorf("remove snapshot for deleted qBittorrent torrent: %w", removeErr)
  }
  return nil
 } else if err != nil {
  return fmt.Errorf("verify torrent before restoring original options: %w", err)
 }
 sequentialErr := c.setSequentialDownload(ctx, hash, snapshot.SequentialDownload)
 firstLastErr := c.setFirstLastPiecePriority(ctx, hash, snapshot.FirstLastPiecePriority)
 if err := errors.Join(sequentialErr, firstLastErr); err != nil {
  return fmt.Errorf("restore original qBittorrent options: %w", err)
 }
 if err := store.remove(hash); err != nil { return fmt.Errorf("remove restored qBittorrent snapshot: %w", err) }
 return nil
}

func filePiecePrefixDownloaded(states []int, file qBittorrentFile, pieces int) bool {
 if len(file.PieceRange) != 2 || pieces <= 0 { return false }
 start, end := file.PieceRange[0], file.PieceRange[1]
 if start < 0 || end < start || end >= len(states) { return false }
 last := start + pieces - 1
 if last > end { last = end }
 for i := start; i <= last; i++ {
  if states[i] != 2 { return false }
 }
 return true
}
