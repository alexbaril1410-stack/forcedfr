package main

import (
 "context"
 "encoding/json"
 "fmt"
 "net/http"
 "net/http/httptest"
 "net/url"
 "strings"
 "sync"
 "testing"
 "time"
)


func TestQBittorrentRequestRouteReportsProxyWithoutCredentials(t *testing.T) {
	client, err := newQBittorrentClient("http://qbittorrent:8080", "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	transport := client.http.Transport.(*http.Transport)
	transport.Proxy = func(*http.Request) (*url.URL, error) {
		return url.Parse("http://proxy-user:proxy-secret@127.0.0.1:45678")
	}
	req, err := http.NewRequest(http.MethodGet, client.baseURL+"/api/v2/app/version", nil)
	if err != nil {
		t.Fatal(err)
	}
	route := client.requestRoute(req)
	if route != "via proxy 127.0.0.1:45678" {
		t.Fatalf("route = %q", route)
	}
	if strings.Contains(route, "proxy-secret") || strings.Contains(route, "proxy-user") {
		t.Fatalf("route exposed proxy credentials: %q", route)
	}
}

func TestQBittorrentClientLogsInAndFindsTorrentByHash(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   if err := r.ParseForm(); err != nil { t.Fatal(err) }
   if r.Form.Get("username") != "user" || r.Form.Get("password") != "pass" { t.Fatal("wrong qBittorrent credentials") }
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:"test-session", Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _, _ = w.Write([]byte("v5.1.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, Name:"Test torrent", Progress:0.2}})
  case "/api/v2/torrents/properties":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _ = json.NewEncoder(w).Encode(qBittorrentTorrentProperties{PieceSize: 16384, TotalSize: 49152, PiecesNum: 3})
  case "/api/v2/torrents/files":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _ = json.NewEncoder(w).Encode([]qBittorrentFile{{Index:0, Name:"Film.mkv", Size:1000, Progress:0.2, Priority:1, PieceRange:[]int{0,2}, Availability:0.8}})
  case "/api/v2/torrents/pieceStates":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _, _ = w.Write([]byte("[2,2,1]"))
  default:
   http.NotFound(w,r)
  }
 }))
 defer srv.Close()
 client, err := newQBittorrentClient(srv.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 got, err := client.torrentByHash(context.Background(), hash)
 if err != nil { t.Fatal(err) }
 if got.Hash != hash || got.Progress != 0.2 { t.Fatalf("torrent %+v", got) }
 files, err := client.torrentFiles(context.Background(), hash)
 if err != nil { t.Fatal(err) }
 if len(files) != 1 || files[0].Name != "Film.mkv" || files[0].PieceRange[1] != 2 || files[0].Availability != 0.8 { t.Fatalf("files %+v", files) }
 properties, err := client.torrentProperties(context.Background(), hash)
 if err != nil { t.Fatal(err) }
 if properties.PieceSize != 16384 || properties.TotalSize != 49152 || properties.PiecesNum != 3 { t.Fatalf("properties %+v", properties) }
 states, err := client.torrentPieceStates(context.Background(), hash)
 if err != nil { t.Fatal(err) }
 if filePieceRangeDownloaded(states, files[0]) { t.Fatal("file should not be considered complete while its last piece is downloading") }
 states[2] = 2
 if !filePieceRangeDownloaded(states, files[0]) { t.Fatal("file piece range should be complete") }
}


func TestQBittorrentClientSetsAndVerifiesSequentialAndFirstLastOptions(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 sequential, firstLast := false, false
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:"test-session", Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.1.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, SequentialDownload:sequential, FirstLastPiecePriority:firstLast}})
  case "/api/v2/torrents/toggleSequentialDownload":
   sequential = !sequential
   w.WriteHeader(http.StatusOK)
  case "/api/v2/torrents/toggleFirstLastPiecePrio":
   firstLast = !firstLast
   w.WriteHeader(http.StatusOK)
  default:
   http.NotFound(w, r)
  }
 }))
 defer srv.Close()
 client, err := newQBittorrentClient(srv.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 if err := client.setSequentialDownload(context.Background(), hash, true); err != nil { t.Fatal(err) }
 if err := client.setFirstLastPiecePriority(context.Background(), hash, true); err != nil { t.Fatal(err) }
 if !sequential || !firstLast { t.Fatalf("options not enabled: sequential=%v firstLast=%v", sequential, firstLast) }
 if err := client.setSequentialDownload(context.Background(), hash, false); err != nil { t.Fatal(err) }
 if err := client.setFirstLastPiecePriority(context.Background(), hash, false); err != nil { t.Fatal(err) }
 if sequential || firstLast { t.Fatalf("options not restored: sequential=%v firstLast=%v", sequential, firstLast) }
}


func TestQBittorrentClientAcceptsV52NoContentLoginAndSendsReferer(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 expectedReferer := ""
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  if expectedReferer != "" && r.Header.Get("Referer") != expectedReferer { t.Errorf("referer = %q, want %q", r.Header.Get("Referer"), expectedReferer) }
  switch r.URL.Path {
  case "/api/v2/auth/login":
   http.SetCookie(w, &http.Cookie{Name:"QBT_SID_8080", Value:"new-session", Path:"/"})
   w.WriteHeader(http.StatusNoContent)
  case "/api/v2/app/version":
   if _, err := r.Cookie("QBT_SID_8080"); err != nil { t.Error("missing qBittorrent 5.2 session cookie") }
   _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash}})
  default:
   http.NotFound(w, r)
  }
 }))
 defer srv.Close()
 expectedReferer = srv.URL + "/"
 client, err := newQBittorrentClient(srv.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 got, err := client.torrentByHash(context.Background(), hash)
 if err != nil { t.Fatal(err) }
 if got.Hash != hash { t.Fatalf("torrent %+v", got) }
}


func TestQBittorrentPartialInspectionOnlyPrioritizesFirstAndLastPieces(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 sequential, firstLast := true, false
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:"test-session", Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.1.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, SequentialDownload:sequential, FirstLastPiecePriority:firstLast}})
  case "/api/v2/torrents/toggleSequentialDownload":
   sequential = !sequential
   w.WriteHeader(http.StatusOK)
  case "/api/v2/torrents/toggleFirstLastPiecePrio":
   firstLast = !firstLast
   w.WriteHeader(http.StatusOK)
  default:
   http.NotFound(w, r)
  }
 }))
 defer srv.Close()
 client, err := newQBittorrentClient(srv.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 store := newTorrentOptionStore(t.TempDir())
 if err := client.preparePartialInspection(context.Background(), hash, store); err != nil { t.Fatal(err) }
 if !sequential || !firstLast { t.Fatalf("inspection must preserve sequential mode and enable first/last priority: %v %v", sequential, firstLast) }
 snapshot, ok := store.get(hash)
 if !ok || !snapshot.SequentialDownload || snapshot.FirstLastPiecePriority { t.Fatalf("original settings not preserved: %+v", snapshot) }
 if err := client.restorePartialInspection(context.Background(), hash, store); err != nil { t.Fatal(err) }
 if !sequential || firstLast { t.Fatalf("original settings not restored: %v %v", sequential, firstLast) }
 if _, ok := store.get(hash); ok { t.Fatal("restored snapshot should be cleared") }
}


func TestFilePiecePrefixDownloaded(t *testing.T) {
 file := qBittorrentFile{PieceRange:[]int{4,8}}
 states := []int{0,0,0,0,2,2,1,0,0}
 if !filePiecePrefixDownloaded(states,file,2) { t.Fatal("first two file pieces should be available") }
 if filePiecePrefixDownloaded(states,file,3) { t.Fatal("third file piece is still downloading") }
 states[4] = 1
 if filePiecePrefixDownloaded(states,file,1) { t.Fatal("first file piece is not complete") }
}


func TestQBittorrentClientReauthenticatesAfterExpiredSession(t *testing.T) {
	loginCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			loginCount++
			session := "expired"
			if loginCount > 1 {
				session = "fresh"
			}
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: session, Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			cookie, err := r.Cookie("SID")
			if err != nil || cookie.Value != "fresh" {
				http.Error(w, "session expired", http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash: "abc", Name: "Film"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil {
		t.Fatal(err)
	}
	torrent, err := client.torrentByHash(context.Background(), "abc")
	if err != nil {
		t.Fatal(err)
	}
	if torrent.Hash != "abc" || loginCount != 2 {
		t.Fatalf("torrent=%+v loginCount=%d, want successful re-authentication", torrent, loginCount)
	}
}


func TestQBittorrentRestoreDiscardsSnapshotOnlyWhenTorrentIsDefinitelyGone(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 t.Run("torrent deleted", func(t *testing.T) {
  srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
   switch r.URL.Path {
   case "/api/v2/auth/login":
    _, _ = w.Write([]byte("Ok."))
   case "/api/v2/app/version":
    _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
   case "/api/v2/torrents/info":
    _, _ = w.Write([]byte("[]"))
   default:
    http.NotFound(w, r)
   }
  }))
  defer srv.Close()
  client, err := newQBittorrentClient(srv.URL, "user", "pass")
  if err != nil { t.Fatal(err) }
  store := newTorrentOptionStore(t.TempDir())
  if err := store.put(torrentOptionSnapshot{Hash: hash, FirstLastPiecePriority: true}); err != nil { t.Fatal(err) }
  if err := client.restorePartialInspection(context.Background(), hash, store); err != nil { t.Fatal(err) }
  if _, ok := store.get(hash); ok { t.Fatal("snapshot for a definitely deleted torrent should be removed") }
 })
 t.Run("API unavailable", func(t *testing.T) {
  srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
   switch r.URL.Path {
   case "/api/v2/auth/login":
    _, _ = w.Write([]byte("Ok."))
   case "/api/v2/app/version":
    _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
   case "/api/v2/torrents/info":
    http.Error(w, "temporary failure", http.StatusServiceUnavailable)
   default:
    http.NotFound(w, r)
   }
  }))
  defer srv.Close()
  client, err := newQBittorrentClient(srv.URL, "user", "pass")
  if err != nil { t.Fatal(err) }
  store := newTorrentOptionStore(t.TempDir())
  if err := store.put(torrentOptionSnapshot{Hash: hash, FirstLastPiecePriority: true}); err != nil { t.Fatal(err) }
  if err := client.restorePartialInspection(context.Background(), hash, store); err == nil { t.Fatal("expected transient API error") }
  if _, ok := store.get(hash); !ok { t.Fatal("snapshot must remain when qBittorrent is unavailable") }
 })
}


func TestQBittorrentStateChangeDoesNotReplayToggleAfterExpiredSession(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 loginCount, toggleRequests, appliedToggles := 0, 0, 0
 firstLast := false
 var mu sync.Mutex
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   mu.Lock()
   loginCount++
   session := "expired"
   if loginCount > 1 { session = "fresh" }
   mu.Unlock()
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:session, Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   mu.Lock()
   state := firstLast
   mu.Unlock()
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, FirstLastPiecePriority:state}})
  case "/api/v2/torrents/toggleFirstLastPiecePrio":
   cookie, err := r.Cookie("SID")
   mu.Lock()
   toggleRequests++
   if err == nil && cookie.Value == "fresh" {
    firstLast = !firstLast
    appliedToggles++
   }
   mu.Unlock()
   if err != nil || cookie.Value != "fresh" {
    http.Error(w, "expired session", http.StatusForbidden)
    return
   }
   w.WriteHeader(http.StatusOK)
  default:
   http.NotFound(w, r)
  }
 }))
 defer server.Close()
 client, err := newQBittorrentClient(server.URL, "user", "pass")
 if err != nil { t.Fatal(err) }

 // The first toggle receives 403. It must not be replayed automatically.
 if err := client.setFirstLastPiecePriority(context.Background(), hash, true); err == nil {
  t.Fatal("expected expired-session toggle to be reported without replay")
 }
 mu.Lock()
 state, logins, requests, applied := firstLast, loginCount, toggleRequests, appliedToggles
 mu.Unlock()
 if state || logins != 1 || requests != 1 || applied != 0 {
  t.Fatalf("first attempt state=%v logins=%d requests=%d applied=%d; expected no replay", state, logins, requests, applied)
 }

 // A later reconciliation first re-authenticates and reads the real state,
 // then performs exactly one toggle.
 if err := client.setFirstLastPiecePriority(context.Background(), hash, true); err != nil { t.Fatal(err) }
 mu.Lock()
 state, logins, requests, applied = firstLast, loginCount, toggleRequests, appliedToggles
 mu.Unlock()
 if !state || logins != 2 || requests != 2 || applied != 1 {
  t.Fatalf("reconciled state=%v logins=%d requests=%d applied=%d; expected one toggle after re-auth", state, logins, requests, applied)
 }
}

func TestQBittorrentRestoreKeepsSnapshotAfterPartialNetworkFailure(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 sequential, firstLast := true, true
 failFirstLast := true
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, SequentialDownload:sequential, FirstLastPiecePriority:firstLast}})
  case "/api/v2/torrents/toggleSequentialDownload":
   sequential = !sequential
   w.WriteHeader(http.StatusOK)
  case "/api/v2/torrents/toggleFirstLastPiecePrio":
   if failFirstLast {
    http.Error(w, "temporary network-side failure", http.StatusServiceUnavailable)
    return
   }
   firstLast = !firstLast
   w.WriteHeader(http.StatusOK)
  default:
   http.NotFound(w, r)
  }
 }))
 defer server.Close()
 client, err := newQBittorrentClient(server.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 store := newTorrentOptionStore(t.TempDir())
 if err := store.put(torrentOptionSnapshot{Hash:hash, SequentialDownload:false, FirstLastPiecePriority:false}); err != nil { t.Fatal(err) }

 if err := client.restorePartialInspection(context.Background(), hash, store); err == nil {
  t.Fatal("expected restoration to report the temporary first/last priority failure")
 }
 if sequential || !firstLast {
  t.Fatalf("partial restoration state sequential=%v firstLast=%v", sequential, firstLast)
 }
 if _, ok := store.get(hash); !ok { t.Fatal("snapshot must remain after partial restoration") }

 // The next reconciliation must be safe: it observes the already-restored
 // sequential setting, retries only the outstanding toggle, then clears snapshot.
 failFirstLast = false
 if err := client.restorePartialInspection(context.Background(), hash, store); err != nil { t.Fatal(err) }
 if sequential || firstLast { t.Fatalf("settings were not fully restored: %v %v", sequential, firstLast) }
 if _, ok := store.get(hash); ok { t.Fatal("snapshot should be cleared only after full restoration") }
}


func TestQBittorrentAmbiguousToggleResponseRestoresOriginalStateWithoutDoubleToggle(t *testing.T) {
 const hash = "0123456789abcdef0123456789abcdef01234567"
 sequential, firstLast := false, false
 toggleRequests, appliedToggles := 0, 0
 dropFirstToggleResponse := true
 var stateMu sync.Mutex
 srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  switch r.URL.Path {
  case "/api/v2/auth/login":
   http.SetCookie(w, &http.Cookie{Name:"SID", Value:"session", Path:"/"})
   _, _ = w.Write([]byte("Ok."))
  case "/api/v2/app/version":
   _, _ = w.Write([]byte("v5.2.0"))
  case "/api/v2/app/webapiVersion":
   _, _ = w.Write([]byte("2.0"))
  case "/api/v2/torrents/info":
   stateMu.Lock()
   torrentState := qBittorrentTorrent{Hash:hash, SequentialDownload:sequential, FirstLastPiecePriority:firstLast}
   stateMu.Unlock()
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{torrentState})
  case "/api/v2/torrents/toggleFirstLastPiecePrio":
   stateMu.Lock()
   toggleRequests++
   firstLast = !firstLast
   appliedToggles++
   dropResponse := dropFirstToggleResponse
   if dropFirstToggleResponse {
    dropFirstToggleResponse = false
   }
   stateMu.Unlock()
   if dropResponse {
    hijacker, ok := w.(http.Hijacker)
    if !ok { t.Error("test server does not support connection hijacking"); return }
    conn, _, err := hijacker.Hijack()
    if err != nil { t.Errorf("hijack response: %v", err); return }
    _ = conn.Close()
    return
   }
   w.WriteHeader(http.StatusOK)
  default:
   http.NotFound(w, r)
  }
 }))
 defer srv.Close()

 client, err := newQBittorrentClient(srv.URL, "user", "pass")
 if err != nil { t.Fatal(err) }
 store := newTorrentOptionStore(t.TempDir())

 // The toggle reaches qBittorrent, but the response is lost. The snapshot
 // must survive and the failed preparation must not blindly retry the toggle.
 if err := client.preparePartialInspection(context.Background(), hash, store); err == nil {
  t.Fatal("expected the lost toggle response to be reported as an error")
 }
 stateMu.Lock()
 applied, requests, toggles := firstLast, toggleRequests, appliedToggles
 stateMu.Unlock()
 if !applied { t.Fatal("simulated qBittorrent toggle was not applied") }
 if requests != 1 || toggles != 1 {
  t.Fatalf("preparation blindly retried ambiguous toggle: requests=%d applied=%d", requests, toggles)
 }
 snapshot, ok := store.get(hash)
 if !ok || snapshot.FirstLastPiecePriority {
  t.Fatalf("original settings snapshot was not retained: %+v present=%v", snapshot, ok)
 }

 // Recovery reads the actual remote state, notices the toggle already took
 // effect, restores the user's original setting and only then clears snapshot.
 if err := client.restorePartialInspection(context.Background(), hash, store); err != nil {
  t.Fatal(err)
 }
 stateMu.Lock()
 finalSequential, finalFirstLast := sequential, firstLast
 requests, toggles = toggleRequests, appliedToggles
 stateMu.Unlock()
 if finalSequential || finalFirstLast {
  t.Fatalf("original qBittorrent settings were not restored: sequential=%v firstLast=%v", finalSequential, finalFirstLast)
 }
 if requests != 2 || toggles != 2 {
  t.Fatalf("unexpected toggle count after restoration: requests=%d applied=%d", requests, toggles)
 }
 if _, ok := store.get(hash); ok {
  t.Fatal("snapshot must be removed after successful restoration")
 }
}


func TestQBittorrentRequiresSupportedWebAPIVersion(t *testing.T) {
	for _, tc := range []struct {
		name string
		version string
		wantErr bool
	}{
		{name: "supported 2.0", version: "2.0"},
		{name: "supported patch version", version: "2.1.3"},
		{name: "old API", version: "1.9", wantErr: true},
		{name: "malformed API", version: "v2", wantErr: true},
		{name: "empty API", version: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v2/auth/login":
					_, _ = w.Write([]byte("Ok."))
				case "/api/v2/app/version":
					_, _ = w.Write([]byte("v5.1.0"))
				case "/api/v2/app/webapiVersion":
					_, _ = w.Write([]byte(tc.version))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			client, err := newQBittorrentClient(srv.URL, "user", "pass")
			if err != nil { t.Fatal(err) }
			err = client.ensureLogin(context.Background())
			if (err != nil) != tc.wantErr { t.Fatalf("ensureLogin error = %v, wantErr %v", err, tc.wantErr) }
			if tc.wantErr && client.loggedIn { t.Fatal("client marked logged in with unsupported API") }
			if !tc.wantErr && (!client.loggedIn || client.webAPIVersion != tc.version) {
				t.Fatalf("API version not retained: loggedIn=%v version=%q", client.loggedIn, client.webAPIVersion)
			}
		})
	}
}

func TestValidateQBittorrentWebAPIVersionRejectsMalformedComponents(t *testing.T) {
	for _, version := range []string{"2", "2.", "2.x", "2.0.0.1", "-1.0", "  "} {
		if err := validateQBittorrentWebAPIVersion(version); err == nil {
			t.Errorf("version %q unexpectedly accepted", version)
		}
	}
}


func TestQBittorrentClientSerializesConcurrentAuthenticatedRequests(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"
	var mu sync.Mutex
	active, maxActive := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "session", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte("v5.2.0"))
		case "/api/v2/app/webapiVersion":
			_, _ = w.Write([]byte("2.0"))
		case "/api/v2/torrents/info":
			mu.Lock()
			active++
			if active > maxActive { maxActive = active }
			concurrent := active > 1
			mu.Unlock()
			if concurrent {
				http.Error(w, "concurrent API request", http.StatusForbidden)
			} else {
				time.Sleep(10 * time.Millisecond)
				_ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash: hash, Name: "Film"}})
			}
			mu.Lock()
			active--
			mu.Unlock()
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := newQBittorrentClient(server.URL, "user", "pass")
	if err != nil { t.Fatal(err) }
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			torrent, err := client.torrentByHash(context.Background(), hash)
			if err == nil && torrent.Hash != hash { err = fmt.Errorf("unexpected torrent hash %q", torrent.Hash) }
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil { t.Fatalf("concurrent torrent lookup failed: %v", err) }
	}
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 1 { t.Fatalf("maximum concurrent authenticated requests = %d, want 1", maxActive) }
}
