package main

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "testing"
)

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
  case "/api/v2/torrents/info":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _ = json.NewEncoder(w).Encode([]qBittorrentTorrent{{Hash:hash, Name:"Test torrent", Progress:0.2}})
  case "/api/v2/torrents/files":
   if _, err := r.Cookie("SID"); err != nil { t.Fatal("missing session cookie") }
   _ = json.NewEncoder(w).Encode([]qBittorrentFile{{Index:0, Name:"Film.mkv", Size:1000, Progress:0.2, Priority:1, PieceRange:[]int{0,12}}})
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
 if len(files) != 1 || files[0].Name != "Film.mkv" || files[0].PieceRange[1] != 12 { t.Fatalf("files %+v", files) }
}
