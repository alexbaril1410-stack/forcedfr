package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMigrateLegacyTorrentOptionSnapshotsToHolyArrsIDs(t *testing.T) {
	dir:=t.TempDir();legacyPath:=filepath.Join(dir,"torrent-options.json")
	legacy:=[]legacyTorrentOptionSnapshot{{Hash:"abc123",FirstLastPiecePriority:false,SequentialDownload:true,CapturedAt:time.Now().UTC()}}
	raw,err:=json.Marshal(legacy);if err!=nil { t.Fatal(err) };if err:=os.WriteFile(legacyPath,raw,0o600);err!=nil { t.Fatal(err) }
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ _=json.NewEncoder(w).Encode(map[string]any{"downloads":[]any{map[string]any{"id":42,"hash":"abc123","active":true,"protocol":"torrent"}}}) }))
	defer server.Close();api,err:=newHolyArrsClient(server.URL,"token");if err!=nil { t.Fatal(err) }
	store:=newPieceOrderStore(dir);if err:=migrateLegacyTorrentOptionSnapshots(context.Background(),api,dir,store);err!=nil { t.Fatal(err) }
	got,ok:=store.get(42);if !ok || got.FirstLast || !got.Sequential { t.Fatalf("snapshot=%+v found=%v",got,ok) }
	if _,err:=os.Stat(legacyPath);!os.IsNotExist(err) { t.Fatalf("legacy file still exists: %v",err) }
	if _,err:=os.Stat(legacyPath+".migrated");err!=nil { t.Fatalf("migrated archive missing: %v",err) }
}

func TestMigrateLegacySnapshotsKeepsUnmatchedFileForReview(t *testing.T) {
	dir:=t.TempDir();legacyPath:=filepath.Join(dir,"torrent-options.json")
	raw,_:=json.Marshal([]legacyTorrentOptionSnapshot{{Hash:"not-present"}});if err:=os.WriteFile(legacyPath,raw,0o600);err!=nil { t.Fatal(err) }
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ _=json.NewEncoder(w).Encode(map[string]any{"downloads":[]any{}}) }));defer server.Close()
	api,err:=newHolyArrsClient(server.URL,"token");if err!=nil { t.Fatal(err) }
	if err:=migrateLegacyTorrentOptionSnapshots(context.Background(),api,dir,newPieceOrderStore(dir));err==nil { t.Fatal("unmatched legacy snapshot should be reported") }
	if _,err:=os.Stat(legacyPath);err!=nil { t.Fatalf("legacy snapshot file must be retained: %v",err) }
}
