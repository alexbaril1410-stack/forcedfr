package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMigrateLegacyTorrentOptionSnapshotsToHolyArrsIDs(t *testing.T) {
	dir:=t.TempDir();legacyPath:=filepath.Join(dir,"torrent-options.json")
	legacy:=[]legacyTorrentOptionSnapshot{{Hash:"abc123",FirstLastPiecePriority:false,SequentialDownload:true,CapturedAt:time.Now().UTC()}}
	raw,err:=json.Marshal(legacy);if err!=nil { t.Fatal(err) };if err:=os.WriteFile(legacyPath,raw,0o600);err!=nil { t.Fatal(err) }
	inspections:=newInspectionStore(dir);if err:=inspections.load();err!=nil { t.Fatal(err) }
	if err:=inspections.put(inspectionRecord{EventID:1,DownloadID:42,Hash:"abc123",Status:"metadata_ready"});err!=nil { t.Fatal(err) }
	store:=newPieceOrderStore(dir);if err:=migrateLegacyTorrentOptionSnapshots(dir,store,inspections);err!=nil { t.Fatal(err) }
	got,ok:=store.get(42);if !ok || got.FirstLast || !got.Sequential { t.Fatalf("snapshot=%+v found=%v",got,ok) }
	if _,err:=os.Stat(legacyPath);!os.IsNotExist(err) { t.Fatalf("legacy file still exists: %v",err) }
	if _,err:=os.Stat(legacyPath+".migrated");err!=nil { t.Fatalf("migrated archive missing: %v",err) }
}

func TestMigrateLegacySnapshotsKeepsUnmatchedFileForReview(t *testing.T) {
	dir:=t.TempDir();legacyPath:=filepath.Join(dir,"torrent-options.json")
	raw,_:=json.Marshal([]legacyTorrentOptionSnapshot{{Hash:"not-present"}});if err:=os.WriteFile(legacyPath,raw,0o600);err!=nil { t.Fatal(err) }
	inspections:=newInspectionStore(dir);if err:=inspections.load();err!=nil { t.Fatal(err) }
	if err:=migrateLegacyTorrentOptionSnapshots(dir,newPieceOrderStore(dir),inspections);err==nil { t.Fatal("unmatched legacy snapshot should be reported") }
	if _,err:=os.Stat(legacyPath);err!=nil { t.Fatalf("legacy snapshot file must be retained: %v",err) }
}
