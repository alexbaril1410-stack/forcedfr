package main

import (
		"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// migrateLegacyTorrentOptionSnapshots converts old torrent-option snapshots
// when a saved inspection provides the legacy hash-to-download-ID association.
type legacyTorrentOptionSnapshot struct { Hash string `json:"hash"`; SequentialDownload bool `json:"sequential_download"`; FirstLastPiecePriority bool `json:"first_last_piece_priority"`; CapturedAt time.Time `json:"captured_at"` }

func migrateLegacyTorrentOptionSnapshots(dataDir string,store *pieceOrderStore,inspections *inspectionStore) error {
	if store==nil || inspections==nil || strings.TrimSpace(dataDir)=="" { return fmt.Errorf("legacy snapshot migration is not configured") }
	legacyPath:=filepath.Join(dataDir,"torrent-options.json")
	raw,err:=os.ReadFile(legacyPath);if os.IsNotExist(err) { return nil };if err!=nil { return err }
	var legacy []legacyTorrentOptionSnapshot;if err:=json.Unmarshal(raw,&legacy);err!=nil { return fmt.Errorf("decode legacy qBittorrent snapshots: %w",err) };if len(legacy)==0 { return os.Rename(legacyPath,legacyPath+".migrated") }
	byHash:=make(map[string]int64)
	for _,record:=range inspections.list() { if record.Hash!="" && record.DownloadID>0 { byHash[strings.ToLower(record.Hash)]=record.DownloadID } }
	var unresolved []string
	for _,snapshot:=range legacy { id,ok:=byHash[strings.ToLower(snapshot.Hash)];if !ok || id<=0 { unresolved=append(unresolved,snapshot.Hash);continue }
		if err:=store.put(pieceOrderSnapshot{DownloadID:id,FirstLast:snapshot.FirstLastPiecePriority,Sequential:snapshot.SequentialDownload,CapturedAt:snapshot.CapturedAt});err!=nil { return fmt.Errorf("migrate piece-order snapshot for download %d: %w",id,err) }
	}
	if len(unresolved)>0 { return fmt.Errorf("%d legacy snapshot(s) could not be associated with a saved HolyArrs download ID; retaining the legacy file for manual review",len(unresolved)) }
	if err:=os.Rename(legacyPath,legacyPath+".migrated");err!=nil { return fmt.Errorf("archive migrated legacy snapshot file: %w",err) };return nil
}
