package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// migrateLegacyTorrentOptionSnapshots converts 0.1.4 qBittorrent snapshots
// into HolyArrs download-id snapshots before the direct client is retired.
type legacyTorrentOptionSnapshot struct { Hash string `json:"hash"`; SequentialDownload bool `json:"sequential_download"`; FirstLastPiecePriority bool `json:"first_last_piece_priority"`; CapturedAt time.Time `json:"captured_at"` }

func migrateLegacyTorrentOptionSnapshots(ctx context.Context,api *holyArrsClient,dataDir string,store *pieceOrderStore) error {
	if api==nil || store==nil || strings.TrimSpace(dataDir)=="" { return fmt.Errorf("legacy snapshot migration is not configured") }
	legacyPath:=filepath.Join(dataDir,"torrent-options.json")
	raw,err:=os.ReadFile(legacyPath);if os.IsNotExist(err) { return nil };if err!=nil { return err }
	var legacy []legacyTorrentOptionSnapshot;if err:=json.Unmarshal(raw,&legacy);err!=nil { return fmt.Errorf("decode legacy qBittorrent snapshots: %w",err) };if len(legacy)==0 { return os.Rename(legacyPath,legacyPath+".migrated") }
	rows,err:=api.downloads(ctx);if err!=nil { return fmt.Errorf("read HolyArrs downloads for legacy snapshot migration: %w",err) }
	byHash:=make(map[string]holyArrsDownload,len(rows));for _,row:=range rows { if row.Hash!="" { byHash[strings.ToLower(row.Hash)]=row } }
	var unresolved []string
	for _,snapshot:=range legacy { row,ok:=byHash[strings.ToLower(snapshot.Hash)];if !ok || row.ID<=0 { unresolved=append(unresolved,snapshot.Hash);continue };
		if err:=store.put(pieceOrderSnapshot{DownloadID:row.ID,FirstLast:snapshot.FirstLastPiecePriority,Sequential:snapshot.SequentialDownload,CapturedAt:snapshot.CapturedAt});err!=nil { return fmt.Errorf("migrate piece-order snapshot for download %d: %w",row.ID,err) }
	}
	if len(unresolved)>0 { return fmt.Errorf("%d legacy snapshot(s) could not be associated with an active HolyArrs download; retaining the legacy file for manual review",len(unresolved)) }
	if err:=os.Rename(legacyPath,legacyPath+".migrated");err!=nil { return fmt.Errorf("archive migrated legacy snapshot file: %w",err) };return nil
}
