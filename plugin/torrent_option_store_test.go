package main

import (
 "testing"
 "time"
)

func TestTorrentOptionStorePersistsOriginalSettings(t *testing.T) {
 dir:=t.TempDir()
 store:=newTorrentOptionStore(dir)
 row:=torrentOptionSnapshot{Hash:"ABC123",SequentialDownload:true,FirstLastPiecePriority:false,CapturedAt:time.Now().UTC()}
 if err:=store.put(row);err!=nil{t.Fatal(err)}
 // A later observation must not overwrite the original values.
 if err:=store.put(torrentOptionSnapshot{Hash:"abc123",SequentialDownload:false,FirstLastPiecePriority:true});err!=nil{t.Fatal(err)}
 reloaded:=newTorrentOptionStore(dir)
 if err:=reloaded.load();err!=nil{t.Fatal(err)}
 got,ok:=reloaded.get("abc123")
 if !ok || !got.SequentialDownload || got.FirstLastPiecePriority {t.Fatalf("snapshot %+v, exists=%v",got,ok)}
 if err:=reloaded.remove("ABC123");err!=nil{t.Fatal(err)}
 if _,ok:=reloaded.get("abc123");ok{t.Fatal("snapshot should be removed")}
}
