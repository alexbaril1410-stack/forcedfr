package main

import (
	"testing"
	"time"
)

func TestPieceOrderStorePersistsAndRestoresOriginalState(t *testing.T) {
	dir:=t.TempDir();store:=newPieceOrderStore(dir)
	snapshot:=pieceOrderSnapshot{DownloadID:42,FirstLast:false,Sequential:true,CapturedAt:time.Now().UTC()}
	if err:=store.put(snapshot);err!=nil { t.Fatal(err) }
	reloaded:=newPieceOrderStore(dir);if err:=reloaded.load();err!=nil { t.Fatal(err) }
	got,ok:=reloaded.get(42);if !ok || got.FirstLast || !got.Sequential { t.Fatalf("snapshot=%+v found=%v",got,ok) }
	if err:=reloaded.remove(42);err!=nil { t.Fatal(err) }
	if _,ok:=reloaded.get(42);ok { t.Fatal("snapshot was not removed") }
}

func TestPieceOrderStoreKeepsSnapshotsSorted(t *testing.T) {
	store:=newPieceOrderStore(t.TempDir())
	for _,id:=range []int64{9,2,5} { if err:=store.put(pieceOrderSnapshot{DownloadID:id});err!=nil { t.Fatal(err) } }
	items:=store.list();if len(items)!=3 || items[0].DownloadID!=2 || items[1].DownloadID!=5 || items[2].DownloadID!=9 { t.Fatalf("snapshots=%+v",items) }
}
