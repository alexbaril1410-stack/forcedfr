package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEventCheckpointPersistsAndSkipsOlderIDs(t *testing.T) {
	dir:=t.TempDir();state:=newEventState(dir);if err:=state.load();err!=nil { t.Fatal(err) }
	if err:=state.commit(42);err!=nil { t.Fatal(err) };if err:=state.commit(41);err!=nil { t.Fatal(err) };if state.last()!=42 { t.Fatalf("last id=%d",state.last()) }
	reloaded:=newEventState(dir);if err:=reloaded.load();err!=nil { t.Fatal(err) };if reloaded.last()!=42 { t.Fatalf("reloaded id=%d",reloaded.last()) }
	if _,err:=os.Stat(filepath.Join(dir,"event-checkpoint.json"));err!=nil { t.Fatal(err) }
}

func TestMissedEventPayload(t *testing.T) {
	var got missedPayload;if err:=json.Unmarshal(json.RawMessage(`{"after":123}`),&got);err!=nil { t.Fatal(err) };if got.After!=123 { t.Fatalf("after=%d",got.After) }
}

func TestMissedEventReconciliationMarkerPersistsUntilCleared(t *testing.T) {
	dir:=t.TempDir();state:=newEventState(dir);if err:=state.load();err!=nil { t.Fatal(err) };if err:=state.commit(1500);err!=nil { t.Fatal(err) };if err:=state.markMissed(499);err!=nil { t.Fatal(err) }
	restarted:=newEventState(dir);if err:=restarted.load();err!=nil { t.Fatal(err) };required,after:=restarted.reconciliationRequired();if !required||after!=499||restarted.last()!=1500 { t.Fatalf("required=%v after=%d last=%d",required,after,restarted.last()) }
	if err:=restarted.clearMissed();err!=nil { t.Fatal(err) };final:=newEventState(dir);if err:=final.load();err!=nil { t.Fatal(err) };required,after=final.reconciliationRequired();if required||after!=0 { t.Fatalf("cleared required=%v after=%d",required,after) }
}

func TestMissedEventReaderSchedulesDurableReconciliation(t *testing.T) {
	dir:=t.TempDir();state:=newEventState(dir);if err:=state.load();err!=nil { t.Fatal(err) }
	input:=strings.NewReader(`{"event":"missed","payload":{"after":987}}`)
	readHolyArrsPluginEvents(context.Background(),input,state,nil,newPendingGrabStore(dir),nil,newInspectionStore(dir),newPieceOrderStore(dir))
	required,after:=state.reconciliationRequired();if !required||after!=987 { t.Fatalf("missed marker required=%v after=%d",required,after) }
}

func TestGrabRemainsPendingWhenHolyArrsAPIUnavailable(t *testing.T) {
	dir:=t.TempDir();state:=newEventState(dir);if err:=state.load();err!=nil { t.Fatal(err) };pending:=newPendingGrabStore(dir);if err:=pending.load();err!=nil { t.Fatal(err) }
	inspections:=newInspectionStore(dir);if err:=inspections.load();err!=nil { t.Fatal(err) }
	event:=pluginEvent{Event:"download.grab",ID:77,Payload:json.RawMessage(`{"movie":{"id":123},"data":{"download_id":55}}`)}
	encoded,err:=json.Marshal(event);if err!=nil { t.Fatal(err) }
	readHolyArrsPluginEvents(context.Background(),strings.NewReader(string(encoded)),state,nil,pending,nil,inspections,newPieceOrderStore(dir))
	queued:=pending.list();if len(queued)!=1||queued[0].ID!=event.ID { t.Fatalf("grab should remain durably pending: %+v",queued) }
	if state.last()!=event.ID { t.Fatalf("event checkpoint=%d, want %d",state.last(),event.ID) }
	if _,ok:=inspections.get(holyArrsDownloadKey(55));ok { t.Fatal("no inspection should be persisted while HolyArrs API is unavailable") }
}

func TestInvalidGrabWithoutNativeDownloadIDIsNotQueued(t *testing.T) {
	dir:=t.TempDir();state:=newEventState(dir);if err:=state.load();err!=nil { t.Fatal(err) };pending:=newPendingGrabStore(dir)
	event:=pluginEvent{Event:"download.grab",ID:88,Payload:json.RawMessage(`{"movie":{"id":123}}`)};encoded,err:=json.Marshal(event);if err!=nil { t.Fatal(err) }
	readHolyArrsPluginEvents(context.Background(),strings.NewReader(string(encoded)),state,nil,pending,nil,newInspectionStore(dir),newPieceOrderStore(dir))
	if len(pending.list())!=0 { t.Fatalf("invalid grab was queued: %+v",pending.list()) };if state.last()!=event.ID { t.Fatalf("checkpoint=%d, want %d",state.last(),event.ID) }
}
