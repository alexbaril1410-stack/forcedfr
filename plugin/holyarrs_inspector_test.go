package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestHolyArrsGrabInspectsForcedSubtitlesAndRestoresPieceOrder(t *testing.T) {
	t.Setenv("HOLYARRS_PLUGIN_SETTING_REQUIRED_FORCED_SUBTITLE_LANGUAGES","fra")
	t.Setenv("HOLYARRS_PLUGIN_SETTING_DECISION_MODE","observe")
	root:=t.TempDir()
	videoTrack:=ebmlElementBytes(0xAE,ebmlElementBytes(0x83,[]byte{1}),ebmlElementBytes(0x86,[]byte("V_MPEG4/ISO/AVC")))
	subtitleTrack:=ebmlElementBytes(0xAE,ebmlElementBytes(0x83,[]byte{17}),ebmlElementBytes(0x86,[]byte("S_TEXT/UTF8")),ebmlElementBytes(0x22B59C,[]byte("fra")),ebmlElementBytes(0x55AA,[]byte{1}))
	tracks:=ebmlElementBytes(0x1654AE6B,append(videoTrack,subtitleTrack...))
	segment:=append([]byte{0x18,0x53,0x80,0x67,0xFF},tracks...)
	media:=append(ebmlElementBytes(0x1A45DFA3),segment...)
	if err:=os.WriteFile(filepath.Join(root,"Film.mkv"),media,0o600);err!=nil { t.Fatal(err) }
	firstLast:=false
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		if r.Header.Get("Authorization")!="Bearer test-token" { t.Errorf("missing plugin bearer token") }
		switch r.Method+" "+r.URL.Path {
		case "GET /api/v1/downloads/view":
			_ = json.NewEncoder(w).Encode(map[string]any{"downloads":[]any{map[string]any{"id":42,"title_id":7,"title":"Film","name":"Film.2026.1080p","protocol":"torrent","downloader_id":3,"hash":"migration-only","active":true,"state":"downloading"}}})
		case "GET /api/v1/titles/7":
			_ = json.NewEncoder(w).Encode(holyArrsTitleMetadata{ID:7,Kind:"movie",Name:"Film"})
		case "GET /api/v1/downloads/42/detail":
			_ = json.NewEncoder(w).Encode(map[string]any{"downloader":"test-downloader","torrent":map[string]any{"size":len(media),"downloaded":len(media),"save_path":root}})
		case "GET /api/v1/downloads/42/files":
			_ = json.NewEncoder(w).Encode(map[string]any{"files":[]any{map[string]any{"index":0,"name":"Film.mkv","size":len(media),"progress":1.0,"priority":1}}})
		case "GET /api/v1/downloads/42/piece-order":
			_ = json.NewEncoder(w).Encode(holyArrsPieceOrder{FirstLast:firstLast,Sequential:false})
		case "PUT /api/v1/downloads/42/piece-order":
			var body map[string]bool;if err:=json.NewDecoder(r.Body).Decode(&body);err!=nil { t.Fatal(err) };if _,changed:=body["sequential"];changed { t.Error("plugin must not modify or restore sequential mode") };firstLast=body["first_last"]
			_ = json.NewEncoder(w).Encode(holyArrsPieceOrder{FirstLast:firstLast,Sequential:false})
		default:
			t.Errorf("unexpected request %s %s",r.Method,r.URL.Path);http.NotFound(w,r)
		}
	}))
	defer server.Close()
	api,err:=newHolyArrsClient(server.URL,"test-token");if err!=nil { t.Fatal(err) }
	dataDir:=t.TempDir();inspections:=newInspectionStore(dataDir);if err:=inspections.load();err!=nil { t.Fatal(err) }
	pieceOrders:=newPieceOrderStore(dataDir);if err:=pieceOrders.load();err!=nil { t.Fatal(err) }
	event:=pluginEvent{Event:"download.grab",ID:501,Payload:json.RawMessage(`{"movie":{"id":7},"data":{"download_id":42}}`)}
	if err:=handleHolyArrsGrab(context.Background(),event,api,[]string{root},inspections,pieceOrders);err!=nil { t.Fatal(err) }
	record,ok:=inspections.get(holyArrsDownloadKey(42));if !ok { t.Fatal("inspection record was not persisted") }
	if record.Status!="metadata_ready" || record.Decision!=decisionPass { t.Fatalf("inspection=%+v, want metadata_ready/PASS",record) }
	if len(record.Metadata.Tracks)!=2 { t.Fatalf("tracks=%+v, want video and subtitle only",record.Metadata.Tracks) }
	if firstLast { t.Fatal("original first/last piece state was not restored") }
	if len(pieceOrders.list())!=0 { t.Fatalf("piece-order snapshots were not cleaned up: %+v",pieceOrders.list()) }
}
