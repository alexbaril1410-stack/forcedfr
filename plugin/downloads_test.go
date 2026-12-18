package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMatchGrabUsesExactHolyArrsDownloadID(t *testing.T) {
	rows:=[]holyArrsDownload{
		{ID:8,TitleID:42,Title:"Film",Protocol:"torrent",DownloaderID:2,Hash:"abc",Active:true},
		{ID:9,TitleID:42,Title:"Film",Protocol:"torrent",DownloaderID:2,Hash:"def",Active:true},
		{ID:10,TitleID:99,Title:"Autre",Protocol:"torrent",DownloaderID:2,Hash:"ghi",Active:true},
	}
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ _=json.NewEncoder(w).Encode(map[string]any{"downloads":rows}) }))
	defer server.Close()
	client,err:=newHolyArrsClient(server.URL,"hap_test");if err!=nil { t.Fatal(err) }
	payload:=json.RawMessage(`{"movie":{"id":42},"data":{"download_id":9,"slot_ids":[7]}}`)
	got,err:=client.matchGrab(context.Background(),payload);if err!=nil { t.Fatal(err) }
	if got.ID!=9 || got.Hash!="def" { t.Fatalf("matched %+v",got) }
}

func TestMatchGrabRejectsMissingOrMismatchedDownloadID(t *testing.T) {
	rows:=[]holyArrsDownload{{ID:8,TitleID:42,Protocol:"torrent",DownloaderID:2,Hash:"abc",Active:true}}
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ _=json.NewEncoder(w).Encode(map[string]any{"downloads":rows}) }))
	defer server.Close()
	client,err:=newHolyArrsClient(server.URL,"hap_test");if err!=nil { t.Fatal(err) }
	if _,err:=client.matchGrab(context.Background(),json.RawMessage(`{"movie":{"id":42},"data":{}}`));err==nil { t.Fatal("missing download_id accepted") }
	if _,err:=client.matchGrab(context.Background(),json.RawMessage(`{"movie":{"id":42},"data":{"download_id":9}}`));err==nil { t.Fatal("unknown download_id accepted") }
	if _,err:=client.matchGrab(context.Background(),json.RawMessage(`{"movie":{"id":99},"data":{"download_id":8}}`));err==nil { t.Fatal("mismatched title id accepted") }
}

func TestGrabPayloadReadsTitleIDFromShowOrData(t *testing.T) {
	var show holyArrsGrabPayload
	if err:=json.Unmarshal([]byte(`{"show":{"id":51}}`),&show);err!=nil { t.Fatal(err) }
	if show.titleID()!=51 { t.Fatalf("show title id=%d",show.titleID()) }
	var data holyArrsGrabPayload
	if err:=json.Unmarshal([]byte(`{"data":{"title_id":52}}`),&data);err!=nil { t.Fatal(err) }
	if data.titleID()!=52 { t.Fatalf("data title id=%d",data.titleID()) }
}
