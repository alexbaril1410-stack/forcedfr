package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHolyArrsDownloadInspectionEndpoints(t *testing.T) {
	var pieceOrder holyArrsPieceOrder
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		if r.Header.Get("Authorization")!="Bearer plugin-token" { t.Errorf("authorization=%q",r.Header.Get("Authorization")) }
		switch r.Method+" "+r.URL.Path {
		case "GET /api/v1/downloads/42/detail":
			_ = json.NewEncoder(w).Encode(map[string]any{"downloader":"qBittorrent","torrent":map[string]any{"size":1000,"downloaded":200,"save_path":"/data/downloads/Film"}})
		case "GET /api/v1/downloads/42/files":
			_ = json.NewEncoder(w).Encode(map[string]any{"files":[]any{map[string]any{"index":0,"name":"Film.mkv","size":1000,"progress":0.2,"priority":1}}})
		case "GET /api/v1/downloads/42/piece-order":
			_ = json.NewEncoder(w).Encode(pieceOrder)
		case "PUT /api/v1/downloads/42/piece-order":
			var body map[string]bool
			if err:=json.NewDecoder(r.Body).Decode(&body);err!=nil { t.Fatal(err) }
			if body["first_last"] { pieceOrder.FirstLast=true }
			if value,ok:=body["sequential"];ok { pieceOrder.Sequential=value }
			_ = json.NewEncoder(w).Encode(pieceOrder)
		default:
			t.Errorf("unexpected request %s %s",r.Method,r.URL.Path)
			http.NotFound(w,r)
		}
	}))
	defer server.Close()
	client,err:=newHolyArrsClient(server.URL,"plugin-token");if err!=nil { t.Fatal(err) }
	detail,err:=client.downloadDetail(context.Background(),42);if err!=nil { t.Fatal(err) }
	if detail.Torrent==nil || detail.Torrent.SavePath!="/data/downloads/Film" || detail.Torrent.Downloaded!=200 { t.Fatalf("detail=%+v",detail) }
	files,err:=client.downloadFiles(context.Background(),42);if err!=nil { t.Fatal(err) }
	if len(files)!=1 || files[0].Name!="Film.mkv" || files[0].Progress!=0.2 { t.Fatalf("files=%+v",files) }
	first:=true
	order,err:=client.setPieceOrder(context.Background(),42,&first,nil);if err!=nil { t.Fatal(err) }
	if !order.FirstLast { t.Fatalf("piece order=%+v",order) }
	order,err=client.pieceOrder(context.Background(),42);if err!=nil || !order.FirstLast { t.Fatalf("piece order read=%+v err=%v",order,err) }
}

func TestHolyArrsPieceOrderUnsupportedIsDistinguishable(t *testing.T) {
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){ w.WriteHeader(http.StatusConflict) }))
	defer server.Close()
	client,err:=newHolyArrsClient(server.URL,"plugin-token");if err!=nil { t.Fatal(err) }
	_,err=client.pieceOrder(context.Background(),42)
	var apiErr *holyArrsAPIError
	if !errors.As(err,&apiErr) || apiErr.StatusCode!=http.StatusConflict { t.Fatalf("error=%v, want typed HTTP 409",err) }
}

func TestHolyArrsDownloadEndpointsRejectInvalidIDs(t *testing.T) {
	client,err:=newHolyArrsClient("http://127.0.0.1:8080","plugin-token");if err!=nil { t.Fatal(err) }
	if _,err:=client.downloadDetail(context.Background(),0);err==nil { t.Fatal("zero download id accepted") }
	if _,err:=client.downloadFiles(context.Background(),-1);err==nil { t.Fatal("negative download id accepted") }
	if _,err:=client.setPieceOrder(context.Background(),42,nil,nil);err==nil { t.Fatal("empty piece-order request accepted") }
}
