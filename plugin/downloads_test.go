package main

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "testing"
)
func TestMatchGrabUsesTitleIDAndRefusesAmbiguousMatches(t *testing.T) {
 rows := []holyArrsDownload{
  {ID: 8, TitleID: 42, Title: "Film", Protocol: "torrent", DownloaderID: 2, Hash: "abc", Active: true},
  {ID: 9, TitleID: 99, Title: "Autre", Protocol: "torrent", DownloaderID: 2, Hash: "def", Active: true},
 }
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  _ = json.NewEncoder(w).Encode(map[string]any{"downloads": rows})
 }))
 defer server.Close()
 client, err := newHolyArrsClient(server.URL, "hap_test")
 if err != nil { t.Fatal(err) }
 payload := json.RawMessage(`{"movie":{"id":42},"data":{"slot_ids":[7]}}`)
 got, err := client.matchGrab(context.Background(), payload)
 if err != nil { t.Fatal(err) }
 if got.ID != 8 || got.Hash != "abc" { t.Fatalf("matched %+v", got) }
 rows = append(rows, holyArrsDownload{ID: 10, TitleID: 42, Protocol: "torrent", DownloaderID: 2, Hash: "ghi", Active: true})
 if _, err := client.matchGrab(context.Background(), payload); err == nil { t.Fatal("expected ambiguous match to be rejected") }
}
func TestGrabPayloadReadsTitleIDFromShowOrData(t *testing.T) {
 var show holyArrsGrabPayload
 if err := json.Unmarshal([]byte(`{"show":{"id":51}}`), &show); err != nil { t.Fatal(err) }
 if show.titleID() != 51 { t.Fatalf("show title id = %d", show.titleID()) }
 var data holyArrsGrabPayload
 if err := json.Unmarshal([]byte(`{"data":{"title_id":52}}`), &data); err != nil { t.Fatal(err) }
 if data.titleID() != 52 { t.Fatalf("data title id = %d", data.titleID()) }
}


func TestMatchGrabUsesSlotIDsForShowPacks(t *testing.T) {
 rows := []holyArrsDownload{
  {ID: 21, TitleID: 77, Protocol: "torrent", DownloaderID: 2, Hash: "hash-one", Active: true,
   Episodes: []struct { SlotID int64 `json:"slot_id"` }{{SlotID: 101}}},
  {ID: 22, TitleID: 77, Protocol: "torrent", DownloaderID: 2, Hash: "hash-two", Active: true,
   Episodes: []struct { SlotID int64 `json:"slot_id"` }{{SlotID: 202}}},
 }
 server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
  _ = json.NewEncoder(w).Encode(map[string]any{"downloads": rows})
 }))
 defer server.Close()
 client, err := newHolyArrsClient(server.URL, "hap_test")
 if err != nil { t.Fatal(err) }
 payload := json.RawMessage(`{"show":{"id":77},"data":{"slot_ids":[202]}}`)
 got, err := client.matchGrab(context.Background(), payload)
 if err != nil { t.Fatal(err) }
 if got.ID != 22 { t.Fatalf("matched download id = %d, want 22", got.ID) }
}
