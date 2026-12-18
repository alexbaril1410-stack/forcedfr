package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
)

// holyArrsAPIError preserves the HTTP status so callers can distinguish an
// unsupported downloader capability (409) from a transient API failure.
type holyArrsAPIError struct { StatusCode int }
func (e *holyArrsAPIError) Error() string { return fmt.Sprintf("HolyArrs API returned HTTP %d", e.StatusCode) }

type holyArrsTorrentDetail struct {
	Size int64 `json:"size"`
	Downloaded int64 `json:"downloaded"`
	SavePath string `json:"save_path"`
}
type holyArrsDownloadDetail struct {
	Downloader string `json:"downloader"`
	Torrent *holyArrsTorrentDetail `json:"torrent,omitempty"`
	TorrentErr string `json:"torrent_error,omitempty"`
}
type holyArrsTorrentFile struct {
	Index int `json:"index"`
	Name string `json:"name"`
	Size int64 `json:"size"`
	Progress float64 `json:"progress"`
	Priority int `json:"priority"`
}
type holyArrsTorrentFiles struct { Files []holyArrsTorrentFile `json:"files"` }
type holyArrsPieceOrder struct {
	FirstLast bool `json:"first_last"`
	Sequential bool `json:"sequential"`
}

func validDownloadID(id int64) (string,error) {
	if id <= 0 { return "", fmt.Errorf("invalid HolyArrs download id") }
	return strconv.FormatInt(id,10),nil
}

func (c *holyArrsClient) downloadDetail(ctx context.Context, id int64) (holyArrsDownloadDetail,error) {
	value,err:=validDownloadID(id); if err!=nil { return holyArrsDownloadDetail{},err }
	body,err:=c.get(ctx,"/api/v1/downloads/"+value+"/detail"); if err!=nil { return holyArrsDownloadDetail{},err }
	var result holyArrsDownloadDetail
	if err:=json.Unmarshal(body,&result); err!=nil { return holyArrsDownloadDetail{},fmt.Errorf("decode HolyArrs download detail: %w",err) }
	return result,nil
}

func (c *holyArrsClient) downloadFiles(ctx context.Context, id int64) ([]holyArrsTorrentFile,error) {
	value,err:=validDownloadID(id); if err!=nil { return nil,err }
	body,err:=c.get(ctx,"/api/v1/downloads/"+value+"/files"); if err!=nil { return nil,err }
	var result holyArrsTorrentFiles
	if err:=json.Unmarshal(body,&result); err!=nil { return nil,fmt.Errorf("decode HolyArrs torrent files: %w",err) }
	if result.Files==nil { result.Files=[]holyArrsTorrentFile{} }
	return result.Files,nil
}

func (c *holyArrsClient) pieceOrder(ctx context.Context, id int64) (holyArrsPieceOrder,error) {
	value,err:=validDownloadID(id); if err!=nil { return holyArrsPieceOrder{},err }
	body,err:=c.get(ctx,"/api/v1/downloads/"+value+"/piece-order"); if err!=nil { return holyArrsPieceOrder{},err }
	var result holyArrsPieceOrder
	if err:=json.Unmarshal(body,&result); err!=nil { return holyArrsPieceOrder{},fmt.Errorf("decode HolyArrs piece order: %w",err) }
	return result,nil
}

func (c *holyArrsClient) setPieceOrder(ctx context.Context, id int64, firstLast,sequential *bool) (holyArrsPieceOrder,error) {
	value,err:=validDownloadID(id); if err!=nil { return holyArrsPieceOrder{},err }
	if firstLast==nil && sequential==nil { return holyArrsPieceOrder{},fmt.Errorf("piece-order request has no setting") }
	payload:=map[string]any{}
	if firstLast!=nil { payload["first_last"]=*firstLast }
	if sequential!=nil { payload["sequential"]=*sequential }
	body,err:=json.Marshal(payload); if err!=nil { return holyArrsPieceOrder{},err }
	req,err:=http.NewRequestWithContext(ctx,http.MethodPut,c.baseURL+"/api/v1/downloads/"+value+"/piece-order",bytes.NewReader(body)); if err!=nil { return holyArrsPieceOrder{},err }
	req.Header.Set("Authorization","Bearer "+c.token); req.Header.Set("Accept","application/json"); req.Header.Set("Content-Type","application/json")
	resp,err:=c.http.Do(req); if err!=nil { return holyArrsPieceOrder{},fmt.Errorf("set HolyArrs piece order: %w",err) }; defer resp.Body.Close()
	if resp.StatusCode<200 || resp.StatusCode>=300 { return holyArrsPieceOrder{},&holyArrsAPIError{StatusCode:resp.StatusCode} }
	var result holyArrsPieceOrder
	if err:=json.NewDecoder(resp.Body).Decode(&result); err!=nil { return holyArrsPieceOrder{},fmt.Errorf("decode HolyArrs piece-order response: %w",err) }
	return result,nil
}
