package main

import (
 "context"
 "encoding/json"
 "fmt"
 "net/url"
 "strconv"
)

type holyArrsDownloadsResponse struct {
 Downloads []holyArrsDownload `json:"downloads"`
}
type holyArrsDownload struct {
 ID int64 `json:"id"`
 TitleID int64 `json:"title_id"`
 Title string `json:"title"`
 Name string `json:"name"`
 Protocol string `json:"protocol"`
 DownloaderID int64 `json:"downloader_id"`
 Hash string `json:"hash"`
 Phase string `json:"phase"`
 State string `json:"state"`
 Active bool `json:"active"`
 Episodes []struct { SlotID int64 `json:"slot_id"` } `json:"episodes"`
}
type holyArrsGrabPayload struct {
 Movie *struct { ID int64 `json:"id"` } `json:"movie"`
 Show *struct { ID int64 `json:"id"` } `json:"show"`
 Artist *struct { ID int64 `json:"id"` } `json:"artist"`
 Data map[string]any `json:"data"`
}
func (p holyArrsGrabPayload) slotIDs() map[int64]bool {
 out := map[int64]bool{}
 values, ok := p.Data["slot_ids"].([]any)
 if !ok { return out }
 for _, value := range values {
  if id, ok := value.(float64); ok && id > 0 { out[int64(id)] = true }
 }
 return out
}
func (p holyArrsGrabPayload) titleID() int64 {
 if p.Movie != nil { return p.Movie.ID }
 if p.Show != nil { return p.Show.ID }
 if p.Artist != nil { return p.Artist.ID }
 if v, ok := p.Data["title_id"].(float64); ok { return int64(v) }
 return 0
}
func (p holyArrsGrabPayload) downloadID() int64 {
 if v, ok := p.Data["download_id"].(float64); ok && v > 0 {
  return int64(v)
 }
 return 0
}

const recoveryEventIDPrefix int64 = 1 << 62

func recoveryGrabEvent(row holyArrsDownload) (pluginEvent, error) {
 if row.ID <= 0 || row.ID >= recoveryEventIDPrefix || row.TitleID <= 0 || row.Hash == "" {
  return pluginEvent{}, fmt.Errorf("active download row is missing a safe id, title id or torrent hash")
 }
 slotIDs := make([]int64, 0, len(row.Episodes))
 for _, episode := range row.Episodes {
  if episode.SlotID > 0 {
   slotIDs = append(slotIDs, episode.SlotID)
  }
 }
 payload, err := json.Marshal(map[string]any{
  "data": map[string]any{
   "title_id": row.TitleID,
   "download_id": row.ID,
   "slot_ids": slotIDs,
  },
 })
 if err != nil {
  return pluginEvent{}, fmt.Errorf("encode recovered download event: %w", err)
 }
 return pluginEvent{Event: "download.grab", ID: recoveryEventIDPrefix | row.ID, Payload: payload}, nil
}

func (c *holyArrsClient) downloads(ctx context.Context) ([]holyArrsDownload, error) {
 path := "/api/v1/downloads/view?" + url.Values{"limit": []string{"500"}}.Encode()
 body, err := c.get(ctx, path)
 if err != nil { return nil, err }
 var response holyArrsDownloadsResponse
 if err := json.Unmarshal(body, &response); err != nil { return nil, fmt.Errorf("decode HolyArrs downloads view: %w", err) }
 return response.Downloads, nil
}
func (c *holyArrsClient) matchGrab(ctx context.Context, payload json.RawMessage) (holyArrsDownload, error) {
 var p holyArrsGrabPayload
 if err := json.Unmarshal(payload, &p); err != nil { return holyArrsDownload{}, fmt.Errorf("decode grab payload: %w", err) }
 titleID := p.titleID()
 if titleID <= 0 { return holyArrsDownload{}, fmt.Errorf("grab payload has no usable title id") }
 rows, err := c.downloads(ctx)
 if err != nil { return holyArrsDownload{}, err }
 wantedSlots := p.slotIDs()
 matches := make([]holyArrsDownload, 0, 1)
 for _, row := range rows {
  if row.TitleID != titleID || !row.Active || row.Protocol != "torrent" || row.ID <= 0 || row.DownloaderID <= 0 || row.Hash == "" {
   continue
  }
  if wantedDownloadID := p.downloadID(); wantedDownloadID > 0 && row.ID != wantedDownloadID {
   continue
  }
  if len(wantedSlots) > 0 && len(row.Episodes) > 0 {
   overlaps := false
   for _, episode := range row.Episodes {
    if wantedSlots[episode.SlotID] { overlaps = true; break }
   }
   if !overlaps { continue }
  }
  matches = append(matches, row)
 }
 if len(matches) == 0 { return holyArrsDownload{}, fmt.Errorf("no active torrent found for HolyArrs title %s", strconv.FormatInt(titleID, 10)) }
 if len(matches) != 1 { return holyArrsDownload{}, fmt.Errorf("multiple active torrents found for HolyArrs title %s; refusing an ambiguous match", strconv.FormatInt(titleID, 10)) }
 return matches[0], nil
}
func (c *holyArrsClient) reconcile(ctx context.Context) (int, error) {
 rows, err := c.downloads(ctx)
 if err != nil { return 0, err }
 active := 0
 for _, row := range rows { if row.Active && row.Protocol == "torrent" { active++ } }
 return active, nil
}
