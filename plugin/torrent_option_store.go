package main

import (
 "encoding/json"
 "errors"
 "os"
 "path/filepath"
 "sort"
 "strings"
 "sync"
 "time"
)

type torrentOptionSnapshot struct {
 Hash string `json:"hash"`
 SequentialDownload bool `json:"sequential_download"`
 FirstLastPiecePriority bool `json:"first_last_piece_priority"`
 CapturedAt time.Time `json:"captured_at"`
}

type torrentOptionStore struct {
 mu sync.Mutex
 opMu sync.Mutex
 path string
 snapshots map[string]torrentOptionSnapshot
}

func newTorrentOptionStore(dataDir string) *torrentOptionStore {
 return &torrentOptionStore{path:filepath.Join(dataDir,"torrent-options.json"),snapshots:map[string]torrentOptionSnapshot{}}
}
func (s *torrentOptionStore) load() error {
 s.mu.Lock(); defer s.mu.Unlock()
 raw,err:=os.ReadFile(s.path)
 if errors.Is(err,os.ErrNotExist) { return nil }
 if err!=nil { return err }
 var rows []torrentOptionSnapshot
 if err:=json.Unmarshal(raw,&rows); err!=nil { return err }
 for _,row:=range rows { if row.Hash!="" { s.snapshots[strings.ToLower(row.Hash)]=row } }
 return nil
}
func (s *torrentOptionStore) get(hash string) (torrentOptionSnapshot,bool) {
 s.mu.Lock(); defer s.mu.Unlock()
 row,ok:=s.snapshots[strings.ToLower(hash)]
 return row,ok
}
func (s *torrentOptionStore) put(row torrentOptionSnapshot) error {
 s.mu.Lock(); defer s.mu.Unlock()
 key:=strings.ToLower(row.Hash)
 if key=="" { return errors.New("torrent hash is required for option snapshot") }
 if _,ok:=s.snapshots[key]; ok { return nil }
 s.snapshots[key]=row
 if err:=s.saveLocked(); err!=nil {
  delete(s.snapshots,key)
  return err
 }
 return nil
}
func (s *torrentOptionStore) remove(hash string) error {
 s.mu.Lock()
 defer s.mu.Unlock()
 key := strings.ToLower(hash)
 previous, ok := s.snapshots[key]
 if !ok {
  return nil
 }
 delete(s.snapshots, key)
 if err := s.saveLocked(); err != nil {
  s.snapshots[key] = previous
  return err
 }
 return nil
}

func (s *torrentOptionStore) list() []torrentOptionSnapshot {
 s.mu.Lock()
 defer s.mu.Unlock()
 rows := make([]torrentOptionSnapshot, 0, len(s.snapshots))
 for _, row := range s.snapshots {
  rows = append(rows, row)
 }
 sort.Slice(rows, func(i, j int) bool { return rows[i].Hash < rows[j].Hash })
 return rows
}
func (s *torrentOptionStore) saveLocked() error {
 rows:=make([]torrentOptionSnapshot,0,len(s.snapshots))
 for _,row:=range s.snapshots { rows=append(rows,row) }
 sort.Slice(rows,func(i,j int)bool{return rows[i].Hash<rows[j].Hash})
 body,err:=json.Marshal(rows); if err!=nil{return err}
 if err:=os.MkdirAll(filepath.Dir(s.path),0o700);err!=nil{return err}
 tmp:=s.path+".tmp"
 if err:=os.WriteFile(tmp,body,0o600);err!=nil{return err}
 if err:=os.Rename(tmp,s.path);err!=nil{_ = os.Remove(tmp);return err}
 return nil
}
