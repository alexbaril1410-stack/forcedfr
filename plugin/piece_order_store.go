package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// pieceOrderSnapshot records the user's original HolyArrs piece-order state
// before Forced Detect temporarily requests first/last pieces.
type pieceOrderSnapshot struct {
	DownloadID int64 `json:"download_id"`
	FirstLast bool `json:"first_last"`
	Sequential bool `json:"sequential"`
	CapturedAt time.Time `json:"captured_at"`
}
type pieceOrderStore struct {
	mu sync.Mutex
	path string
	items map[int64]pieceOrderSnapshot
}
func newPieceOrderStore(dataDir string) *pieceOrderStore { return &pieceOrderStore{path:filepath.Join(dataDir,"piece-order-snapshots.json"),items:map[int64]pieceOrderSnapshot{}} }
func (s *pieceOrderStore) load() error {
	s.mu.Lock();defer s.mu.Unlock()
	raw,err:=os.ReadFile(s.path);if errors.Is(err,os.ErrNotExist) { return nil };if err!=nil { return err }
	var saved map[int64]pieceOrderSnapshot;if err:=json.Unmarshal(raw,&saved);err!=nil { return fmt.Errorf("decode piece-order snapshots: %w",err) };if saved==nil { saved=map[int64]pieceOrderSnapshot{} }
	s.items=saved;return nil
}
func (s *pieceOrderStore) put(snapshot pieceOrderSnapshot) error {
	if snapshot.DownloadID<=0 { return fmt.Errorf("invalid download id for piece-order snapshot") };if snapshot.CapturedAt.IsZero() { snapshot.CapturedAt=time.Now().UTC() }
	s.mu.Lock();defer s.mu.Unlock();previous,had:=s.items[snapshot.DownloadID];s.items[snapshot.DownloadID]=snapshot
	if err:=s.saveLocked();err!=nil { if had { s.items[snapshot.DownloadID]=previous } else { delete(s.items,snapshot.DownloadID) };return err };return nil
}
func (s *pieceOrderStore) get(id int64) (pieceOrderSnapshot,bool) { s.mu.Lock();defer s.mu.Unlock();v,ok:=s.items[id];return v,ok }
func (s *pieceOrderStore) list() []pieceOrderSnapshot { s.mu.Lock();defer s.mu.Unlock();out:=make([]pieceOrderSnapshot,0,len(s.items));for _,v:=range s.items { out=append(out,v) };sort.Slice(out,func(i,j int)bool{return out[i].DownloadID<out[j].DownloadID});return out }
func (s *pieceOrderStore) remove(id int64) error {
	s.mu.Lock();defer s.mu.Unlock();previous,ok:=s.items[id];if !ok { return nil };delete(s.items,id)
	if err:=s.saveLocked();err!=nil { s.items[id]=previous;return err };return nil
}
func (s *pieceOrderStore) saveLocked() error {
	if s.path=="" { return fmt.Errorf("piece-order snapshot path is empty") }
	body,err:=json.MarshalIndent(s.items,"","  ");if err!=nil { return err }
	if err:=os.MkdirAll(filepath.Dir(s.path),0o700);err!=nil { return err }
	tmp:=s.path+".tmp";if err:=os.WriteFile(tmp,body,0o600);err!=nil { return err };if err:=os.Rename(tmp,s.path);err!=nil { _=os.Remove(tmp);return err };return nil
}
