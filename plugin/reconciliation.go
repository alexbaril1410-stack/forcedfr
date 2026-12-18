package main

import (
 "context"
 "fmt"
 "log"
)

const maxMissedRecoveryDownloads = 500

// queueMissedDownloadRecovery reconstructs work from HolyArrs' active download
// inventory after its event catch-up limit has been exceeded. Each recovered
// item is durably queued before the reconciliation marker is cleared.
func queueMissedDownloadRecovery(ctx context.Context, api *holyArrsClient, pending *pendingGrabStore, inspections *inspectionStore, state *eventState) error {
 if state == nil {
  return fmt.Errorf("event state is not configured for missed-event recovery")
 }
 required, after := state.reconciliationRequired()
 if !required {
  return nil
 }
 if api == nil || pending == nil || inspections == nil {
  return fmt.Errorf("HolyArrs, pending-event or inspection store is unavailable for missed-event recovery")
 }
 rows, err := api.downloads(ctx)
 if err != nil {
  return fmt.Errorf("read active HolyArrs downloads for missed-event recovery after %d: %w", after, err)
 }
 if len(rows) > maxMissedRecoveryDownloads {
  return fmt.Errorf("HolyArrs download inventory reached its %d-row safety limit; keeping full reconciliation pending", maxMissedRecoveryDownloads)
 }

 queued := 0
 for _, row := range rows {
  if !row.Active || row.Protocol != "torrent" {
   continue
  }
  if row.ID <= 0 { continue } // Outside torrents have no HolyArrs download ID.
  if row.TitleID <= 0 { return fmt.Errorf("HolyArrs download %d has no title id; keeping full reconciliation pending",row.ID) }
  if _, alreadyInspected := inspections.get(holyArrsDownloadKey(row.ID)); alreadyInspected { continue }
  // Preserve 0.1.4 inspection history keyed by the legacy torrent hash.
  if row.Hash != "" { if _, legacyInspected := inspections.get(row.Hash); legacyInspected { continue } }
  recovered, err := recoveryGrabEvent(row)
  if err != nil {
   return fmt.Errorf("build recovery event for HolyArrs download %d: %w", row.ID, err)
  }
  if err := pending.put(recovered); err != nil {
   return fmt.Errorf("persist recovery event for HolyArrs download %d: %w", row.ID, err)
  }
  queued++
 }
 if err := state.clearMissed(); err != nil {
  return fmt.Errorf("clear completed missed-event marker: %w", err)
 }
 log.Printf("missed-event recovery after %d queued %d uninspected active torrent download(s)", after, queued)
 return nil
}
