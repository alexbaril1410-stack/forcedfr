package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"time"
)

// readHolyArrsPluginEvents consumes the native HolyArrs event stream. A grab
// is durably queued before inspection, so transient file/API readiness never
// loses the event even after its History ID is checkpointed.
func readHolyArrsPluginEvents(ctx context.Context,input io.Reader,state *eventState,api *holyArrsClient,pending *pendingGrabStore,approvedDirs []string,inspections *inspectionStore,pieceOrders *pieceOrderStore) {
	scanner:=bufio.NewScanner(input);scanner.Buffer(make([]byte,64*1024),8*1024*1024)
	for scanner.Scan() {
		select { case <-ctx.Done(): return; default: }
		var ev pluginEvent;if err:=json.Unmarshal(scanner.Bytes(),&ev);err!=nil { log.Printf("ignoring malformed HolyArrs event: %v",err);continue }
		if ev.Event=="missed" {
			var p missedPayload;if err:=json.Unmarshal(ev.Payload,&p);err!=nil { log.Printf("invalid missed-event marker; scheduling full reconciliation");p.After=state.last() }
			if err:=state.markMissed(p.After);err!=nil { log.Printf("could not persist missed-event reconciliation: %v",err) } else { log.Printf("HolyArrs reports missed events after id %d; reconciliation scheduled",p.After) };continue
		}
		if ev.ID<=0 || ev.Event=="" { log.Printf("ignoring HolyArrs event with missing id or event name");continue }
		if ev.ID<=state.last() { continue }
		if ev.Event=="download.grab" {
			if err:=validateHolyArrsGrabEvent(ev);err!=nil { log.Printf("ignoring invalid grab event %d: %v",ev.ID,err) } else {
				if err:=pending.put(ev);err!=nil { log.Printf("could not persist grab event %d: %v",ev.ID,err);continue }
				processHolyArrsPendingGrabs(ctx,pending,api,approvedDirs,inspections,pieceOrders)
			}
		}
		if err:=state.commit(ev.ID);err!=nil { log.Printf("could not persist event checkpoint %d: %v",ev.ID,err) }
	}
	if err:=scanner.Err();err!=nil { log.Printf("HolyArrs event stream ended with an error: %v",err) } else { log.Print("HolyArrs event stream closed") }
}

func processHolyArrsPendingGrabs(ctx context.Context,pending *pendingGrabStore,api *holyArrsClient,approvedDirs []string,inspections *inspectionStore,pieceOrders *pieceOrderStore) {
	if pending==nil { return }
	for _,ev:=range pending.list() {
		select { case <-ctx.Done(): return; default: }
		if err:=validateHolyArrsGrabEvent(ev);err!=nil { log.Printf("discarding invalid pending grab event %d: %v",ev.ID,err);if removeErr:=pending.remove(ev.ID);removeErr!=nil { log.Printf("could not discard invalid pending grab event %d: %v",ev.ID,removeErr) };continue }
		eventCtx,cancel:=context.WithTimeout(ctx,45*time.Second)
		err:=handleHolyArrsGrab(eventCtx,ev,api,approvedDirs,inspections,pieceOrders)
		cancel()
		if err!=nil { log.Printf("HolyArrs grab %d still waiting for inspection: %v",ev.ID,err);continue }
		if err:=pending.remove(ev.ID);err!=nil { log.Printf("could not clear completed HolyArrs grab %d: %v",ev.ID,err) }
	}
}

func validateHolyArrsGrabEvent(ev pluginEvent) error {
	if ev.Event!="download.grab" || ev.ID<=0 { return fmt.Errorf("invalid HolyArrs grab event") }
	var payload holyArrsGrabPayload;if err:=json.Unmarshal(ev.Payload,&payload);err!=nil { return err }
	if payload.downloadID()<=0 { return fmt.Errorf("grab event has no download_id") }
	if payload.titleID()<=0 { return fmt.Errorf("grab event has no usable title id") }
	return nil
}
