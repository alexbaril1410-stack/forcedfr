package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
)

func holyArrsDownloadKey(id int64) string { return fmt.Sprintf("holyarrs-download:%d",id) }

func selectHolyArrsMainVideo(files []holyArrsTorrentFile) (holyArrsTorrentFile,error) {
	candidates:=make([]holyArrsTorrentFile,0,len(files))
	for _,file:=range files { if file.Size>0 && isPrimaryVideoPath(file.Name) { candidates=append(candidates,file) } }
	if len(candidates)==0 { return holyArrsTorrentFile{},ErrNoVideoFile }
	if len(candidates)==1 { return candidates[0],nil }
	largest:=candidates[0];second:=int64(0)
	for _,candidate:=range candidates[1:] { if candidate.Size>largest.Size { second=largest.Size;largest=candidate } else if candidate.Size>second { second=candidate.Size } }
	if second==0 || largest.Size<second+second/2 { return holyArrsTorrentFile{},ErrAmbiguousVideoSelection }
	return largest,nil
}

func ensureHolyArrsFirstLast(ctx context.Context,api *holyArrsClient,store *pieceOrderStore,id int64) (bool,error) {
	if api==nil || store==nil { return false,fmt.Errorf("HolyArrs piece-order client or snapshot store is unavailable") }
	if _,ok:=store.get(id);ok {
		current,err:=api.pieceOrder(ctx,id);if err!=nil {
			var apiErr *holyArrsAPIError;if errors.As(err,&apiErr) && (apiErr.StatusCode==404 || apiErr.StatusCode==409) { _=store.remove(id);return false,nil };return false,err
		}
		if !current.FirstLast { enabled:=true;if _,err:=api.setPieceOrder(ctx,id,&enabled,nil);err!=nil { return false,err } }
		return true,nil
	}
	current,err:=api.pieceOrder(ctx,id);if err!=nil {
		var apiErr *holyArrsAPIError;if errors.As(err,&apiErr) && apiErr.StatusCode==409 { return false,nil };return false,err
	}
	if current.FirstLast { return true,nil }
	if err:=store.put(pieceOrderSnapshot{DownloadID:id,FirstLast:current.FirstLast,Sequential:current.Sequential});err!=nil { return false,fmt.Errorf("persist original piece order before changing it: %w",err) }
	enabled:=true
	if _,err:=api.setPieceOrder(ctx,id,&enabled,nil);err!=nil {
		var apiErr *holyArrsAPIError;if errors.As(err,&apiErr) && apiErr.StatusCode==409 { _=store.remove(id);return false,nil };return false,err
	}
	return true,nil
}

func restoreHolyArrsPieceOrder(ctx context.Context,api *holyArrsClient,store *pieceOrderStore,id int64) error {
	if store==nil { return nil }
	snapshot,ok:=store.get(id);if !ok { return nil }
	if api==nil { return fmt.Errorf("HolyArrs API is unavailable while a piece-order snapshot needs restoration") }
	firstLast:=snapshot.FirstLast
	// Only restore the switch Forced Detect changed. Do not overwrite a
	// sequential-mode change made by the user while inspection was running.
	_,err:=api.setPieceOrder(ctx,id,&firstLast,nil)
	if err!=nil {
		var apiErr *holyArrsAPIError
		if errors.As(err,&apiErr) && (apiErr.StatusCode==404 || apiErr.StatusCode==409) { return store.remove(id) }
		return err
	}
	return store.remove(id)
}

func restoreAllHolyArrsPieceOrders(ctx context.Context,api *holyArrsClient,store *pieceOrderStore) {
	if store==nil { return }
	for _,snapshot:=range store.list() {
		restoreCtx,cancel:=context.WithTimeout(ctx,10*time.Second)
		if err:=restoreHolyArrsPieceOrder(restoreCtx,api,store,snapshot.DownloadID);err!=nil { log.Printf("piece-order restoration for HolyArrs download %d will be retried: %v",snapshot.DownloadID,err) }
		cancel()
	}
}

func handleHolyArrsGrab(ctx context.Context,ev pluginEvent,api *holyArrsClient,approvedDirs []string,inspections *inspectionStore,pieceOrders *pieceOrderStore) error {
	if api==nil || inspections==nil { return fmt.Errorf("HolyArrs API or inspection store is unavailable") }
	var payload holyArrsGrabPayload;if err:=json.Unmarshal(ev.Payload,&payload);err!=nil { return fmt.Errorf("decode grab payload: %w",err) }
	id:=payload.downloadID();if id<=0 { return fmt.Errorf("grab event has no payload.data.download_id; HolyArrs 1.4.0 or later is required") }
	titleID:=payload.titleID();if titleID<=0 { return fmt.Errorf("grab event has no usable title id") }
	key:=holyArrsDownloadKey(id)
	saved,hasSaved:=inspections.get(key)
	var matched holyArrsDownload
	var err error
	if !hasSaved {
		matched,err=api.matchGrab(ctx,ev.Payload);if err!=nil { return fmt.Errorf("resolve HolyArrs download %d: %w",id,err) }
		// The previous plugin version keyed records by torrent hash. Reuse that
		// record when upgrading so an already-decided download is not inspected twice.
		if matched.Hash!="" { if legacy,ok:=inspections.get(matched.Hash);ok { saved=legacy;hasSaved=true;key=inspectionStorageKey(legacy) } }
	}
	if hasSaved {
		if err:=restoreHolyArrsPieceOrder(ctx,api,pieceOrders,id);err!=nil { return fmt.Errorf("restore piece order before resuming saved inspection: %w",err) }
		if saved.Status=="metadata_extracted" { return evaluatePersistedMetadata(ctx,api,inspections,saved) }
		return applyPendingDecisionAction(ctx,api,inspections,saved)
	}
	if len(approvedDirs)==0 { return fmt.Errorf("no approved HolyArrs download folder is configured; keeping grab pending") }
	if !inspections.lock(key) { return fmt.Errorf("inspection or decision action for download %d is already in progress",id) };defer inspections.end(key)
	titleContext,err:=api.titleMetadata(ctx,titleID);if err!=nil { return fmt.Errorf("load title context for media decision: %w",err) }
	record:=inspectionRecord{Key:key,EventID:ev.ID,DownloadID:id,TitleID:titleID,Status:"review_required",TitleContext:titleContext,ReleaseName:holyArrsReleaseName(payload,matched.Name)}
	files,err:=api.downloadFiles(ctx,id)
	if err!=nil {
		var apiErr *holyArrsAPIError
		if errors.As(err,&apiErr) && apiErr.StatusCode==409 {
			if saveErr:=saveReviewDecision(inspections,&record,"HolyArrs ne peut pas exposer l'inventaire des fichiers de ce téléchargement avec le téléchargeur actuel.");saveErr!=nil { return saveErr }
			if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil
		}
		return fmt.Errorf("read HolyArrs torrent files: %w",err)
	}
	if len(files)==0 { return fmt.Errorf("HolyArrs has not exposed the torrent file list yet") }
	detail,err:=api.downloadDetail(ctx,id);if err!=nil { return fmt.Errorf("read HolyArrs download detail: %w",err) }
	if detail.Torrent==nil {
		if detail.TorrentErr!="" { return fmt.Errorf("HolyArrs torrent detail is temporarily unavailable: %s",detail.TorrentErr) }
		reason:="HolyArrs ne fournit pas le chemin de téléchargement nécessaire à la lecture sécurisée du fichier avec ce téléchargeur."
		if saveErr:=saveReviewDecision(inspections,&record,reason);saveErr!=nil { return saveErr }
		if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil
	}
	selected,err:=selectHolyArrsMainVideo(files)
	if err!=nil {
		if errors.Is(err,ErrNoVideoFile) || errors.Is(err,ErrAmbiguousVideoSelection) {
			if saveErr:=saveReviewDecision(inspections,&record,err.Error());saveErr!=nil { return saveErr }
			if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil
		}
		return fmt.Errorf("select main video file: %w",err)
	}
	root,relative,err:=resolveHolyArrsMediaPath(detail.Torrent.SavePath,selected.Name,approvedDirs)
	if err!=nil {
		if saveErr:=saveReviewDecision(inspections,&record,err.Error());saveErr!=nil { return saveErr }
		if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil
	}
	allowPartial,err:=ensureHolyArrsFirstLast(ctx,api,pieceOrders,id);if err!=nil { return fmt.Errorf("enable first/last piece inspection through HolyArrs: %w",err) }
	if !allowPartial && selected.Progress<0.999999 {
		rows,rowsErr:=api.downloads(ctx);if rowsErr!=nil { return fmt.Errorf("check download state while waiting for complete file: %w",rowsErr) }
		active:=false;for _,row:=range rows { if row.ID==id { active=row.Active;break } }
		if !active { reason:="Le téléchargement est devenu inactif avant que le fichier vidéo soit complet ; l’analyse des sous-titres ne peut pas être garantie.";if saveErr:=saveReviewDecision(inspections,&record,reason);saveErr!=nil { return saveErr };if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil }
	}
	metadata,readBytes,err:=inspectHolyArrsMediaFile(root,relative,selected,allowPartial,maxPartialReadBytes)
	if err!=nil {
		if errors.Is(err,errMetadataIncomplete) || errors.Is(err,errMediaFileNotReady) { return fmt.Errorf("waiting for enough media metadata bytes: %w",err) }
		record.FileName=selected.Name;record.FileSize=selected.Size;record.ReadBytes=readBytes
		if saveErr:=saveReviewDecision(inspections,&record,err.Error());saveErr!=nil { return saveErr }
		if restoreErr:=restoreHolyArrsPieceOrder(ctx,api,pieceOrders,id);restoreErr!=nil { return fmt.Errorf("restore piece order after failed inspection: %w",restoreErr) }
		if actionErr:=applyPendingDecisionAction(ctx,api,inspections,record);actionErr!=nil { return actionErr };return nil
	}
	record.FileName=selected.Name;record.FileSize=selected.Size;record.ReadBytes=readBytes;record.Status="metadata_extracted";record.Metadata=metadata
	if err:=inspections.put(record);err!=nil { return fmt.Errorf("persist extracted subtitle metadata: %w",err) }
	if err:=restoreHolyArrsPieceOrder(ctx,api,pieceOrders,id);err!=nil { return fmt.Errorf("restore original HolyArrs piece order after inspection: %w",err) }
	return evaluatePersistedMetadata(ctx,api,inspections,record)
}

func holyArrsReleaseName(payload holyArrsGrabPayload,fallback string) string {
	for _,key:=range []string{"release_name","release","name"} { if value,ok:=payload.Data[key].(string);ok && strings.TrimSpace(value)!="" { return strings.TrimSpace(value) } }
	return strings.TrimSpace(fallback)
}
