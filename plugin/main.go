package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const maxDownloadVolumes = 10

type config struct {
	holyArrsTarget string
	holyArrsToken string
	dataDir string
	downloadDirs []string
	pollInterval time.Duration
}

func loadConfig() config {
	interval:=15*time.Second
	if raw:=strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_SETTING_POLL_INTERVAL"));raw!="" { if seconds,err:=time.ParseDuration(raw+"s");err==nil && seconds>=5*time.Second && seconds<=5*time.Minute { interval=seconds } }
	cfg:=config{holyArrsTarget:strings.TrimRight(strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TARGET")),"/"),holyArrsToken:strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_TOKEN")),dataDir:os.Getenv("HOLYARRS_PLUGIN_DATA"),pollInterval:interval}
	for i:=1;i<=maxDownloadVolumes;i++ { name:="DOWNLOADS";if i>1 { name=fmt.Sprintf("DOWNLOADS_%d",i) };if path:=strings.TrimSpace(os.Getenv("HOLYARRS_PLUGIN_FOLDER_"+name));path!="" { cfg.downloadDirs=append(cfg.downloadDirs,filepath.Clean(path)) } }
	return cfg
}

func validateConfig(cfg config) error {
	if cfg.holyArrsTarget=="" || cfg.holyArrsToken=="" { return fmt.Errorf("HolyArrs API target or plugin token is missing") }
	if cfg.dataDir=="" { return fmt.Errorf("HOLYARRS_PLUGIN_DATA is missing") }
	if len(cfg.downloadDirs)==0 { return fmt.Errorf("no approved HolyArrs download folder is available") }
	for _,dir:=range cfg.downloadDirs { info,err:=os.Stat(dir);if err!=nil { return fmt.Errorf("approved download folder is not accessible: %w",err) };if !info.IsDir() { return fmt.Errorf("approved download path is not a directory") } }
	return nil
}

func main() {
	cfg:=loadConfig()
	if strings.TrimSpace(cfg.dataDir)=="" { log.Print("HOLYARRS_PLUGIN_DATA is missing; refusing to start without durable event storage");return }
	if cfg.dataDir!="" { if err:=os.MkdirAll(filepath.Clean(cfg.dataDir),0o700);err!=nil { log.Printf("cannot prepare plugin data directory: %v",err) } }
	for _,diagnostic:=range diagnoseConfiguration(cfg) { status:="OK";if !diagnostic.OK { status="ERREUR" };log.Printf("configuration [%s] %s: %s",status,diagnostic.Name,diagnostic.Message) }
	ctx,stop:=signal.NotifyContext(context.Background(),syscall.SIGTERM,os.Interrupt);defer stop()
	api,apiErr:=newHolyArrsClient(cfg.holyArrsTarget,cfg.holyArrsToken);if apiErr!=nil { log.Printf("HolyArrs API client unavailable: %v",apiErr) } else { log.Print("HolyArrs API client configured") }
	state:=newEventState(cfg.dataDir);if err:=state.load();err!=nil { log.Printf("could not load event checkpoint: %v",err) }
	pending:=newPendingGrabStore(cfg.dataDir);if err:=pending.load();err!=nil { log.Printf("could not load pending grab events: %v",err) }
	inspections:=newInspectionStore(cfg.dataDir);if err:=inspections.load();err!=nil { log.Printf("could not load inspection results: %v",err) }
	pieceOrders:=newPieceOrderStore(cfg.dataDir);if err:=pieceOrders.load();err!=nil { log.Printf("could not load HolyArrs piece-order snapshots: %v",err) }
	if api!=nil {
		checkCtx,cancel:=context.WithTimeout(ctx,10*time.Second);active,err:=api.reconcile(checkCtx);cancel()
		if err!=nil { log.Printf("HolyArrs connectivity check failed; verify plugin token and API permissions: %v",err) } else { log.Printf("HolyArrs connectivity check passed: %d active torrent download(s) visible",active) }
		migrationCtx,migrationCancel:=context.WithTimeout(ctx,20*time.Second);if err:=migrateLegacyTorrentOptionSnapshots(migrationCtx,api,cfg.dataDir,pieceOrders);err!=nil { log.Printf("legacy torrent option snapshot migration will be retried: %v",err) };migrationCancel()
		restoreAllHolyArrsPieceOrders(ctx,api,pieceOrders)
	}
	go readHolyArrsPluginEvents(ctx,os.Stdin,state,api,pending,cfg.downloadDirs,inspections,pieceOrders)
	go serveInspectionPage(ctx,api,inspections)
	log.Print("Forced Detect started; monitoring HolyArrs download events")
	ticker:=time.NewTicker(cfg.pollInterval);defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			if api!=nil { restoreCtx,cancel:=context.WithTimeout(context.Background(),15*time.Second);restoreAllHolyArrsPieceOrders(restoreCtx,api,pieceOrders);cancel() }
			log.Print("stopping");return
		case <-ticker.C:
			if api==nil { continue }
			reconcileCtx,cancel:=context.WithTimeout(ctx,20*time.Second)
			restoreAllHolyArrsPieceOrders(reconcileCtx,api,pieceOrders)
			active,err:=api.reconcile(reconcileCtx);if err!=nil { cancel();log.Printf("HolyArrs reconciliation failed: %v",err);continue }
			log.Printf("HolyArrs reconciliation: %d active torrent download(s)",active)
			if rows,rowsErr:=api.downloads(reconcileCtx);rowsErr!=nil { log.Printf("could not verify manually resumed REVIEW downloads: %v",rowsErr) } else if count:=recordManuallyResumedReviews(inspections,rows);count>0 { log.Printf("recorded %d manually resumed REVIEW download(s)",count) }
			processHolyArrsPendingGrabs(reconcileCtx,pending,api,cfg.downloadDirs,inspections,pieceOrders)
			if required,_:=state.reconciliationRequired();required { if err:=queueMissedDownloadRecovery(reconcileCtx,api,pending,inspections,state);err!=nil { log.Printf("full reconciliation after missed HolyArrs events will be retried: %v",err) } else { processHolyArrsPendingGrabs(reconcileCtx,pending,api,cfg.downloadDirs,inspections,pieceOrders) } }
			pendingEventIDs:=make(map[int64]bool);for _,ev:=range pending.list() { pendingEventIDs[ev.ID]=true }
			for _,record:=range inspections.list() {
				if pendingEventIDs[record.EventID] { continue }
				needsAction:=record.ActionState=="pending" || record.ActionState=="review_pause_pending"
				needsNotification:=record.NotificationState=="pending" && (record.NotificationAttempts==0 || !time.Now().Before(record.NotificationNextAttemptAt))
				if !needsAction && !needsNotification { continue }
				key:=inspectionStorageKey(record);if key=="" || !inspections.lock(key) { continue }
				if needsNotification { if err:=applyPendingNotification(reconcileCtx,api,inspections,record);err!=nil { log.Printf("decision notification for download %d failed or will be retried: %v",record.DownloadID,err) };if updated,ok:=inspections.get(key);ok { record=updated } }
				if needsAction {
					if err:=restoreHolyArrsPieceOrder(reconcileCtx,api,pieceOrders,record.DownloadID);err!=nil { log.Printf("could not restore piece order before pending decision for download %d: %v",record.DownloadID,err);inspections.end(key);continue }
					if err:=applyPendingDecisionAction(reconcileCtx,api,inspections,record);err!=nil { log.Printf("pending decision action for download %d will be retried: %v",record.DownloadID,err) }
				}
				inspections.end(key)
			}
			cancel()
		}
	}
}
