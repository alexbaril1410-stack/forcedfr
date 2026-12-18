package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"
)

type pluginPageJob struct {
	ID      string          `json:"id"`
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
}

type pluginPagePayload struct {
	Path string `json:"path"`
}

type pluginPageFileAnswer struct {
	Status int    `json:"status"`
	Body   []byte `json:"body,omitempty"`
}

type pluginPageAnswer struct {
	Job  string                `json:"job"`
	Data pluginPageFileAnswer  `json:"data"`
}

type inspectionPageRow struct {
	Title               string
	FileName            string
	DownloadID          int64
	CanResume           bool
	Decision            string
	Status              string
	ActionState         string
	NotificationState   string
	Reason              string
	TrackCount          int
	ReadBytes           int64
	CapturedAt           string
	HistoryCount         int
	AIConclusion        string
	AIConfidence        string
	AIReason            string
	AISources           []aiSource
}

var inspectionPageTemplate = template.Must(template.New("inspection-page").Parse(`<!doctype html>
<html lang="fr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Forced Detect — Inspections</title>
<style>
:root{color-scheme:light dark;font-family:system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:Canvas;color:CanvasText}
*{box-sizing:border-box}body{margin:0;padding:24px;max-width:1180px;margin-inline:auto}
header{display:flex;align-items:flex-start;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:22px}
h1{font-size:1.55rem;margin:0 0 6px}.muted{color:GrayText;font-size:.92rem}
button,input{font:inherit;border:1px solid color-mix(in srgb,CanvasText 22%,transparent);border-radius:9px;padding:9px 12px;background:Canvas;color:CanvasText}
button{cursor:pointer}input{min-width:min(100%,280px)}
.summary{display:flex;gap:10px;flex-wrap:wrap;margin:0 0 18px}
.pill{border:1px solid color-mix(in srgb,CanvasText 18%,transparent);border-radius:999px;padding:7px 11px;font-size:.88rem}
.list{display:grid;gap:12px}
article{border:1px solid color-mix(in srgb,CanvasText 18%,transparent);border-radius:13px;padding:16px;background:color-mix(in srgb,Canvas 96%,CanvasText 4%)}
.top{display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap}
h2{font-size:1.08rem;margin:0 0 5px}.meta{font-size:.84rem;color:GrayText}
.tags{display:flex;gap:7px;flex-wrap:wrap}.tag{font-size:.8rem;border-radius:6px;padding:4px 7px;background:color-mix(in srgb,CanvasText 9%,Canvas)}
.reason{margin:12px 0 0;line-height:1.5;overflow-wrap:anywhere}
.ai{margin-top:12px;padding:12px;border-radius:10px;background:color-mix(in srgb,CanvasText 6%,Canvas);line-height:1.5}
.ai ul{margin:8px 0 0;padding-left:20px}.ai a{overflow-wrap:anywhere}
.details{display:flex;gap:16px;flex-wrap:wrap;margin-top:12px;font-size:.85rem;color:GrayText}
.empty{border:1px dashed color-mix(in srgb,CanvasText 28%,transparent);border-radius:12px;padding:28px;text-align:center;color:GrayText}
.actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:14px}.resume{background:color-mix(in srgb,CanvasText 10%,Canvas);font-weight:600}.action-result{font-size:.85rem;color:GrayText}
footer{margin-top:22px;color:GrayText;font-size:.82rem}
@media(max-width:600px){body{padding:16px}.top{display:block}.tags{margin-top:10px}}
</style>
</head>
<body>
<header>
<div><h1>Forced Detect</h1><div class="muted">Historique des analyses et décisions de releases</div></div>
<div><input id="filter" type="search" placeholder="Filtrer par titre ou motif" aria-label="Filtrer les inspections"> <button type="button" onclick="location.reload()">Actualiser</button></div>
</header>
<div class="summary">
<span class="pill">Inspections : {{.Total}}</span>
<span class="pill">À vérifier : {{.Review}}</span>
<span class="pill">Refusées : {{.Reject}}</span>
<span class="pill">Acceptées : {{.Pass}}</span>
</div>
{{if .Rows}}
<section class="list" id="list">
{{range .Rows}}
<article data-search="{{.Title}} {{.Reason}} {{.FileName}}">
<div class="top">
<div><h2>{{.Title}}</h2><div class="meta">{{.CapturedAt}}{{if .FileName}} · {{.FileName}}{{end}}</div></div>
<div class="tags"><span class="tag">{{.Decision}}</span><span class="tag">{{.Status}}</span></div>
</div>
{{if .Reason}}<p class="reason">{{.Reason}}</p>{{end}}
{{if .AIReason}}<section class="ai"><strong>Analyse Groq : {{.AIConclusion}} ({{.AIConfidence}})</strong><p>{{.AIReason}}</p>{{if .AISources}}<div><strong>Sources Brave Search</strong><ul>{{range .AISources}}<li><a href="{{.URL}}" target="_blank" rel="noopener noreferrer">{{if .Title}}{{.Title}}{{else}}{{.URL}}{{end}}</a></li>{{end}}</ul></div>{{end}}</section>{{end}}
<div class="details">
<span>{{.TrackCount}} piste(s) détectée(s)</span>
<span>{{.ReadBytes}} octets analysés</span>
<span>Action : {{.ActionState}}</span>
<span>Notification : {{.NotificationState}}</span>
<span>{{.HistoryCount}} transition(s)</span>
</div>
{{if .CanResume}}<div class="actions"><button type="button" class="resume" data-download-id="{{.DownloadID}}">Valider et reprendre le téléchargement</button><span class="action-result" role="status" aria-live="polite"></span></div>{{end}}
</article>
{{end}}
</section>
<div class="empty" id="no-match" hidden>Aucune inspection ne correspond à ce filtre.</div>
{{else}}
<div class="empty">Aucune inspection enregistrée pour le moment. Les nouvelles analyses apparaîtront ici.</div>
{{end}}
<footer>Les décisions REVIEW et REJECT nécessitent une attention particulière. Cette page est réservée au propriétaire HolyArrs.</footer>
<script>
const filter=document.getElementById('filter');
filter?.addEventListener('input',()=>{const q=filter.value.trim().toLocaleLowerCase();let shown=0;document.querySelectorAll('article[data-search]').forEach(card=>{const match=card.dataset.search.toLocaleLowerCase().includes(q);card.hidden=!match;if(match)shown++});const empty=document.getElementById('no-match');if(empty)empty.hidden=shown!==0});
let nextCall=1;
const pending=new Map();
window.addEventListener('message',event=>{const message=event.data;if(!message||!pending.has(message.id))return;const item=pending.get(message.id);pending.delete(message.id);clearTimeout(item.timer);item.button.disabled=false;if(message.status===200){item.result.textContent='Reprise demandée. Actualisez la page pour vérifier le nouvel état.';item.button.textContent='Reprise demandée';item.button.disabled=true}else{item.result.textContent='La reprise a été refusée (HTTP '+message.status+'). Vérifiez les droits et l’état du téléchargement.'}});
document.querySelectorAll('button.resume[data-download-id]').forEach(button=>button.addEventListener('click',()=>{const id=button.dataset.downloadId;if(!/^\d+$/.test(id||''))return;const result=button.parentElement.querySelector('.action-result');if(!result)return;button.disabled=true;result.textContent='Demande de reprise…';const callId='forced-detect-'+(nextCall++);const timer=setTimeout(()=>{pending.delete(callId);button.disabled=false;result.textContent='Aucune réponse de HolyArrs. Vérifiez l’état du téléchargement avant de réessayer.'},15000);pending.set(callId,{button,result,timer});parent.postMessage({id:callId,method:'POST',path:'/api/v1/downloads/'+id+'/resume'},'*')}));
</script>
</body>
</html>`))

type inspectionPageData struct {
	Total int
	Review int
	Reject int
	Pass int
	Rows []inspectionPageRow
}

func renderInspectionPage(records []inspectionRecord) ([]byte, error) {
	sort.Slice(records, func(i, j int) bool {
		left, right := records[i].DecidedAt, records[j].DecidedAt
		if left.IsZero() { left = records[i].CapturedAt }
		if right.IsZero() { right = records[j].CapturedAt }
		return left.After(right)
	})
	data := inspectionPageData{Total: len(records), Rows: make([]inspectionPageRow, 0, len(records))}
	for _, record := range records {
		row := inspectionPageRow{
			Title: strings.TrimSpace(record.TitleContext.Name),
			FileName: path.Base(record.FileName),
			DownloadID: record.DownloadID,
			CanResume: record.Decision == decisionReview && record.ActionState == "paused_for_review" && record.DownloadID > 0,
			Decision: string(record.Decision),
			Status: record.Status,
			ActionState: record.ActionState,
			NotificationState: record.NotificationState,
			Reason: strings.Join(record.DecisionReasons, " · "),
			TrackCount: len(record.Metadata.Tracks),
			ReadBytes: record.ReadBytes,
			CapturedAt: record.CapturedAt.UTC().Format(time.RFC3339),
			HistoryCount: len(record.History),
		}
		if record.AIForcedAssessment != nil {
			row.AIConclusion = string(record.AIForcedAssessment.Conclusion)
			row.AIConfidence = fmt.Sprintf("%.0f%%", record.AIForcedAssessment.Confidence*100)
			row.AIReason = record.AIForcedAssessment.Reason
			row.AISources = append([]aiSource(nil), record.AIForcedAssessment.Sources...)
		}
		if row.Title == "" { row.Title = "Titre non renseigné" }
		if row.Decision == "" { row.Decision = "En attente" }
		if row.ActionState == "" { row.ActionState = "Aucune action" }
		if row.NotificationState == "" { row.NotificationState = "Non applicable" }
		switch record.Decision {
		case decisionReview: data.Review++
		case decisionReject: data.Reject++
		case decisionPass: data.Pass++
		}
		data.Rows = append(data.Rows, row)
	}
	var out bytes.Buffer
	if err := inspectionPageTemplate.Execute(&out, data); err != nil {
		return nil, fmt.Errorf("render inspection page: %w", err)
	}
	return out.Bytes(), nil
}

func serveInspectionPage(ctx context.Context, api *holyArrsClient, inspections *inspectionStore) {
	if api == nil || inspections == nil { return }
	if err := api.declareInspectionPage(ctx); err != nil {
		log.Printf("Forced Detect page unavailable; verify pages.add permission: %v", err)
		return
	}
	log.Print("Forced Detect inspection page registered in HolyArrs")
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for ctx.Err() == nil {
		job, ok, err := api.nextInspectionPageJob(ctx, client)
		if err != nil {
			if ctx.Err() != nil { return }
			log.Printf("inspection page poll failed: %v", err)
			if !waitContext(ctx, 3*time.Second) { return }
			continue
		}
		if !ok { continue }
		var payload pluginPagePayload
		if err := json.Unmarshal(job.Payload, &payload); err != nil || job.Op != "file" || payload.Path != "index.html" {
			_ = api.answerInspectionPageJob(ctx, client, job.ID, pluginPageFileAnswer{Status: http.StatusNotFound})
			continue
		}
		body, err := renderInspectionPage(inspections.list())
		answer := pluginPageFileAnswer{Status: http.StatusOK, Body: body}
		if err != nil { answer = pluginPageFileAnswer{Status: http.StatusInternalServerError} }
		if err := api.answerInspectionPageJob(ctx, client, job.ID, answer); err != nil && ctx.Err() == nil {
			log.Printf("could not answer inspection page request: %v", err)
		}
	}
}

func waitContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done(): return false
	case <-timer.C: return true
	}
}

func (c *holyArrsClient) pageRequest(ctx context.Context, client *http.Client, method, path string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil { return nil, err }
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil { req.Header.Set("Content-Type", "application/json") }
	return client.Do(req)
}

func (c *holyArrsClient) declareInspectionPage(ctx context.Context) error {
	body, _ := json.Marshal([]map[string]string{{"id":"inspections","title":"Forced Detect","file":"index.html"}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/api/v1/plugin-hooks/pages", bytes.NewReader(body))
	if err != nil { return err }
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil { return err }
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent { return fmt.Errorf("HolyArrs page registration returned HTTP %d", resp.StatusCode) }
	return nil
}

func (c *holyArrsClient) nextInspectionPageJob(ctx context.Context, client *http.Client) (pluginPageJob, bool, error) {
	pollCtx, cancel := context.WithTimeout(ctx, 27*time.Second)
	defer cancel()
	resp, err := c.pageRequest(pollCtx, client, http.MethodGet, "/api/v1/plugin-hooks/pages", nil)
	if err != nil { return pluginPageJob{}, false, err }
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent { return pluginPageJob{}, false, nil }
	if resp.StatusCode != http.StatusOK { return pluginPageJob{}, false, fmt.Errorf("HolyArrs page poll returned HTTP %d", resp.StatusCode) }
	var job pluginPageJob
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&job); err != nil { return pluginPageJob{}, false, err }
	if job.ID == "" { return pluginPageJob{}, false, fmt.Errorf("HolyArrs page job has no id") }
	return job, true, nil
}

func (c *holyArrsClient) answerInspectionPageJob(ctx context.Context, client *http.Client, jobID string, answer pluginPageFileAnswer) error {
	body, err := json.Marshal(pluginPageAnswer{Job: jobID, Data: answer})
	if err != nil { return err }
	resp, err := c.pageRequest(ctx, client, http.MethodPost, "/api/v1/plugin-hooks/pages", bytes.NewReader(body))
	if err != nil { return err }
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent { return fmt.Errorf("HolyArrs page answer returned HTTP %d", resp.StatusCode) }
	return nil
}
