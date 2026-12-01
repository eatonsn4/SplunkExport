package main

import(
 "database/sql"
 "fmt"
 "html/template"
 "log"
 "net/http"
 "strconv"
 "time"
)

type dashboardRow struct{ Index,Bucket,Stage,Error,DiskWait,Retry,Digest,VerificationMode string; Size,CSVBytes int64 }
type diskPanel struct{ Name,Free,Required,Status string }
type dashboardData struct{
 Rows []dashboardRow
 Stages []stageMetric
 FailureCodes []stageMetric
 Throughput throughputMetric
 Workers []workerMetric
 WorkerSummary []workerSummary
 WorkerOnline bool
 ErrorJobs int64
 ExportDone,CompressDone,TransferDone int
 Total int
 CSVBytes,DeliveredBytes int64
 ExportPct,CompressPct,TransferPct int
 Disks []diskPanel
 Sort,Direction string
 Page int
 Prev,Next bool
}

const dashboardHTML=`<!doctype html><html lang="en"><head>
<meta charset="utf-8"><meta http-equiv="refresh" content="15">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SplunkExport status</title><style>
body{font:15px system-ui,sans-serif;background:#101827;color:#e7efff;max-width:1150px;margin:28px auto;padding:0 18px}
h1{font-size:26px}.muted{color:#abb6ca}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:12px}
.card{background:#1c2940;border:1px solid #394860;border-radius:12px;padding:16px;margin-bottom:15px}
.track{height:10px;background:#354155;border-radius:10px;overflow:hidden}.fill{background:#48b8ad;height:100%}
table{width:100%;border-collapse:collapse}td,th{border-bottom:1px solid #354155;padding:9px;text-align:left;word-break:break-all}
a{color:#87d3ff}th a{color:#e7efff;text-decoration:none}.status{color:#b8e1bd}
</style></head><body>
<h1>SplunkExport</h1><p class="muted">Read-only status. Refreshes every 15 seconds.</p>
<div class="grid">
<div class="card"><b>Export</b><p>{{.ExportDone}} / {{.Total}} files</p><div class="track"><div class="fill" style="width:{{.ExportPct}}%"></div></div><p>{{.CSVBytes}} CSV bytes</p></div>
<div class="card"><b>Compression</b><p>{{.CompressDone}} / {{.Total}} files</p><div class="track"><div class="fill" style="width:{{.CompressPct}}%"></div></div></div>
<div class="card"><b>Delivery</b><p>{{.TransferDone}} / {{.Total}} files</p><div class="track"><div class="fill" style="width:{{.TransferPct}}%"></div></div><p>{{.DeliveredBytes}} delivered bytes</p></div>
</div>
<div class="card"><b>Migration metrics</b>
<p>Completed: {{.TransferDone}} / {{.Total}} buckets | Jobs with errors: {{.ErrorJobs}}</p>
<p>Average completed-transfer throughput (last hour):
{{if .Throughput.Available}}{{printf "%.2f" .Throughput.MiBPerSecond}} MiB/s ({{.Throughput.Transfers}} transfers){{else}}N/A (no completed timed transfers){{end}}</p>
</div>
<h2>Worker activity</h2>
<div class="card"><p>Exporter: {{if .WorkerOnline}}Online{{else}}Offline (no recent heartbeat){{end}}</p>
<table><thead><tr><th>Stage</th><th>Configured</th><th>Running</th><th>Idle</th></tr></thead>
<tbody>{{range .WorkerSummary}}<tr><td>{{.Stage}}</td><td>{{.Configured}}</td><td>{{.Running}}</td><td>{{.Idle}}</td></tr>{{end}}</tbody></table>
<table><thead><tr><th>Worker ID</th><th>State</th><th>Current bucket</th><th>Elapsed seconds</th><th>Idle reason</th></tr></thead>
<tbody>{{range .Workers}}<tr><td>{{.ID}}</td><td>{{.Status}}</td><td>{{.Bucket}}</td><td>{{.RunningSeconds}}</td><td>{{.Reason}}</td></tr>{{end}}</tbody></table></div>
<h2>Terminal failure codes</h2><div class="card"><table><thead><tr><th>Code</th><th>Buckets</th></tr></thead><tbody>{{range .FailureCodes}}<tr><td>{{.Name}}</td><td>{{.Buckets}}</td></tr>{{end}}</tbody></table><p>Skipped and failed buckets are not counted as delivered. Run <code>splunkexport failuredetail --config ...</code> for the bucket-level report.</p></div>
<h2>Stage breakdown</h2><div class="card"><table><thead><tr><th>Stage</th><th>Buckets</th><th>Source bytes</th></tr></thead>
<tbody>{{range .Stages}}<tr><td>{{.Name}}</td><td>{{.Buckets}}</td><td>{{.SourceBytes}}</td></tr>{{end}}</tbody></table></div>
<h2>Disk admission</h2><div class="grid">{{range .Disks}}
<div class="card"><b>{{.Name}}</b><p>Free: {{.Free}}</p><p>Required: {{.Required}}</p><p class="status">{{.Status}}</p></div>
{{end}}</div><h2>File status</h2><div class="card">
<table><thead><tr>
<th><a href="/?sort=idx&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Index</a></th>
<th><a href="/?sort=bucket&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Filename</a></th>
<th><a href="/?sort=source_size&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Source bytes</a></th>
<th><a href="/?sort=stage&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Stage</a></th>
<th>Disk wait</th><th>Retry</th><th>Verification</th><th>SHA-256</th><th>Error</th></tr></thead><tbody>{{range .Rows}}
<tr><td>{{.Index}}</td><td>{{.Bucket}}</td><td>{{.Size}}</td><td>{{.Stage}}</td><td>{{.DiskWait}}</td><td>{{.Retry}}</td><td>{{.VerificationMode}}</td><td>{{.Digest}}</td><td>{{.Error}}</td></tr>
{{end}}</tbody></table>
<p>Page {{.Page}} {{if .Prev}}<a href="/?page={{sub .Page 1}}&sort={{.Sort}}&dir={{.Direction}}">Previous</a>{{end}}
{{if .Next}}<a href="/?page={{add .Page 1}}&sort={{.Sort}}&dir={{.Direction}}">Next</a>{{end}}</p>
</div></body></html>`

func dashboardHandler(db *sql.DB,c Config)http.Handler{
 tpl:=template.Must(template.New("dashboard").Funcs(template.FuncMap{"add":func(a,b int)int{return a+b},"sub":func(a,b int)int{return a-b}}).Parse(dashboardHTML))
 mux:=http.NewServeMux()
 mux.HandleFunc("/",func(w http.ResponseWriter,r *http.Request){
  w.Header().Set("Content-Security-Policy","default-src 'none'; style-src 'unsafe-inline'")
  w.Header().Set("X-Frame-Options","DENY")
  w.Header().Set("X-Content-Type-Options","nosniff")
  w.Header().Set("Cache-Control","no-store")
  if r.Method!="GET"{http.Error(w,"read-only",http.StatusMethodNotAllowed);return}
  allowed:=map[string]string{"idx":"idx","bucket":"bucket","source_size":"source_size","stage":"stage"}
  sort:=r.URL.Query().Get("sort");col,ok:=allowed[sort];if !ok{sort="source_size";col="source_size"}
  direction:=r.URL.Query().Get("dir");if direction!="asc"{direction="desc"}
  page,_:=strconv.Atoi(r.URL.Query().Get("page"));if page<1{page=1};if page>1000000{page=1000000}
  data,e:=collectStatus(db,c,time.Now())
  if e!=nil{http.Error(w,"database unavailable",500);return}
  data.Sort=sort;data.Direction=direction;data.Page=page
  query:="SELECT j.idx,j.bucket,j.source_size,j.stage,j.error,COALESCE(CAST(w.free_bytes AS TEXT),''),COALESCE(CAST(w.required_bytes AS TEXT),''),j.attempts,COALESCE(r.next_attempt_unix,0),COALESCE(di.sha256,''),COALESCE(di.verification_mode,'') FROM jobs j LEFT JOIN disk_waits w ON w.job_id=j.id LEFT JOIN retry_schedule r ON r.job_id=j.id LEFT JOIN delivery_integrity di ON di.job_id=j.id ORDER BY j."+col+" "+direction+",j.id ASC LIMIT ? OFFSET ?"
  rows,e:=db.QueryContext(r.Context(),query,101,(page-1)*100)
  if e!=nil{http.Error(w,"database query unavailable",500);return}
  for rows.Next(){var row dashboardRow;var free,need string;var attempts int;var next int64;if e:=rows.Scan(&row.Index,&row.Bucket,&row.Size,&row.Stage,&row.Error,&free,&need,&attempts,&next,&row.Digest,&row.VerificationMode);e!=nil{break};if need!=""{row.DiskWait="Waiting: free "+free+" B; required "+need+" B"};if attempts>0{row.Retry=fmt.Sprintf("%d failures",attempts);if next>0{row.Retry+=fmt.Sprintf(" (next Unix %d)",next)}};data.Rows=append(data.Rows,row)}
  rows.Close()
  if len(data.Rows)>100{data.Next=true;data.Rows=data.Rows[:100]}
  data.Prev=page>1
  if e:=tpl.Execute(w,data);e!=nil{log.Printf("dashboard template error: %v",e)}
 })
 return mux
}
func serveDashboard(db *sql.DB,c Config){
 addr:=fmt.Sprintf("%s:%d",c.DashboardBind,c.DashboardPort)
 log.Printf("dashboard http://%s",addr)
 if e:=http.ListenAndServe(addr,dashboardHandler(db,c));e!=nil{log.Printf("dashboard failed: %v",e)}
}
