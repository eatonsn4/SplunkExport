package main

import(
 "database/sql"
 "fmt"
 "html/template"
 "log"
 "net/http"
 "strconv"
)

type dashboardRow struct{ Index,Bucket,Stage,Error,DiskWait string; Size,CSVBytes int64 }
type diskPanel struct{ Name,Free,Required,Status string }
type dashboardData struct{
 Rows []dashboardRow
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
</div><h2>Disk admission</h2><div class="grid">{{range .Disks}}
<div class="card"><b>{{.Name}}</b><p>Free: {{.Free}}</p><p>Required: {{.Required}}</p><p class="status">{{.Status}}</p></div>
{{end}}</div><h2>File status</h2><div class="card">
<table><thead><tr>
<th><a href="/?sort=idx&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Index</a></th>
<th><a href="/?sort=bucket&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Filename</a></th>
<th><a href="/?sort=source_size&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Source bytes</a></th>
<th><a href="/?sort=stage&dir={{if eq .Direction "asc"}}desc{{else}}asc{{end}}">Stage</a></th>
<th>Disk wait</th><th>Error</th></tr></thead><tbody>{{range .Rows}}
<tr><td>{{.Index}}</td><td>{{.Bucket}}</td><td>{{.Size}}</td><td>{{.Stage}}</td><td>{{.DiskWait}}</td><td>{{.Error}}</td></tr>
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
  data:=dashboardData{Sort:sort,Direction:direction,Page:page}
  jobs,e:=allJobs(db);if e!=nil{http.Error(w,"database unavailable",500);return}
  data.Total=len(jobs)
  var sourceTotal,sourceDone int64
  active:=map[string]int64{}
  candidate:=map[string]int64{}
  for _,j:=range jobs{
   sourceTotal+=j.Size
   if j.Stage!="export_pending"&&j.Stage!="export_running"{sourceDone+=j.Size;data.ExportDone++;data.CSVBytes+=j.BytesCSV}
   if !c.Gzip || j.Stage=="transfer_pending"||j.Stage=="transfer_running"||j.Stage=="done"{data.CompressDone++}
   if j.Stage=="done"{data.TransferDone++;if j.BytesFinal>0{data.DeliveredBytes+=j.BytesFinal}else{data.DeliveredBytes+=j.BytesCSV}}
   for _,x:=range []struct{stage,run,pending string}{{"export","export_running","export_pending"},{"gzip","gzip_running","gzip_pending"},{"transfer","transfer_running","transfer_pending"}}{
    if j.Stage==x.run&&j.Size>active[x.stage]{active[x.stage]=j.Size}
    if j.Stage==x.pending&&(candidate[x.stage]==0||j.Size<candidate[x.stage]){candidate[x.stage]=j.Size}
   }
  }
  if sourceTotal>0{data.ExportPct=int(sourceDone*100/sourceTotal)}
  if data.Total>0{data.CompressPct=data.CompressDone*100/data.Total;data.TransferPct=data.TransferDone*100/data.Total}
  stages:=[]struct{name,label string;workers int;multiplier float64;path string}{
   {"export","CSV staging",c.ExportWorkers,c.Multiplier,c.Stage},
   {"gzip","Gzip staging",c.GzipWorkers,1,c.Stage},
  }
  for _,st:=range stages {
   if st.name=="gzip"&&!c.Gzip{continue}
   panel:=diskPanel{Name:st.label}
   if free,e:=diskFree(st.path);e==nil{
    panel.Free=fmt.Sprintf("%.1f GiB",float64(free)/(1<<30))
    largest:=active[st.name];if candidate[st.name]>largest{largest=candidate[st.name]}
    if candidate[st.name]==0{panel.Required="N/A";panel.Status="No pending job"
    }else{
     needed:=requiredSpace(largest,st.workers,st.multiplier,c.minBytes())
     panel.Required=fmt.Sprintf("%.1f GiB",float64(needed)/(1<<30))
     if free>=needed{panel.Status="Ready"}else{panel.Status="Waiting for space"}
    }
   }else{panel.Free="Unavailable";panel.Required="Unavailable";panel.Status=e.Error()}
   data.Disks=append(data.Disks,panel)
  }
  if c.Protocol=="local"{
   panel:=diskPanel{Name:"Local delivery"}
   if free,e:=diskFree(c.Destination);e==nil{
    panel.Free=fmt.Sprintf("%.1f GiB",float64(free)/(1<<30))
    largest:=active["transfer"];if candidate["transfer"]>largest{largest=candidate["transfer"]}
    if candidate["transfer"]==0{panel.Required="N/A";panel.Status="No pending job"}else{
     needed:=requiredSpace(largest,c.TransferWorkers,1,c.minBytes())
     panel.Required=fmt.Sprintf("%.1f GiB",float64(needed)/(1<<30))
     if free>=needed{panel.Status="Ready"}else{panel.Status="Waiting for space"}
    }
   }else{panel.Free="Unavailable";panel.Required="Unavailable";panel.Status=e.Error()}
   data.Disks=append(data.Disks,panel)
  }else{data.Disks=append(data.Disks,diskPanel{Name:"Remote destination",Free:"Unknown or stale",Required:"Calculated at transfer admission",Status:"Remote probe is not performed by dashboard"})}
  query:="SELECT j.idx,j.bucket,j.source_size,j.stage,j.error,COALESCE(CAST(w.free_bytes AS TEXT),\'\'),COALESCE(CAST(w.required_bytes AS TEXT),\'\') FROM jobs j LEFT JOIN disk_waits w ON w.job_id=j.id ORDER BY j."+col+" "+direction+",j.id ASC LIMIT ? OFFSET ?"
  rows,e:=db.QueryContext(r.Context(),query,101,(page-1)*100)
  if e!=nil{http.Error(w,"database query unavailable",500);return}
  for rows.Next(){var row dashboardRow;var free,need string;if e:=rows.Scan(&row.Index,&row.Bucket,&row.Size,&row.Stage,&row.Error,&free,&need);e!=nil{break};if need!=""{row.DiskWait="Waiting: free "+free+" B; required "+need+" B"};data.Rows=append(data.Rows,row)}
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
