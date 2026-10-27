package main
import("database/sql";"fmt";"html/template";"log";"net/http")
func serveDashboard(db *sql.DB,c Config){
 mux:=http.NewServeMux()
 mux.HandleFunc("/",func(w http.ResponseWriter,r *http.Request){
  w.Header().Set("Content-Security-Policy","default-src 'none'; style-src 'unsafe-inline'")
  w.Header().Set("X-Content-Type-Options","nosniff")
  if r.Method!="GET"{http.Error(w,"read only",405);return}
  jobs,e:=allJobs(db);if e!=nil{http.Error(w,"db unavailable",500);return}
  t:=template.Must(template.New("dash").Parse(`<!doctype html><html><head><meta http-equiv="refresh" content="15"><title>SplunkExport</title><style>body{font:16px system-ui;background:#0f172a;color:#e2e8f0;padding:28px}table{border-collapse:collapse;width:100%}td,th{padding:9px;border-bottom:1px solid #334155;text-align:left}</style></head><body><h1>SplunkExport</h1><p>Discovered jobs: {{len .}}</p><table><tr><th>Index</th><th>Bucket</th><th>Source bytes</th><th>Stage</th></tr>{{range .}}<tr><td>{{.Index}}</td><td>{{.Bucket}}</td><td>{{.Size}}</td><td>{{.Stage}}</td></tr>{{end}}</table></body></html>`))
  _=t.Execute(w,jobs)
 })
 addr:=fmt.Sprintf("%s:%d",c.DashboardBind,c.DashboardPort)
 log.Printf("dashboard http://%s",addr);if e:=http.ListenAndServe(addr,mux);e!=nil{log.Print(e)}
}
